import logging
import random

from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.models import DispatchError, Job
from src.dispatcher.scoring import compute_composite_score, queued_at_ms

logger = logging.getLogger(__name__)

READY_QUEUE = "qpu:queue:ready"
PROCESSING = "qpu:processing"


def compute_backoff_ms(retry_count: int, config: LoadBalancerConfig) -> int:
    return (2**retry_count) * 1000 + random.randint(0, config.JITTER_MAX_MS)


def backoff_base_ms(retry_count: int) -> int:
    return (2**retry_count) * 1000


def is_retriable_error(http_status: int | None) -> bool:
    if http_status is None:
        return True
    return http_status in range(500, 600)


class RetryHandler:
    async def handle_failure(self, job: Job, error: DispatchError, redis_client, pg_conn, config: LoadBalancerConfig) -> None:
        if is_retriable_error(error.http_status):
            current = job.retry_count
            if current >= config.MAX_RETRY_ATTEMPTS:
                await self._send_to_dlq(job, error, redis_client, pg_conn)
                return
            new_count = await pg_conn.fetchval(
                "UPDATE jobs SET retry_count = retry_count + 1 WHERE id = $1 RETURNING retry_count",
                job.id,
            )
            job.retry_count = int(new_count)
            if job.retry_count >= config.MAX_RETRY_ATTEMPTS:
                await self._send_to_dlq(job, error, redis_client, pg_conn)
                return
            backoff_ms = compute_backoff_ms(current, config)
            logger.info("requeue job %s after %sms backoff", job.id, backoff_ms)
            anchor = queued_at_ms(job.queued_at) if job.queued_at is not None else 0
            score = compute_composite_score(job, anchor, config)
            await redis_client.zadd(READY_QUEUE, {job.id: score})
            await redis_client.zrem(PROCESSING, job.id)
            await pg_conn.execute("UPDATE jobs SET status = 'QUEUED' WHERE id = $1", job.id)
            job.status = "QUEUED"
            return
        await self._send_to_dlq(job, error, redis_client, pg_conn)

    async def _send_to_dlq(self, job: Job, error: DispatchError, redis_client, pg_conn) -> None:
        await redis_client.zrem(PROCESSING, job.id)
        await pg_conn.execute(
            "UPDATE jobs SET status = 'FAILED', error_message = $2 WHERE id = $1",
            job.id,
            error.message,
        )
        job.status = "FAILED"
        job.error_message = error.message
