import asyncio
import logging
import time
from collections.abc import Callable

from scheduler.config import SchedulerConfig
from scheduler.models import Job, User
from scheduler.scorer import DELAYED_QUEUE, READY_QUEUE, compute_composite_score

logger = logging.getLogger(__name__)

_LOAD_JOB = """
SELECT j.user_id, j.base_priority, j.shots, j.payload, u.tier_weight
FROM jobs j
JOIN users u ON u.id = j.user_id
WHERE j.id = $1
"""

_PROMOTE = """
UPDATE jobs SET status = 'QUEUED'
WHERE id = $1 AND status = 'DELAYED'
"""


async def delayed_tick(
    redis,
    pg,
    config: SchedulerConfig,
    clock: Callable[[], int] | None = None,
) -> int:
    now_ms = clock() if clock else int(time.time() * 1000)
    due = await redis.zrangebyscore(DELAYED_QUEUE, "-inf", now_ms)
    promoted = 0
    for raw_id in due:
        job_id = str(raw_id)
        row = await pg.fetchrow(_LOAD_JOB, job_id)
        if row is None:
            logger.warning("removing dangling delayed job %s", job_id)
            await redis.zrem(DELAYED_QUEUE, job_id)
            continue
        user = User(id=str(row["user_id"]), tier_weight=row["tier_weight"])
        payload = row["payload"] if isinstance(row["payload"], dict) else {}
        job = Job(
            id=job_id,
            shots=row["shots"],
            base_priority=row["base_priority"],
            payload=payload,
            user_id=str(row["user_id"]),
        )
        try:
            fresh_score = compute_composite_score(user, job, now_ms, config)
        except ValueError:
            logger.exception("skipping delayed job %s with invalid priority", job_id)
            continue
        try:
            pipe = redis.pipeline(transaction=True)
            pipe.zrem(DELAYED_QUEUE, job_id)
            pipe.zadd(READY_QUEUE, {job_id: fresh_score})
            await pipe.execute()
        except (ConnectionError, OSError, TimeoutError):
            logger.exception("delayed promotion redis transaction failed for %s", job_id)
            continue
        promoted += 1
        try:
            await pg.execute(_PROMOTE, job_id)
        except Exception:
            logger.exception("promoted %s in redis but failed to set jobs.status to QUEUED", job_id)
    return promoted


async def run_delayed_ticker(redis, pg, config: SchedulerConfig) -> None:
    while True:
        await delayed_tick(redis, pg, config)
        await asyncio.sleep(config.delayed_tick_interval_seconds)
