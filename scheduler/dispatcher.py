import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from scheduler.config import SchedulerConfig
from scheduler.errors import DequeueFailedError, EmptyQueueError
from scheduler.lua_scripts import run_dequeue_lease
from scheduler.models import Job, User
from scheduler.scorer import READY_QUEUE, enqueue_job
from scheduler.concurrency_guard import check_concurrency_cap

logger = logging.getLogger(__name__)

DLQ_KEY = "qpu:dlq"
_MAX_ATTEMPTS = 3

_LOAD_CANDIDATE = """
SELECT user_id, payload, retry_count, queued_at, base_priority, shots, required_qubits, status
FROM jobs
WHERE id = $1
"""

_MARK_RUNNING = """
UPDATE jobs
SET status = 'RUNNING', assigned_node_id = $2, started_at = NOW()
WHERE id = $1
"""

_MARK_COMPLETED = """
UPDATE jobs
SET status = 'COMPLETED', completed_at = NOW(), result = $2
WHERE id = $1
"""

_MARK_FAILED = """
UPDATE jobs
SET status = 'FAILED', error_message = $2, completed_at = NOW()
WHERE id = $1
"""

_BUMP_RETRY = """
UPDATE jobs SET retry_count = retry_count + 1 WHERE id = $1
"""

_REQUEUE = """
UPDATE jobs
SET status = 'QUEUED', assigned_node_id = NULL
WHERE id = $1 AND status = 'RUNNING'
"""

_NODE_URL = """
SELECT endpoint_url FROM qpu_nodes WHERE id = $1
"""


async def _default_post(url: str, payload: dict) -> tuple[int, dict]:
    import httpx

    async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.post(url, json=payload)
        body = response.json() if response.content else {}
        return response.status_code, body


async def _release_attempt(redis, node_id: str, user_id: str, job_id: str, *, final: bool) -> None:
    """Drop the lease and the user's active count.

    The node inflight counter is decremented only for a final outcome. A retry
    leaves it in place until success, a permanent failure, or lease reclaim.
    """
    if final and node_id:
        await redis.decr(f"qpu:node:{node_id}:inflight")
    await redis.hincrby(f"ratelimit:{user_id}", "active_count", -1)
    await redis.zrem("qpu:processing", job_id)


async def _fail_permanently(redis, pg, node_id: str, user_id: str, job_id: str, message: str) -> None:
    await pg.execute(_MARK_FAILED, job_id, message)
    await redis.lpush(DLQ_KEY, job_id)
    await _release_attempt(redis, node_id, user_id, job_id, final=True)


async def dispatch_once(
    redis,
    pg,
    node_selector,
    config: SchedulerConfig,
    http_post: Callable[[str, dict], Awaitable[tuple[int, dict]]] | None = None,
) -> str | None:
    post = http_post or _default_post
    candidates = await redis.zrange(READY_QUEUE, 0, 9, withscores=True)
    if not candidates:
        await asyncio.sleep(0.1)
        return None

    skipped: list[tuple[str, float]] = []
    selected: tuple[str, str] | None = None
    for raw_id, _score in candidates:
        job_id = str(raw_id)
        user_id = await pg.fetchval("SELECT user_id FROM jobs WHERE id = $1", job_id)
        if user_id is None:
            continue
        user_id = str(user_id)
        if await check_concurrency_cap(user_id, redis, pg):
            skipped.append((job_id, float(_score)))
            continue
        selected = (job_id, user_id)
        break

    if selected is None:
        await asyncio.sleep(0.1)
        return None

    removed = False
    try:
        if skipped:
            await redis.zrem(READY_QUEUE, *[job_id for job_id, _score in skipped])
            removed = True
        job_id, user_id = selected
        row = await pg.fetchrow(_LOAD_CANDIDATE, job_id)
        if row is None:
            return None
        payload = row["payload"] if isinstance(row["payload"], dict) else {}
        job = Job(
            id=job_id,
            shots=row["shots"],
            base_priority=row["base_priority"],
            payload=payload,
            user_id=user_id,
            queued_at=row["queued_at"],
            retry_count=row["retry_count"],
            required_qubits=row["required_qubits"],
            status=row["status"],
        )
        node_id = await node_selector.select(job)
        if not node_id:
            await asyncio.sleep(0.1)
            return None
        lease_expires_at_ms = int(time.time() * 1000) + config.dispatch_lease_ms
        try:
            popped = await run_dequeue_lease(redis, node_id, user_id, lease_expires_at_ms)
        except EmptyQueueError:
            await asyncio.sleep(0.1)
            return None
        except DequeueFailedError:
            logger.exception("dequeue failed for %s", job_id)
            return None
        if popped != job_id:
            logger.warning("dequeue returned %s while %s was selected", popped, job_id)
        await pg.execute(_MARK_RUNNING, popped, node_id)
        endpoint = await pg.fetchval(_NODE_URL, node_id)
        try:
            status_code, body = await post(endpoint, payload)
        except (TimeoutError, asyncio.TimeoutError):
            status_code, body = 503, {}
        await _finish_dispatch(
            redis, pg, config, popped, user_id, node_id, job, status_code, body
        )
        return popped
    finally:
        if removed and skipped:
            await redis.zadd(READY_QUEUE, {job_id: score for job_id, score in skipped})


async def _finish_dispatch(redis, pg, config, job_id, user_id, node_id, job: Job, status_code: int, body: dict) -> None:
    if 200 <= status_code < 300:
        await pg.execute(_MARK_COMPLETED, job_id, body)
        await _release_attempt(redis, node_id, user_id, job_id, final=True)
        return
    if 400 <= status_code < 500:
        await _fail_permanently(redis, pg, node_id, user_id, job_id, f"QPU returned HTTP {status_code}")
        return
    if job.retry_count + 1 >= _MAX_ATTEMPTS:
        await _fail_permanently(redis, pg, node_id, user_id, job_id, f"QPU returned HTTP {status_code}")
        return
    retry_user = User(id=user_id, tier_weight=0)
    # tier_weight is reloaded by the caller of enqueue via the user row when possible.
    weight = await pg.fetchval("SELECT tier_weight FROM users WHERE id = $1", user_id)
    retry_user.tier_weight = int(weight or 0)
    retry_job = Job(
        id=job_id,
        shots=job.shots,
        base_priority=job.base_priority,
        payload=job.payload,
        scheduled_for=None,
        queued_at=job.queued_at,
        retry_count=job.retry_count + 1,
        required_qubits=job.required_qubits,
    )
    enqueue_ts = int(job.queued_at.timestamp() * 1000) if job.queued_at is not None else int(time.time() * 1000)
    await enqueue_job(retry_job, retry_user, redis, config, enqueue_ts_ms=enqueue_ts)
    await pg.execute(_BUMP_RETRY, job_id)
    await pg.execute(_REQUEUE, job_id)
    await _release_attempt(redis, node_id, user_id, job_id, final=False)


async def dispatch_loop(redis, pg, node_selector, config: SchedulerConfig, http_post=None) -> None:
    while True:
        await dispatch_once(redis, pg, node_selector, config, http_post)
