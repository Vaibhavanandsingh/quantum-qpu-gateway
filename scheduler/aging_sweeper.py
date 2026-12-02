import asyncio
import logging

from redis.exceptions import RedisError

from scheduler.config import SchedulerConfig

logger = logging.getLogger(__name__)

READY_QUEUE = "qpu:queue:ready"
_SCORE_MODULUS = 10**13


def adjusted_score(score: float, now_ms: int, config: SchedulerConfig) -> float | None:
    """Return the aged score, or None when the entry is not yet eligible."""
    if score < _SCORE_MODULUS:
        logger.warning("skipping ready-queue entry with unexpected score %s", score)
        return None
    enqueue_ts_ms = int(score) % _SCORE_MODULUS
    elapsed_s = (now_ms - enqueue_ts_ms) / 1000
    if elapsed_s <= config.aging_threshold_seconds:
        return None
    return score - config.aging_factor * (elapsed_s - config.aging_threshold_seconds)


async def aging_sweep(redis, config: SchedulerConfig, now_ms: int | None = None) -> int:
    import time

    current = int(time.time() * 1000) if now_ms is None else now_ms
    try:
        entries = await redis.zrange(READY_QUEUE, 0, -1, withscores=True)
    except (RedisError, ConnectionError, OSError, TimeoutError):
        logger.exception("aging sweep skipped; redis unavailable")
        return 0

    updates: list[tuple[str, float]] = []
    for job_id, score in entries:
        new_score = adjusted_score(float(score), current, config)
        if new_score is None:
            continue
        updates.append((str(job_id), new_score))

    if not updates:
        return 0

    pipe = redis.pipeline(transaction=False)
    for job_id, new_score in updates:
        pipe.zadd(READY_QUEUE, {job_id: new_score}, xx=True)
    try:
        await pipe.execute()
    except (RedisError, ConnectionError, OSError, TimeoutError):
        logger.exception("aging sweep pipeline failed")
        return 0
    return len(updates)


async def run_aging_sweeper(redis, config: SchedulerConfig) -> None:
    while True:
        await aging_sweep(redis, config)
        await asyncio.sleep(config.aging_interval_seconds)
