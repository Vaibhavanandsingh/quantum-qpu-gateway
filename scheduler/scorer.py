import logging
import time
from datetime import datetime, timezone

from scheduler.config import SchedulerConfig
from scheduler.models import Job, User

logger = logging.getLogger(__name__)

READY_QUEUE = "qpu:queue:ready"
DELAYED_QUEUE = "qpu:queue:delayed"
STANDARD_TIER_WEIGHT = 10


def _is_calibration(payload: dict | None) -> bool:
    if not isinstance(payload, dict):
        return False
    if payload.get("type") == "calibration":
        return True
    return payload.get("calibration") is True


def _tier_weight(user: User) -> int:
    if not user.tier_weight:
        logger.warning("user %s has no tier_weight; defaulting to STANDARD weight %s", user.id, STANDARD_TIER_WEIGHT)
        return STANDARD_TIER_WEIGHT
    return user.tier_weight


def compute_sjf_bonus(job: Job, config: SchedulerConfig) -> int:
    if job.shots <= config.sjf_shot_threshold or _is_calibration(job.payload):
        return config.sjf_bonus_value
    return 0


def compute_effective_priority(user: User, job: Job, config: SchedulerConfig) -> int:
    if job.base_priority < 1 or job.base_priority > 100:
        raise ValueError(f"base_priority must be between 1 and 100, got {job.base_priority}")
    return _tier_weight(user) + job.base_priority + compute_sjf_bonus(job, config)


def compute_composite_score(user: User, job: Job, enqueue_ts_ms: int, config: SchedulerConfig) -> float:
    effective_priority = compute_effective_priority(user, job, config)
    return (1000 - effective_priority) * 10**13 + enqueue_ts_ms


def _unix_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1000)


async def enqueue_job(
    job: Job,
    user: User,
    redis,
    config: SchedulerConfig,
    enqueue_ts_ms: int | None = None,
) -> None:
    """Place the job id on the ready or delayed queue. Payload stays in PostgreSQL."""
    if job.base_priority < 1 or job.base_priority > 100:
        raise ValueError(f"base_priority must be between 1 and 100, got {job.base_priority}")
    member = str(job.id)
    if job.scheduled_for is None:
        timestamp = int(time.time() * 1000) if enqueue_ts_ms is None else enqueue_ts_ms
        score = compute_composite_score(user, job, timestamp, config)
        await redis.zadd(READY_QUEUE, {member: score})
        return
    await redis.zadd(DELAYED_QUEUE, {member: _unix_ms(job.scheduled_for)})


__all__ = [
    "DELAYED_QUEUE",
    "READY_QUEUE",
    "compute_composite_score",
    "compute_effective_priority",
    "compute_sjf_bonus",
    "enqueue_job",
]
