from datetime import datetime, timezone

from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.models import Job


def is_calibration(payload: dict | None) -> bool:
    if not isinstance(payload, dict):
        return False
    if payload.get("type") == "calibration":
        return True
    return payload.get("calibration") is True


def sjf_bonus(job: Job, config: LoadBalancerConfig) -> int:
    if job.shots <= config.SJF_SHOT_THRESHOLD or is_calibration(job.payload):
        return config.SJF_BONUS
    return 0


def queued_at_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1000)


def compute_composite_score(job: Job, enqueue_ts_ms: int, config: LoadBalancerConfig) -> float:
    effective = job.tier_weight + job.base_priority + sjf_bonus(job, config)
    return (1000 - effective) * 10**13 + enqueue_ts_ms
