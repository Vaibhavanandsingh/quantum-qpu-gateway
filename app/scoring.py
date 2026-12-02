from app.config import get_settings


def compute_sjf_bonus(shots: int, payload_type: str | None) -> int:
    settings = get_settings()
    if shots <= settings.sjf_shot_threshold or payload_type == "calibration":
        return settings.sjf_bonus_value
    return 0


def compute_composite_score(
    tier_weight: int,
    base_priority: int,
    sjf_bonus: int,
    queued_at_unix_ms: int,
) -> float:
    effective_priority = tier_weight + base_priority + sjf_bonus
    return (1000 - effective_priority) * 10**13 + queued_at_unix_ms
