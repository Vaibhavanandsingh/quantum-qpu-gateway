import os
from dataclasses import dataclass


def _read(name: str, cast, default):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return cast(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a valid {cast.__name__}, got {raw!r}") from exc


@dataclass(frozen=True, slots=True)
class SchedulerConfig:
    sjf_shot_threshold: int = 100
    sjf_bonus_value: int = 5
    aging_interval_seconds: float = 5.0
    aging_threshold_seconds: float = 30.0
    aging_factor: float = 1.0
    dispatch_lease_ms: int = 30000
    delayed_tick_interval_seconds: float = 1.0

    @classmethod
    def from_env(cls) -> "SchedulerConfig":
        return cls(
            sjf_shot_threshold=_read("SJF_SHOT_THRESHOLD", int, 100),
            sjf_bonus_value=_read("SJF_BONUS_VALUE", int, 5),
            aging_interval_seconds=_read("AGING_INTERVAL_SECONDS", float, 5.0),
            aging_threshold_seconds=_read("AGING_THRESHOLD_SECONDS", float, 30.0),
            aging_factor=_read("AGING_FACTOR", float, 1.0),
            dispatch_lease_ms=_read("DISPATCH_LEASE_MS", int, 30000),
            delayed_tick_interval_seconds=_read("DELAYED_TICK_INTERVAL_SECONDS", float, 1.0),
        )
