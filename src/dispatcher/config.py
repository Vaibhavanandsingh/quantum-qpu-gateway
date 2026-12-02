import os
from dataclasses import dataclass, field


def _env(name: str, cast, default):
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return cast(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a valid {cast.__name__}, got {raw!r}") from exc


@dataclass(frozen=True, slots=True)
class LoadBalancerConfig:
    """Tunables for routing, the circuit breaker, and retry. Read from the environment."""

    EWMA_ALPHA: float = field(default_factory=lambda: _env("EWMA_ALPHA", float, 0.2))
    CB_FAILURE_THRESHOLD: int = field(default_factory=lambda: _env("CB_FAILURE_THRESHOLD", int, 3))
    CB_OPEN_DURATION_MS: int = field(default_factory=lambda: _env("CB_OPEN_DURATION_MS", int, 15_000))
    LEASE_DURATION_MS: int = field(default_factory=lambda: _env("LEASE_DURATION_MS", int, 30_000))
    MAX_RETRY_ATTEMPTS: int = field(default_factory=lambda: _env("MAX_RETRY_ATTEMPTS", int, 3))
    JITTER_MAX_MS: int = field(default_factory=lambda: _env("JITTER_MAX_MS", int, 1_000))
    DISPATCH_TIMEOUT_MS: int = field(default_factory=lambda: _env("DISPATCH_TIMEOUT_MS", int, 10_000))
    EWMA_BOOTSTRAP_MS: int = field(default_factory=lambda: _env("EWMA_BOOTSTRAP_MS", int, 500))
    SJF_SHOT_THRESHOLD: int = field(default_factory=lambda: _env("SJF_SHOT_THRESHOLD", int, 500))
    SJF_BONUS: int = field(default_factory=lambda: _env("SJF_BONUS", int, 5))

    @classmethod
    def from_env(cls) -> "LoadBalancerConfig":
        return cls()
