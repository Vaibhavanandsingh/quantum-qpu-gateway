from dataclasses import dataclass, field
from datetime import datetime


@dataclass(slots=True)
class User:
    id: str
    tier_weight: int
    max_concurrent_jobs: int = 3


@dataclass(slots=True)
class Job:
    id: str
    shots: int
    base_priority: int
    payload: dict = field(default_factory=dict)
    scheduled_for: datetime | None = None
    user_id: str | None = None
    queued_at: datetime | None = None
    retry_count: int = 0
    required_qubits: int = 4
    status: str = "QUEUED"
