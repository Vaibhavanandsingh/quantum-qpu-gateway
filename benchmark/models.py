from dataclasses import dataclass, field
from datetime import datetime


@dataclass(slots=True)
class JobSpec:
    user_role: str
    base_priority: int
    required_qubits: int
    shots: int
    estimated_duration_ms: int
    payload: dict


@dataclass(slots=True)
class JobRecord:
    job_id: str
    submit_time: datetime
    status: str
    started_at: datetime | None
    completed_at: datetime | None
    assigned_node_id: str | None
    retry_count: int
    timed_out: bool = False


@dataclass(slots=True)
class MetricsReport:
    p50_wait_ms: float
    p95_wait_ms: float
    node_distribution: dict[str, int]
    dropped_jobs: int
    cb_trip_count: int
    retry_histogram: dict[int, int] = field(default_factory=dict)
