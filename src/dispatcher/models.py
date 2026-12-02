from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True, slots=True)
class NodeSnapshot:
    node_id: str
    endpoint_url: str
    max_qubits: int
    max_concurrency: int
    weight: int
    status: str
    cb_state: str
    inflight: int
    ewma_latency_ms: float
    failure_count: int
    reset_at: int


@dataclass(slots=True)
class DispatchError:
    http_status: int | None
    message: str
    is_timeout: bool = False


@dataclass(slots=True)
class Job:
    id: str
    user_id: str
    assigned_node_id: str | None = None
    status: str = "QUEUED"
    base_priority: int = 10
    required_qubits: int = 4
    shots: int = 1000
    estimated_duration_ms: int = 500
    retry_count: int = 0
    queued_at: datetime | None = None
    scheduled_for: datetime | None = None
    payload: dict = field(default_factory=dict)
    tier_weight: int = 10
    max_concurrent_jobs: int = 3
    error_message: str | None = None
