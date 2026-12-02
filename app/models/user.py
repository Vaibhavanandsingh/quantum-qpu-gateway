from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True, slots=True)
class AuthenticatedUser:
    id: UUID
    role: str
    tier_weight: int
    max_concurrent_jobs: int
    daily_shot_quota: int
