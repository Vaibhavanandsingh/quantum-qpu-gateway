import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI

from app.errors import register_exception_handlers
from app.middleware.auth import AuthMiddleware
from app.middleware.idempotency import IdempotencyMiddleware
from app.middleware.quota import QuotaMiddleware
from app.middleware.rbac import RBACMiddleware
from app.middleware.user_id import UserIdMiddleware
from app.models.user import AuthenticatedUser
from app.routes.jobs import router


def build_app() -> FastAPI:
    application = FastAPI()
    register_exception_handlers(application)
    application.include_router(router)
    application.add_middleware(QuotaMiddleware)
    application.add_middleware(IdempotencyMiddleware)
    application.add_middleware(RBACMiddleware)
    application.add_middleware(AuthMiddleware)
    application.add_middleware(UserIdMiddleware)
    return application


class MemoryTx:
    def __init__(self, db: "MemoryDB") -> None:
        self.db = db
        self.pending = None
        self.committed = False
        self.finished = False

    async def start(self) -> None:
        return None

    async def commit(self) -> None:
        if self.pending is not None:
            self.db.jobs[self.pending["id"]] = self.pending
        self.committed = True
        self.finished = True

    async def rollback(self) -> None:
        if self.finished:
            return
        self.pending = None
        self.finished = True


class MemoryDB:
    def __init__(self) -> None:
        self.jobs: dict = {}
        self.fail_insert = False
        self.queued_at = datetime(2026, 6, 1, tzinfo=timezone.utc)
        self.user_row = None
        self.api_rows: list = []
        self.open_tx: MemoryTx | None = None

    def transaction(self) -> MemoryTx:
        self.open_tx = MemoryTx(self)
        return self.open_tx

    async def fetchval(self, query, *args):
        if "SUM(shots)" not in query:
            return 0
        user_id = args[0]
        return sum(
            job["shots"]
            for job in self.jobs.values()
            if job["user_id"] == user_id and job["status"] not in ("CANCELLED", "FAILED")
        )

    async def fetch(self, query, *args):
        if "api_keys" not in query:
            return []
        prefix = args[0] if args else None
        return [row for row in self.api_rows if row["key_prefix"] == prefix]

    async def fetchrow(self, query, *args):
        if "INSERT INTO jobs" in query:
            if self.fail_insert:
                raise RuntimeError("insert failed")
            job = {
                "id": uuid.uuid4(),
                "user_id": args[0],
                "status": args[1],
                "base_priority": args[2],
                "required_qubits": args[3],
                "shots": args[4],
                "estimated_duration_ms": args[5],
                "payload": args[6],
                "scheduled_for": args[7],
                "queued_at": self.queued_at,
                "started_at": None,
                "completed_at": None,
                "assigned_node_id": None,
                "result": None,
                "error_message": None,
                "retry_count": 0,
            }
            if self.open_tx is None:
                raise RuntimeError("insert outside a transaction")
            self.open_tx.pending = job
            return job
        if "FROM jobs" in query:
            return self.jobs.get(args[0])
        if "FROM users" in query:
            return self.user_row
        return None


class FakeRedis:
    def __init__(self, *, fail: bool = False, zadd_fail: bool = False) -> None:
        self.fail = fail
        self.zadd_fail = zadd_fail
        self.store: dict[str, str] = {}
        self.zsets: dict[str, dict] = {}
        self.calls: list[tuple] = []

    def _guard(self) -> None:
        if self.fail:
            raise ConnectionError("redis down")

    async def set(self, key, value, nx=False, ex=None):
        self._guard()
        self.calls.append(("set", key, value, nx, ex))
        if nx and key in self.store:
            return None
        self.store[key] = value
        return True

    async def get(self, key):
        self._guard()
        return self.store.get(key)

    async def delete(self, key):
        self._guard()
        self.store.pop(key, None)
        return 1

    async def zadd(self, key, mapping):
        if self.zadd_fail:
            raise ConnectionError("zadd failed")
        self._guard()
        self.zsets.setdefault(key, {}).update(mapping)
        return len(mapping)

    async def zscore(self, key, member):
        self._guard()
        return self.zsets.get(key, {}).get(str(member))


def connect(db: MemoryDB):
    @asynccontextmanager
    async def get_conn():
        yield db

    return get_conn


def user(
    *,
    role: str = "STANDARD",
    tier_weight: int = 10,
    quota: int = 10000,
    user_id: uuid.UUID | None = None,
) -> AuthenticatedUser:
    return AuthenticatedUser(
        id=user_id or uuid.uuid4(),
        role=role,
        tier_weight=tier_weight,
        max_concurrent_jobs=3,
        daily_shot_quota=quota,
    )
