import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient
from jose import jwt

from app.config import get_settings
from app.db.pool import get_conn
from app.main import app
from app.redis_client.client import get_redis
from app.scoring import compute_composite_score, compute_sjf_bonus


class _Lifespan:
    def __init__(self, application) -> None:
        self.application = application
        self._task = None
        self._shutdown = asyncio.Event()
        self._started = asyncio.Event()

    async def __aenter__(self):
        async def receive():
            if not self._started.is_set():
                return {"type": "lifespan.startup"}
            await self._shutdown.wait()
            return {"type": "lifespan.shutdown"}

        async def send(message):
            if message["type"] == "lifespan.startup.complete":
                self._started.set()
            elif message["type"] == "lifespan.startup.failed":
                self._started.set()
                raise RuntimeError(message.get("message"))
            elif message["type"] == "lifespan.shutdown.complete":
                return

        self._task = asyncio.create_task(self.application({"type": "lifespan"}, receive, send))
        await self._started.wait()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self._shutdown.set()
        await self._task


@pytest.fixture
async def client():
    async with _Lifespan(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as http:
            yield http


def _token(user_id) -> str:
    settings = get_settings()
    return jwt.encode(
        {
            "sub": str(user_id),
            "iss": settings.jwt_issuer,
            "aud": settings.jwt_audience,
            "exp": datetime.now(timezone.utc) + timedelta(minutes=15),
        },
        settings.jwt_secret,
        algorithm="HS256",
    )


async def _user(*, role="STANDARD", tier_weight=10, quota=100000):
    async with get_conn() as conn:
        return await conn.fetchval(
            """
            INSERT INTO users (email, password_hash, role, tier_weight, daily_shot_quota)
            VALUES ($1, 'hash', $2, $3, $4)
            RETURNING id
            """,
            f"{uuid.uuid4()}@example.com",
            role,
            tier_weight,
            quota,
        )


async def test_post_job_happy_path_and_replay(client):
    user_id = await _user(tier_weight=10)
    headers = {"Authorization": f"Bearer {_token(user_id)}", "Idempotency-Key": f"happy-{user_id}"}
    body = {"payload": {"type": "circuit"}, "shots": 100, "base_priority": 20}
    first = await client.post("/v1/jobs", headers=headers, json=body)
    assert first.status_code == 202
    job_id = first.json()["job_id"]
    assert first.json()["status"] == "QUEUED"

    async with get_conn() as conn:
        row = await conn.fetchrow("SELECT status, queued_at, base_priority, shots FROM jobs WHERE id = $1", uuid.UUID(job_id))
        count = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE user_id = $1", user_id)
    assert row["status"] == "QUEUED"
    assert count == 1
    bonus = compute_sjf_bonus(100, "circuit")
    expected = float(
        compute_composite_score(10, row["base_priority"], bonus, int(row["queued_at"].timestamp() * 1000))
    )
    redis = get_redis()
    assert await redis.zscore("qpu:queue:ready", job_id) == expected

    second = await client.post("/v1/jobs", headers=headers, json=body)
    assert second.status_code == 202
    assert second.json()["job_id"] == job_id
    async with get_conn() as conn:
        count = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE user_id = $1", user_id)
    assert count == 1


async def test_redis_failure_during_idempotency_returns_503(client, monkeypatch):
    user_id = await _user()

    class DeadRedis:
        async def set(self, *args, **kwargs):
            raise ConnectionError("redis down")

        async def get(self, *args, **kwargs):
            raise ConnectionError("redis down")

    monkeypatch.setattr("app.redis_client.client.get_redis", lambda: DeadRedis())
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"Bearer {_token(user_id)}", "Idempotency-Key": f"down-{user_id}"},
        json={"payload": {"type": "circuit"}, "shots": 10},
    )
    assert response.status_code == 503
    assert response.json()["code"] == "SERVICE_UNAVAILABLE"
    async with get_conn() as conn:
        count = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE user_id = $1", user_id)
    assert count == 0


async def test_delayed_job_is_routed_to_delayed_queue(client):
    user_id = await _user()
    scheduled = datetime.now(timezone.utc) + timedelta(hours=1)
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"Bearer {_token(user_id)}", "Idempotency-Key": f"delay-{user_id}"},
        json={"payload": {"type": "circuit"}, "shots": 50, "scheduled_for": scheduled.isoformat()},
    )
    assert response.status_code == 202
    assert response.json()["status"] == "DELAYED"
    job_id = response.json()["job_id"]
    async with get_conn() as conn:
        status = await conn.fetchval("SELECT status FROM jobs WHERE id = $1", uuid.UUID(job_id))
    assert status == "DELAYED"
    redis = get_redis()
    assert await redis.zscore("qpu:queue:delayed", job_id) == float(int(scheduled.timestamp() * 1000))
    assert await redis.zscore("qpu:queue:ready", job_id) is None


async def test_quota_enforcement_end_to_end(client):
    user_id = await _user(quota=100)
    headers = {"Authorization": f"Bearer {_token(user_id)}"}
    for shots, key in ((50, "a"), (40, "b")):
        response = await client.post(
            "/v1/jobs",
            headers={**headers, "Idempotency-Key": f"quota-{user_id}-{key}"},
            json={"payload": {"type": "circuit"}, "shots": shots},
        )
        assert response.status_code == 202
    rejected = await client.post(
        "/v1/jobs",
        headers={**headers, "Idempotency-Key": f"quota-{user_id}-c"},
        json={"payload": {"type": "circuit"}, "shots": 20},
    )
    assert rejected.status_code == 429
    assert rejected.json()["code"] == "QUOTA_EXCEEDED"
    assert "x-quota-reset" in rejected.headers
    async with get_conn() as conn:
        total = await conn.fetchval(
            """
            SELECT COALESCE(SUM(shots), 0)
            FROM jobs
            WHERE user_id = $1 AND status NOT IN ('CANCELLED', 'FAILED')
            """,
            user_id,
        )
    assert total <= 100
    assert total == 90
