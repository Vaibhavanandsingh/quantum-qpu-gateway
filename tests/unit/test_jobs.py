import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient

from app.scoring import compute_composite_score, compute_sjf_bonus
from tests.support import FakeRedis, MemoryDB, build_app, connect, user


@pytest.fixture
def world(monkeypatch):
    db = MemoryDB()
    redis = FakeRedis()
    account = user()
    holder = {"user": account}

    async def authenticate(_request):
        return holder["user"]

    monkeypatch.setattr("app.middleware.auth.authenticate_request", authenticate)
    monkeypatch.setattr("app.db.pool.get_conn", connect(db))
    monkeypatch.setattr("app.redis_client.client.get_redis", lambda: redis)
    return {"db": db, "redis": redis, "holder": holder, "app": build_app()}


@pytest.fixture
async def client(world):
    async with AsyncClient(transport=ASGITransport(app=world["app"]), base_url="http://test") as http:
        yield http


def _job_body(**overrides):
    body = {"payload": {"type": "circuit", "qubits": [0, 1]}, "shots": 100, "base_priority": 10}
    body.update(overrides)
    return body


async def test_missing_idempotency_key_is_400(client, world):
    response = await client.post("/v1/jobs", json=_job_body())
    assert response.status_code == 400
    assert response.json() == {
        "error": "Missing Idempotency-Key header",
        "code": "INVALID_REQUEST",
    }
    assert world["db"].jobs == {}
    assert world["redis"].store == {}


async def test_redis_unavailable_is_503_and_skips_postgres(client, world):
    world["redis"].fail = True
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "abc"},
        json=_job_body(),
    )
    assert response.status_code == 503
    assert response.json()["code"] == "SERVICE_UNAVAILABLE"
    assert world["db"].jobs == {}


async def test_first_submit_reserves_then_stores_response(client, world):
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "once"},
        json=_job_body(),
    )
    assert response.status_code == 202
    key = f"idempotency:{world['holder']['user'].id}:once"
    assert world["redis"].calls[0] == ("set", key, "", True, 86400)
    assert world["redis"].store[key] == response.text
    assert len(world["db"].jobs) == 1


async def test_replay_returns_cached_202_without_a_second_job(client, world):
    headers = {"Idempotency-Key": "same"}
    first = await client.post("/v1/jobs", headers=headers, json=_job_body())
    second = await client.post("/v1/jobs", headers=headers, json=_job_body(shots=5))
    assert first.status_code == 202
    assert second.status_code == 202
    assert second.json() == first.json()
    assert len(world["db"].jobs) == 1


async def test_same_header_is_scoped_per_user(client, world):
    headers = {"Idempotency-Key": "shared"}
    first = await client.post("/v1/jobs", headers=headers, json=_job_body())
    world["holder"]["user"] = user(role="RESEARCHER", tier_weight=50)
    second = await client.post("/v1/jobs", headers=headers, json=_job_body())
    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["job_id"] != second.json()["job_id"]
    assert len(world["redis"].store) == 2
    assert len(world["db"].jobs) == 2


async def test_quota_boundary_is_accepted(client, world):
    world["holder"]["user"] = user(quota=10)
    world["db"].jobs[uuid.uuid4()] = {
        "user_id": world["holder"]["user"].id,
        "shots": 9,
        "status": "QUEUED",
    }
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "edge"},
        json=_job_body(shots=1),
    )
    assert response.status_code == 202


async def test_quota_one_over_is_429(client, world):
    account = user(quota=10)
    world["holder"]["user"] = account
    world["db"].jobs[uuid.uuid4()] = {"user_id": account.id, "shots": 10, "status": "QUEUED"}
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "over"},
        json=_job_body(shots=1),
    )
    assert response.status_code == 429
    body = response.json()
    assert body["code"] == "QUOTA_EXCEEDED"
    assert body["current_usage"] == 10
    assert body["quota_limit"] == 10
    reset = response.headers["x-quota-reset"]
    parsed = datetime.strptime(reset, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    assert parsed == datetime(now.year, now.month, now.day, tzinfo=timezone.utc) + timedelta(days=1)
    assert body["quota_resets_at"] == reset
    assert len(world["db"].jobs) == 1


async def test_admin_is_subject_to_quota(client, world):
    account = user(role="ADMIN", tier_weight=100, quota=5)
    world["holder"]["user"] = account
    world["db"].jobs[uuid.uuid4()] = {"user_id": account.id, "shots": 5, "status": "QUEUED"}
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "admin"},
        json=_job_body(shots=1),
    )
    assert response.status_code == 429


async def test_valid_submit_enqueues_ready_with_composite_score(client, world):
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "ready"},
        json=_job_body(shots=100, base_priority=10),
    )
    assert response.status_code == 202
    assert response.json()["status"] == "QUEUED"
    job_id = response.json()["job_id"]
    stored = world["db"].jobs[uuid.UUID(job_id)]
    assert stored["status"] == "QUEUED"
    bonus = compute_sjf_bonus(100, "circuit")
    expected = float(
        compute_composite_score(
            world["holder"]["user"].tier_weight,
            10,
            bonus,
            int(world["db"].queued_at.timestamp() * 1000),
        )
    )
    assert world["redis"].zsets["qpu:queue:ready"][job_id] == expected
    assert "qpu:queue:delayed" not in world["redis"].zsets


async def test_future_schedule_is_delayed(client, world):
    scheduled = datetime.now(timezone.utc) + timedelta(hours=1)
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "later"},
        json=_job_body(scheduled_for=scheduled.isoformat()),
    )
    assert response.status_code == 202
    assert response.json()["status"] == "DELAYED"
    job_id = response.json()["job_id"]
    score = world["redis"].zsets["qpu:queue:delayed"][job_id]
    assert score == float(int(scheduled.timestamp() * 1000))
    assert "qpu:queue:ready" not in world["redis"].zsets


async def test_missing_payload_is_422(client):
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "bad"},
        json={"shots": 1},
    )
    assert response.status_code == 422
    body = response.json()
    assert body["code"] == "VALIDATION_ERROR"
    assert body["details"]
    assert any(item["field"] == "payload" for item in body["details"])


async def test_shots_out_of_range_is_422(client):
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "shots"},
        json=_job_body(shots=1_000_001),
    )
    assert response.status_code == 422
    assert response.json()["code"] == "VALIDATION_ERROR"
    assert any(item["field"] == "shots" for item in response.json()["details"])


async def test_insert_failure_is_500_and_skips_redis(client, world):
    world["db"].fail_insert = True
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "boom"},
        json=_job_body(),
    )
    assert response.status_code == 500
    assert response.json() == {"error": "Internal server error", "code": "INTERNAL_ERROR"}
    assert world["db"].jobs == {}
    assert world["redis"].zsets == {}


async def test_redis_zadd_failure_still_returns_202(client, world):
    world["redis"].zadd_fail = True
    response = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "zadd"},
        json=_job_body(),
    )
    assert response.status_code == 202
    assert len(world["db"].jobs) == 1
    assert world["redis"].zsets == {}


async def test_owner_can_fetch_job(client, world):
    created = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "own"},
        json=_job_body(),
    )
    job_id = created.json()["job_id"]
    response = await client.get(f"/v1/jobs/{job_id}")
    assert response.status_code == 200
    body = response.json()
    assert body["job_id"] == job_id
    assert body["status"] == "QUEUED"
    assert "result" not in body
    assert "error_message" not in body
    assert body["payload"]["type"] == "circuit"


async def test_admin_can_fetch_another_users_job(client, world):
    created = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "owned"},
        json=_job_body(),
    )
    job_id = created.json()["job_id"]
    world["holder"]["user"] = user(role="ADMIN", tier_weight=100)
    response = await client.get(f"/v1/jobs/{job_id}")
    assert response.status_code == 200
    assert response.json()["job_id"] == job_id


async def test_researcher_cannot_fetch_another_users_job(client, world):
    created = await client.post(
        "/v1/jobs",
        headers={"Idempotency-Key": "private"},
        json=_job_body(),
    )
    job_id = created.json()["job_id"]
    owner = world["holder"]["user"]
    world["holder"]["user"] = user(role="RESEARCHER", tier_weight=50)
    response = await client.get(f"/v1/jobs/{job_id}")
    assert response.status_code == 403
    assert response.json() == {"error": "Access denied", "code": "FORBIDDEN"}
    assert response.headers["x-user-id"] == str(world["holder"]["user"].id)
    assert owner.id != world["holder"]["user"].id


async def test_unknown_job_is_404(client):
    response = await client.get(f"/v1/jobs/{uuid.uuid4()}")
    assert response.status_code == 404
    assert response.json() == {"error": "Job not found", "code": "NOT_FOUND"}


async def test_completed_job_includes_result(client, world):
    job_id = uuid.uuid4()
    account = world["holder"]["user"]
    world["db"].jobs[job_id] = {
        "id": job_id,
        "user_id": account.id,
        "status": "COMPLETED",
        "queued_at": world["db"].queued_at,
        "started_at": world["db"].queued_at,
        "completed_at": world["db"].queued_at,
        "assigned_node_id": "qpu-photonic-alpha",
        "result": {"counts": {"0": 10}},
        "error_message": None,
        "retry_count": 0,
        "payload": {"type": "circuit"},
    }
    response = await client.get(f"/v1/jobs/{job_id}")
    assert response.status_code == 200
    assert response.json()["result"] == {"counts": {"0": 10}}
    assert "error_message" not in response.json()


async def test_failed_job_includes_error_and_retry_count(client, world):
    job_id = uuid.uuid4()
    account = world["holder"]["user"]
    world["db"].jobs[job_id] = {
        "id": job_id,
        "user_id": account.id,
        "status": "FAILED",
        "queued_at": world["db"].queued_at,
        "started_at": world["db"].queued_at,
        "completed_at": world["db"].queued_at,
        "assigned_node_id": None,
        "result": None,
        "error_message": "timeout",
        "retry_count": 3,
        "payload": {"type": "circuit"},
    }
    response = await client.get(f"/v1/jobs/{job_id}")
    body = response.json()
    assert response.status_code == 200
    assert body["error_message"] == "timeout"
    assert body["retry_count"] == 3
    assert "result" not in body
