from datetime import datetime, timezone

import httpx
import pytest

from src.dispatcher.circuit_breaker import CircuitBreakerManager
from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.dispatcher import dispatch_once
from src.dispatcher.scoring import compute_composite_score, queued_at_ms
from src.dispatcher.watchdog import reclaim_expired_leases
from src.dispatcher.models import Job
from src.mock_qpu.server import app, config as mock_config
from tests.load_balancer_fakes import Gateway

pytest.importorskip("fakeredis")
from fakeredis import FakeAsyncRedis  # noqa: E402


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    async def sleep(_seconds):
        return None

    monkeypatch.setattr("src.dispatcher.dispatcher.asyncio.sleep", sleep)


def _profiles(pg: Gateway) -> None:
    pg.add_node("qpu-fast", "http://localhost:8001", max_qubits=8, max_concurrency=2, weight=1)
    pg.add_node("qpu-large", "http://localhost:8002", max_qubits=32, max_concurrency=1, weight=1)
    pg.add_node("qpu-flaky", "http://localhost:8003", max_qubits=16, max_concurrency=2, weight=1)


async def test_routing_never_assigns_the_8_qubit_node_to_a_10_qubit_job():
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user(max_concurrent_jobs=30)
    _profiles(pg)

    async def post(_url, _payload):
        return 200, {"ok": True}

    for index in range(20):
        job_id = f"job-{index}"
        pg.add_job(job_id=job_id, required_qubits=10)
        await redis.zadd("qpu:queue:ready", {job_id: index + 1})
        await dispatch_once(redis, pg, LoadBalancerConfig(), post)
        assert pg.jobs[job_id]["assigned_node_id"] in {"qpu-large", "qpu-flaky"}


async def test_circuit_breaker_opens_and_a_later_probe_closes():
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user(max_concurrent_jobs=10)
    pg.add_node("qpu-flaky", "http://localhost:8003", max_qubits=16, max_concurrency=2)
    config = LoadBalancerConfig()
    now = 5_000_000

    async def fail(_url, _payload):
        return 503, {"detail": "QPU unavailable"}

    for index in range(3):
        job_id = f"job-{index}"
        pg.add_job(job_id=job_id, required_qubits=10)
        await redis.zadd("qpu:queue:ready", {job_id: index + 1})
        assert await dispatch_once(redis, pg, config, fail, now_ms=now) == job_id
    assert await redis.hget("qpu:node:qpu-flaky:cb", "state") == "OPEN"

    pg.add_job(job_id="held", required_qubits=10)
    await redis.zadd("qpu:queue:ready", {"held": 10})
    assert await dispatch_once(redis, pg, config, fail, now_ms=now) is None
    assert await redis.zscore("qpu:queue:ready", "held") == 10

    reset_at = int(await redis.hget("qpu:node:qpu-flaky:cb", "reset_at"))
    assert await CircuitBreakerManager().get_state("qpu-flaky", redis, now_ms=reset_at) == "HALF_OPEN"

    async def succeed(_url, _payload):
        return 200, {"ok": True}

    assert await dispatch_once(redis, pg, config, succeed, now_ms=reset_at) == "held"
    assert await redis.hget("qpu:node:qpu-flaky:cb", "state") == "CLOSED"
    assert int(await redis.hget("qpu:node:qpu-flaky:cb", "failure_count")) == 0


async def test_lease_reclaim_restores_the_composite_score():
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user(tier_weight=100)
    queued_at = datetime(2026, 6, 1, tzinfo=timezone.utc)
    pg.add_job(status="RUNNING", assigned_node_id="qpu-large", queued_at=queued_at, shots=1000, base_priority=10)
    await redis.zadd("qpu:processing", {"job-1": 100})
    await redis.set("qpu:node:qpu-large:inflight", 1)
    await redis.set("ratelimit:user-1", 1)
    await reclaim_expired_leases(redis, pg, LoadBalancerConfig(), now_ms=100)
    job = Job(id="job-1", user_id="user-1", tier_weight=100, shots=1000, base_priority=10, queued_at=queued_at)
    expected = compute_composite_score(job, queued_at_ms(queued_at), LoadBalancerConfig())
    assert await redis.zscore("qpu:queue:ready", "job-1") == expected
    assert pg.jobs["job-1"]["status"] == "QUEUED"


async def test_retry_then_success_and_dlq_after_three_failures():
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user(max_concurrent_jobs=5, tier_weight=100)
    pg.add_node()
    config = LoadBalancerConfig()
    responses = [503, 503, 200]

    async def post(_url, _payload):
        status = responses.pop(0)
        return status, {"detail": "QPU unavailable"} if status != 200 else {"ok": True}

    pg.add_job(job_id="recover")
    await redis.zadd("qpu:queue:ready", {"recover": 1})
    for _ in range(3):
        await dispatch_once(redis, pg, config, post)
    assert pg.jobs["recover"]["retry_count"] == 2
    assert pg.jobs["recover"]["status"] == "COMPLETED"

    async def always_fail(_url, _payload):
        return 503, {"detail": "QPU unavailable"}

    pg.add_job(job_id="dead")
    await redis.zadd("qpu:queue:ready", {"dead": 1})
    for _ in range(3):
        await dispatch_once(redis, pg, config, always_fail)
    assert pg.jobs["dead"]["retry_count"] == 3
    assert pg.jobs["dead"]["status"] == "FAILED"


async def test_mixed_load_drains_queues_and_inflight():
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    _profiles(pg)
    roles = [("admin", 100), ("researcher", 50), ("standard", 10)]
    for name, weight in roles:
        pg.add_user(name, tier_weight=weight, max_concurrent_jobs=250)
    qubits = [4, 10, 20]
    for index in range(200):
        user_id = roles[index % 3][0]
        pg.add_job(job_id=f"job-{index}", user_id=user_id, required_qubits=qubits[index % 3], base_priority=(index % 20) + 1)
        await redis.zadd("qpu:queue:ready", {f"job-{index}": index + 1})

    async def post(_url, _payload):
        return 200, {"ok": True}

    for _ in range(200):
        await dispatch_once(redis, pg, LoadBalancerConfig(), post)
    assert await redis.zcard("qpu:queue:ready") == 0
    assert await redis.zcard("qpu:processing") == 0
    for node_id in ("qpu-fast", "qpu-large", "qpu-flaky"):
        assert int(await redis.get(f"qpu:node:{node_id}:inflight") or 0) == 0
    assert all(job["status"] == "COMPLETED" for job in pg.jobs.values())
    for job in pg.jobs.values():
        if job["required_qubits"] > 8:
            assert job["assigned_node_id"] != "qpu-fast"


async def test_mock_qpu_health_and_execute():
    mock_config.error_rate = 0
    mock_config.latency_ms = 0
    mock_config.node_id = "qpu-fast"
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://qpu") as client:
        health = await client.get("/health")
        assert health.status_code == 200
        assert health.json()["node_id"] == "qpu-fast"
        body = await client.post("/execute", json={"circuit": []})
        assert body.status_code == 200
        assert body.json()["result"]["counts"] == {"0": 500, "1": 500}
    mock_config.error_rate = 1
    async with httpx.AsyncClient(transport=transport, base_url="http://qpu") as client:
        failed = await client.post("/execute", json={"circuit": []})
        assert failed.status_code == 503
        assert failed.json()["detail"] == "QPU unavailable"
    mock_config.error_rate = 0
