from datetime import datetime, timezone

import pytest
from redis.exceptions import ResponseError

from src.dispatcher.circuit_breaker import CircuitBreakerManager
from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.dispatcher import dispatch_once
from src.dispatcher.ewma import update_ewma
from src.dispatcher.lua_scripts import run_dequeue_lease
from src.dispatcher.routing import compute_node_cost, select_best_node
from src.dispatcher.watchdog import reclaim_expired_leases
from src.dispatcher.models import NodeSnapshot
from tests.load_balancer_fakes import Gateway

pytest.importorskip("fakeredis")
from fakeredis import FakeAsyncRedis  # noqa: E402


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    async def sleep(_seconds):
        return None

    monkeypatch.setattr("src.dispatcher.dispatcher.asyncio.sleep", sleep)
    monkeypatch.setattr("src.dispatcher.watchdog.asyncio.sleep", sleep)


def _redis():
    return FakeAsyncRedis(decode_responses=True)


def _config(**overrides) -> LoadBalancerConfig:
    return LoadBalancerConfig(**overrides)


def _ready(pg: Gateway, job_id="job-1", score=1):
    return score


async def _ok(_url, _payload):
    return 200, {"counts": {"0": 1}}


async def test_config_reads_environment_and_falls_back(monkeypatch):
    for name in (
        "EWMA_ALPHA",
        "CB_FAILURE_THRESHOLD",
        "CB_OPEN_DURATION_MS",
        "LEASE_DURATION_MS",
        "MAX_RETRY_ATTEMPTS",
        "JITTER_MAX_MS",
        "DISPATCH_TIMEOUT_MS",
        "EWMA_BOOTSTRAP_MS",
        "SJF_SHOT_THRESHOLD",
        "SJF_BONUS",
    ):
        monkeypatch.delenv(name, raising=False)
    config = LoadBalancerConfig.from_env()
    assert config.EWMA_ALPHA == 0.2
    assert config.CB_FAILURE_THRESHOLD == 3
    assert config.CB_OPEN_DURATION_MS == 15_000
    assert config.LEASE_DURATION_MS == 30_000
    assert config.MAX_RETRY_ATTEMPTS == 3
    assert config.JITTER_MAX_MS == 1_000
    assert config.DISPATCH_TIMEOUT_MS == 10_000
    assert config.EWMA_BOOTSTRAP_MS == 500
    assert config.SJF_SHOT_THRESHOLD == 500
    assert config.SJF_BONUS == 5
    monkeypatch.setenv("EWMA_ALPHA", "0.5")
    monkeypatch.setenv("CB_OPEN_DURATION_MS", "1500")
    loaded = LoadBalancerConfig()
    assert loaded.EWMA_ALPHA == 0.5
    assert loaded.CB_OPEN_DURATION_MS == 1500


def test_config_rejects_uncastable_values(monkeypatch):
    monkeypatch.setenv("LEASE_DURATION_MS", "soon")
    with pytest.raises(ValueError, match="LEASE_DURATION_MS"):
        LoadBalancerConfig()


def test_cost_formula_and_empty_selection():
    node = NodeSnapshot(
        node_id="n",
        endpoint_url="http://n",
        max_qubits=8,
        max_concurrency=2,
        weight=4,
        status="HEALTHY",
        cb_state="CLOSED",
        inflight=1,
        ewma_latency_ms=200,
        failure_count=0,
        reset_at=0,
    )
    assert compute_node_cost(node) == ((1 + 1) / 4) * 200
    with pytest.raises(ValueError):
        select_best_node([])


async def test_no_eligible_nodes_defers_dispatch():
    redis = _redis()
    pg = Gateway()
    pg.add_user()
    pg.add_node(max_qubits=4)
    pg.add_job(required_qubits=10)
    await redis.zadd("qpu:queue:ready", {"job-1": 10})
    assert await dispatch_once(redis, pg, _config(), _ok) is None
    assert await redis.zscore("qpu:queue:ready", "job-1") == 10
    assert pg.jobs["job-1"]["status"] == "QUEUED"


async def test_user_at_concurrency_cap_skips_job():
    redis = _redis()
    pg = Gateway()
    pg.add_user(max_concurrent_jobs=1)
    pg.add_node()
    pg.add_job()
    await redis.set("ratelimit:user-1", 1)
    await redis.zadd("qpu:queue:ready", {"job-1": 10})
    assert await dispatch_once(redis, pg, _config(), _ok) is None
    assert await redis.zscore("qpu:queue:ready", "job-1") == 10
    assert pg.jobs["job-1"]["status"] == "QUEUED"
    assert await redis.get("ratelimit:user-1") == "1"


async def test_missing_queue_member_does_not_block_or_leak_inflight():
    redis = _redis()
    pg = Gateway()
    pg.add_user()
    pg.add_node()
    pg.add_job(job_id="job-real")
    await redis.zadd("qpu:queue:ready", {"ghost": 1, "job-real": 2})

    assert await dispatch_once(redis, pg, _config(), _ok) == "job-real"
    assert await redis.zscore("qpu:queue:ready", "ghost") is None
    assert pg.jobs["job-real"]["status"] == "COMPLETED"
    assert int(await redis.get("qpu:node:qpu-fast:inflight") or 0) == 0
    assert int(await redis.get("ratelimit:user-1") or 0) == 0


async def test_4xx_no_retry_count_increment():
    redis = _redis()
    pg = Gateway()
    pg.add_user()
    pg.add_node()
    pg.add_job()
    await redis.zadd("qpu:queue:ready", {"job-1": 10})

    async def post(_url, _payload):
        return 400, {"detail": "bad payload"}

    assert await dispatch_once(redis, pg, _config(), post) == "job-1"
    assert pg.jobs["job-1"]["status"] == "FAILED"
    assert pg.jobs["job-1"]["retry_count"] == 0
    assert await redis.zscore("qpu:queue:ready", "job-1") is None
    assert int(await redis.get("qpu:node:qpu-fast:inflight") or 0) == 0


async def test_ewma_alpha_config_respected():
    sample = 100.0
    first = await update_ewma("node-a", sample, _redis(), _config(EWMA_ALPHA=0.2, EWMA_BOOTSTRAP_MS=500))
    second = await update_ewma("node-a", sample, _redis(), _config(EWMA_ALPHA=0.5, EWMA_BOOTSTRAP_MS=500))
    assert first == 0.2 * sample + 0.8 * 500
    assert second == 0.5 * sample + 0.5 * 500
    assert first != second


async def test_cb_hash_fields_present():
    redis = _redis()
    manager = CircuitBreakerManager()
    config = _config()
    assert await manager.get_state("qpu-a", redis) == "CLOSED"
    now = 1_000_000
    for _ in range(config.CB_FAILURE_THRESHOLD):
        state = await manager.record_failure("qpu-a", redis, config, now_ms=now)
    assert state == "OPEN"
    data = await redis.hgetall("qpu:node:qpu-a:cb")
    assert set(data) >= {"state", "failure_count", "reset_at"}
    assert data["state"] == "OPEN"
    assert int(data["failure_count"]) == 3
    assert int(data["reset_at"]) == now + config.CB_OPEN_DURATION_MS

    assert await manager.get_state("qpu-a", redis, now_ms=int(data["reset_at"])) == "HALF_OPEN"
    await manager.record_success("qpu-a", redis)
    closed = await redis.hgetall("qpu:node:qpu-a:cb")
    assert closed["state"] == "CLOSED"
    assert int(closed["failure_count"]) == 0

    await redis.hset("qpu:node:qpu-a:cb", mapping={"state": "HALF_OPEN", "failure_count": 0, "reset_at": 0})
    opened = await manager.record_failure("qpu-a", redis, config, now_ms=now)
    assert opened == "OPEN"
    assert int(await redis.hget("qpu:node:qpu-a:cb", "reset_at")) == now + config.CB_OPEN_DURATION_MS


async def test_cb_success_resets_closed_failure_count_and_ignores_open():
    redis = _redis()
    manager = CircuitBreakerManager()
    await manager.record_failure("node", redis, _config(), now_ms=10)
    await manager.record_success("node", redis)
    assert int(await redis.hget("qpu:node:node:cb", "failure_count")) == 0
    assert await redis.hget("qpu:node:node:cb", "state") == "CLOSED"
    await redis.hset("qpu:node:node:cb", "state", "OPEN")
    await manager.record_success("node", redis)
    assert await redis.hget("qpu:node:node:cb", "state") == "OPEN"


async def test_cb_malformed_hash_is_reset(caplog):
    redis = _redis()
    await redis.hset("qpu:node:node:cb", mapping={"state": "BROKEN", "failure_count": "x", "ewma_latency_ms": "12"})
    assert await CircuitBreakerManager().get_state("node", redis) == "CLOSED"
    data = await redis.hgetall("qpu:node:node:cb")
    assert data["state"] == "CLOSED"
    assert data["ewma_latency_ms"] == "12"
    assert "malformed" in caplog.text


async def test_watchdog_reclaims_expired_lease():
    redis = _redis()
    pg = Gateway()
    pg.add_user(tier_weight=100)
    queued_at = datetime(2026, 6, 1, tzinfo=timezone.utc)
    pg.add_job(status="RUNNING", assigned_node_id="qpu-fast", queued_at=queued_at, shots=1000, base_priority=10)
    lease = 1_700_000_000_000
    await redis.zadd("qpu:processing", {"job-1": lease})
    await redis.set("qpu:node:qpu-fast:inflight", 2)
    await redis.set("ratelimit:user-1", 2)
    reclaimed = await reclaim_expired_leases(redis, pg, _config(), now_ms=lease)
    assert reclaimed == 1
    score = await redis.zscore("qpu:queue:ready", "job-1")
    assert int(score) % 10**13 == int(queued_at.timestamp() * 1000)
    assert int(await redis.get("qpu:node:qpu-fast:inflight")) == 1
    assert int(await redis.get("ratelimit:user-1")) == 1
    assert pg.jobs["job-1"]["status"] == "QUEUED"
    assert pg.jobs["job-1"]["assigned_node_id"] is None
    assert await redis.zscore("qpu:processing", "job-1") is None


async def test_lua_keys_are_documented_in_the_loaded_script():
    from src.dispatcher.lua_scripts import DEQUEUE_LEASE_SCRIPT

    assert "ZPOPMIN" in DEQUEUE_LEASE_SCRIPT
    assert "ERR_QUEUE_EMPTY" in DEQUEUE_LEASE_SCRIPT
    assert "qpu:queue:ready" not in DEQUEUE_LEASE_SCRIPT.split("local", 1)[-1]


def test_selects_the_lower_cost_node():
    slow = NodeSnapshot("slow", "http://s", 32, 2, 1, "HEALTHY", "CLOSED", 0, 800, 0, 0)
    fast = NodeSnapshot("fast", "http://f", 32, 2, 1, "HEALTHY", "CLOSED", 0, 150, 0, 0)
    assert select_best_node([slow, fast]).node_id == "fast"
