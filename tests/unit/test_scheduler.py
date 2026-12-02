import asyncio
from datetime import datetime, timedelta, timezone

import pytest
from redis.exceptions import ResponseError

from scheduler.aging_sweeper import aging_sweep, run_aging_sweeper
from scheduler.concurrency_guard import check_concurrency_cap
from scheduler.config import SchedulerConfig
from scheduler.delayed_ticker import delayed_tick, run_delayed_ticker
from scheduler.dispatcher import DLQ_KEY, dispatch_once
from scheduler.errors import EmptyQueueError
from scheduler.lease_watchdog import reclaim_expired_leases
from scheduler.lua_scripts import load_dequeue_lease_script, run_dequeue_lease
from scheduler.models import Job, User
from scheduler.scorer import (
    compute_composite_score,
    compute_effective_priority,
    compute_sjf_bonus,
    enqueue_job,
)
from tests.scheduler_fakes import TablePg

pytest.importorskip("fakeredis")
from fakeredis import FakeAsyncRedis  # noqa: E402


def _config(**overrides) -> SchedulerConfig:
    return SchedulerConfig(**overrides)


def _user(**overrides) -> User:
    values = {"id": "user-1", "tier_weight": 100, "max_concurrent_jobs": 3}
    values.update(overrides)
    return User(**values)


def _job(**overrides) -> Job:
    values = {
        "id": "job-1",
        "shots": 1000,
        "base_priority": 10,
        "payload": {"type": "circuit"},
    }
    values.update(overrides)
    return Job(**values)


def _redis():
    return FakeAsyncRedis(decode_responses=True)


async def test_config_defaults_and_env_overrides(monkeypatch):
    monkeypatch.delenv("SJF_SHOT_THRESHOLD", raising=False)
    monkeypatch.delenv("AGING_FACTOR", raising=False)
    config = SchedulerConfig.from_env()
    assert config.sjf_shot_threshold == 100
    assert config.sjf_bonus_value == 5
    assert config.aging_interval_seconds == 5.0
    assert config.aging_threshold_seconds == 30.0
    assert config.aging_factor == 1.0
    assert config.dispatch_lease_ms == 30000
    assert config.delayed_tick_interval_seconds == 1.0

    monkeypatch.setenv("SJF_SHOT_THRESHOLD", "40")
    monkeypatch.setenv("SJF_BONUS_VALUE", "5")
    monkeypatch.setenv("AGING_INTERVAL_SECONDS", "2.5")
    monkeypatch.setenv("AGING_THRESHOLD_SECONDS", "12")
    monkeypatch.setenv("AGING_FACTOR", "0.25")
    monkeypatch.setenv("DISPATCH_LEASE_MS", "1500")
    monkeypatch.setenv("DELAYED_TICK_INTERVAL_SECONDS", "0.5")
    loaded = SchedulerConfig.from_env()
    assert loaded.sjf_shot_threshold == 40
    assert loaded.aging_interval_seconds == 2.5
    assert loaded.aging_factor == 0.25
    assert loaded.dispatch_lease_ms == 1500
    assert loaded.delayed_tick_interval_seconds == 0.5


def test_config_rejects_uncastable_env(monkeypatch):
    monkeypatch.setenv("DISPATCH_LEASE_MS", "soon")
    with pytest.raises(ValueError, match="DISPATCH_LEASE_MS"):
        SchedulerConfig.from_env()


def test_sjf_bonus_is_applied_once_for_either_criterion():
    config = _config()
    assert compute_sjf_bonus(_job(shots=100), config) == 5
    assert compute_sjf_bonus(_job(shots=1, payload={"type": "calibration"}), config) == 5
    assert compute_sjf_bonus(_job(shots=1000, payload={"calibration": True}), config) == 5
    both = _job(shots=10, payload={"type": "calibration", "calibration": True})
    assert compute_sjf_bonus(both, config) == config.sjf_bonus_value


def test_sjf_bonus_is_zero_when_ineligible():
    config = _config()
    job = _job(shots=101, payload={"type": "circuit", "calibration": False})
    assert compute_sjf_bonus(job, config) == 0


def test_effective_priority_adds_tier_base_and_bonus():
    config = _config()
    user = _user(tier_weight=50)
    job = _job(shots=10, base_priority=20)
    assert compute_effective_priority(user, job, config) == 50 + 20 + 5


def test_missing_tier_weight_defaults_to_standard(caplog):
    config = _config()
    score = compute_composite_score(_user(tier_weight=0), _job(base_priority=10, shots=1000), 1_700_000_000_000, config)
    expected = (1000 - (10 + 10)) * 10**13 + 1_700_000_000_000
    assert score == expected
    assert "tier_weight" in caplog.text


@pytest.mark.parametrize("priority", [0, 101, -1])
def test_composite_score_rejects_base_priority_outside_range(priority):
    with pytest.raises(ValueError, match="base_priority"):
        compute_effective_priority(_user(), _job(base_priority=priority), _config())


async def test_enqueue_routes_immediate_jobs_to_ready_and_delayed_jobs_only_to_delayed():
    redis = _redis()
    config = _config()
    user = _user()
    immediate = _job(id="ready-job")
    when = datetime(2026, 6, 1, tzinfo=timezone.utc)
    delayed = _job(id="later-job", scheduled_for=when)

    await enqueue_job(immediate, user, redis, config, enqueue_ts_ms=1_700_000_000_000)
    await enqueue_job(delayed, user, redis, config)

    ready = await redis.zrange("qpu:queue:ready", 0, -1)
    delayed_ids = await redis.zrange("qpu:queue:delayed", 0, -1)
    assert ready == ["ready-job"]
    assert delayed_ids == ["later-job"]
    assert await redis.zscore("qpu:queue:delayed", "later-job") == int(when.timestamp() * 1000)
    stored = await redis.zrange("qpu:queue:ready", 0, -1)
    assert all(isinstance(member, str) and member != str(immediate.payload) for member in stored)


async def test_past_scheduled_for_stays_on_the_delayed_queue():
    redis = _redis()
    when = datetime.now(timezone.utc) - timedelta(seconds=5)
    await enqueue_job(_job(scheduled_for=when), _user(), redis, _config())
    assert await redis.zcard("qpu:queue:ready") == 0
    assert await redis.zcard("qpu:queue:delayed") == 1


async def test_enqueue_propagates_redis_response_errors():
    class Broken:
        async def zadd(self, *args, **kwargs):
            raise ResponseError("ZADD failed")

    with pytest.raises(ResponseError, match="ZADD failed"):
        await enqueue_job(_job(), _user(), Broken(), _config())


async def test_enqueue_rejects_invalid_priority_before_redis_write():
    class Broken:
        async def zadd(self, *args, **kwargs):
            raise AssertionError("redis was written")

    with pytest.raises(ValueError):
        await enqueue_job(_job(base_priority=0), _user(), Broken(), _config())


def _exact_score(enqueue_ts_ms: int) -> float:
    return compute_composite_score(_user(tier_weight=100), _job(shots=1000, base_priority=10), enqueue_ts_ms, _config())


async def test_aging_sweep_updates_only_jobs_waiting_longer_than_the_threshold():
    redis = _redis()
    config = _config()
    stale_ts = 1_700_000_000_000
    fresh_ts = stale_ts + 60_000
    await redis.zadd("qpu:queue:ready", {"stale": _exact_score(stale_ts), "fresh": _exact_score(fresh_ts)})
    now_ms = fresh_ts
    updated = await aging_sweep(redis, config, now_ms=now_ms)
    assert updated == 1
    original_stale = _exact_score(stale_ts)
    assert await redis.zscore("qpu:queue:ready", "stale") < original_stale
    assert await redis.zscore("qpu:queue:ready", "fresh") == _exact_score(fresh_ts)
    assert await redis.zcard("qpu:queue:ready") == 2


async def test_aging_sweep_does_not_change_a_job_at_exactly_thirty_seconds():
    redis = _redis()
    ts = 1_700_000_000_000
    await redis.zadd("qpu:queue:ready", {"edge": _exact_score(ts)})
    updated = await aging_sweep(redis, _config(), now_ms=ts + 30_000)
    assert updated == 0
    assert await redis.zscore("qpu:queue:ready", "edge") == _exact_score(ts)


async def test_aging_sweep_skips_unexpected_scores_and_survives_redis_errors(caplog):
    redis = _redis()
    await redis.zadd("qpu:queue:ready", {"odd": 10})
    assert await aging_sweep(redis, _config(), now_ms=10**15) == 0
    assert await redis.zscore("qpu:queue:ready", "odd") == 10

    class Down:
        async def zrange(self, *args, **kwargs):
            raise ConnectionError("redis down")

    assert await aging_sweep(Down(), _config(), now_ms=1) == 0
    assert "redis unavailable" in caplog.text


async def test_aging_sweep_uses_xx_and_never_inserts_new_members():
    class RecordingRedis:
        def __init__(self):
            self.xx = []

        async def zrange(self, *args, **kwargs):
            return [("job-1", _exact_score(1_700_000_000_000))]

        def pipeline(self, transaction=False):
            return self

        def zadd(self, key, mapping, xx=False, **kwargs):
            self.xx.append(xx)
            return self

        async def execute(self):
            return [1]

    redis = RecordingRedis()
    updated = await aging_sweep(redis, _config(), now_ms=1_700_000_000_000 + 40_000)
    assert updated == 1
    assert redis.xx == [True]


async def test_aging_sweeper_sleeps_for_the_configured_interval(monkeypatch):
    slept = []

    async def stop_after_sleep(seconds):
        slept.append(seconds)
        raise asyncio.CancelledError

    monkeypatch.setattr("scheduler.aging_sweeper.asyncio.sleep", stop_after_sleep)
    with pytest.raises(asyncio.CancelledError):
        await run_aging_sweeper(_redis(), _config(aging_interval_seconds=5.0))
    assert slept == [5.0]


async def test_delayed_tick_promotes_due_jobs_with_the_promotion_timestamp():
    redis = _redis()
    pg = TablePg()
    pg.users["user-1"] = {"tier_weight": 100, "max_concurrent_jobs": 3}
    pg.jobs["job-1"] = {
        "id": "job-1",
        "user_id": "user-1",
        "base_priority": 10,
        "shots": 1000,
        "payload": {"type": "circuit"},
        "status": "DELAYED",
        "queued_at": datetime(2026, 6, 1, tzinfo=timezone.utc),
        "retry_count": 0,
        "required_qubits": 4,
        "assigned_node_id": None,
    }
    scheduled_ms = 1_600_000_000_000
    promotion_ms = 1_700_000_000_000
    await redis.zadd("qpu:queue:delayed", {"job-1": scheduled_ms, "future": promotion_ms + 10_000})

    promoted = await delayed_tick(redis, pg, _config(), clock=lambda: promotion_ms)

    assert promoted == 1
    assert await redis.zscore("qpu:queue:delayed", "job-1") is None
    score = await redis.zscore("qpu:queue:ready", "job-1")
    assert int(score) % 10**13 == promotion_ms
    assert pg.jobs["job-1"]["status"] == "QUEUED"
    assert await redis.zscore("qpu:queue:delayed", "future") == promotion_ms + 10_000


async def test_delayed_tick_removes_dangling_ids_and_keeps_redis_promotion_when_postgres_fails(caplog):
    redis = _redis()
    pg = TablePg()
    pg.users["user-1"] = {"tier_weight": 100, "max_concurrent_jobs": 1}
    pg.jobs["job-1"] = {
        "id": "job-1",
        "user_id": "user-1",
        "base_priority": 10,
        "shots": 1000,
        "payload": {},
        "status": "DELAYED",
        "queued_at": datetime(2026, 6, 1, tzinfo=timezone.utc),
        "retry_count": 0,
        "required_qubits": 4,
        "assigned_node_id": None,
    }
    pg.fail_updates = True
    await redis.zadd("qpu:queue:delayed", {"missing": 1, "job-1": 1})
    promoted = await delayed_tick(redis, pg, _config(), clock=lambda: 1_700_000_000_000)
    assert promoted == 1
    assert await redis.zscore("qpu:queue:delayed", "missing") is None
    assert await redis.zscore("qpu:queue:ready", "job-1") is not None
    assert pg.jobs["job-1"]["status"] == "DELAYED"
    assert "dangling" in caplog.text
    assert "QUEUED" in caplog.text


async def test_delayed_ticker_sleeps_for_the_configured_interval(monkeypatch):
    slept = []

    async def stop_after_sleep(seconds):
        slept.append(seconds)
        raise asyncio.CancelledError

    monkeypatch.setattr("scheduler.delayed_ticker.asyncio.sleep", stop_after_sleep)

    class Empty:
        async def zrangebyscore(self, *args, **kwargs):
            return []

    with pytest.raises(asyncio.CancelledError):
        await run_delayed_ticker(Empty(), TablePg(), _config(delayed_tick_interval_seconds=1.0))
    assert slept == [1.0]


async def test_concurrency_cap_is_read_only():
    redis = _redis()
    pg = TablePg()
    pg.users["user-1"] = {"tier_weight": 10, "max_concurrent_jobs": 1}
    assert await check_concurrency_cap("user-1", redis, pg) is False
    await redis.hset("ratelimit:user-1", "active_count", 1)
    assert await check_concurrency_cap("user-1", redis, pg) is True
    assert await redis.hget("ratelimit:user-1", "active_count") == "1"
    assert await check_concurrency_cap("missing-user", redis, pg) is False


async def test_dequeue_lease_script_is_loaded_from_disk_and_pops_the_minimum():
    script = load_dequeue_lease_script()
    assert "ZPOPMIN" in script
    assert "scheduler/lua/dequeue_lease.lua" not in script
    redis = _redis()
    await redis.zadd("qpu:queue:ready", {"low": 10, "high": 20})
    job_id = await run_dequeue_lease(redis, "node-a", "user-1", 1_700_000_030_000)
    assert job_id == "low"
    assert await redis.get("qpu:node:node-a:inflight") == "1"
    assert await redis.hget("ratelimit:user-1", "active_count") == "1"
    assert await redis.zscore("qpu:processing", "low") == 1_700_000_030_000
    assert await redis.zscore("qpu:queue:ready", "low") is None


async def test_dequeue_lease_raises_when_the_ready_queue_is_empty():
    with pytest.raises(EmptyQueueError):
        await run_dequeue_lease(_redis(), "node-a", "user-1", 10)


async def test_dequeue_lease_rolls_back_when_processing_write_fails():
    redis = _redis()
    original = 890 * 10**13 + 1_700_000_000_000
    await redis.zadd("qpu:queue:ready", {"job-1": original})
    script = load_dequeue_lease_script().replace(
        "local leased = redis.pcall('ZADD', KEYS[4], ARGV[1], job_id)",
        "local leased = {err = 'INJECTED'}",
        1,
    )
    with pytest.raises(ResponseError, match="DEQUEUE_FAILED"):
        await redis.eval(
            script,
            4,
            "qpu:queue:ready",
            "qpu:node:node-a:inflight",
            "ratelimit:user-1",
            "qpu:processing",
            "50",
        )
    assert await redis.zscore("qpu:queue:ready", "job-1") == original
    assert int(await redis.get("qpu:node:node-a:inflight") or 0) == 0
    assert int(await redis.hget("ratelimit:user-1", "active_count") or 0) == 0
    assert await redis.zscore("qpu:processing", "job-1") is None


class _Node:
    def __init__(self, node_id):
        self.node_id = node_id

    async def select(self, job):
        return self.node_id


def _ready_pg():
    pg = TablePg()
    queued_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    pg.users["user-1"] = {"tier_weight": 100, "max_concurrent_jobs": 1}
    pg.nodes["node-a"] = {"endpoint_url": "http://qpu.test/run"}
    pg.jobs["job-1"] = {
        "id": "job-1",
        "user_id": "user-1",
        "base_priority": 10,
        "shots": 1000,
        "payload": {"type": "circuit"},
        "status": "QUEUED",
        "queued_at": queued_at,
        "retry_count": 0,
        "required_qubits": 4,
        "assigned_node_id": None,
    }
    return pg, queued_at


async def test_dispatch_once_completes_a_job_and_releases_the_lease():
    redis = _redis()
    pg, _queued_at = _ready_pg()
    await redis.zadd("qpu:queue:ready", {"job-1": _exact_score(1_700_000_000_000)})

    async def post(url, payload):
        assert url == "http://qpu.test/run"
        assert payload == {"type": "circuit"}
        return 200, {"counts": {"0": 1}}

    assert await dispatch_once(redis, pg, _Node("node-a"), _config(), post) == "job-1"
    assert pg.jobs["job-1"]["status"] == "COMPLETED"
    assert int(await redis.get("qpu:node:node-a:inflight") or 0) == 0
    assert int(await redis.hget("ratelimit:user-1", "active_count") or 0) == 0
    assert await redis.zscore("qpu:processing", "job-1") is None


async def test_dispatch_once_skips_a_user_who_is_at_the_cap_and_dispatches_the_next_job():
    redis = _redis()
    pg, _queued_at = _ready_pg()
    pg.users["user-2"] = {"tier_weight": 10, "max_concurrent_jobs": 3}
    pg.jobs["job-2"] = {
        **pg.jobs["job-1"],
        "id": "job-2",
        "user_id": "user-2",
    }
    await redis.hset("ratelimit:user-1", "active_count", 1)
    await redis.zadd(
        "qpu:queue:ready",
        {"job-1": 1, "job-2": 2},
    )
    seen = []

    async def post(url, payload):
        seen.append(payload)
        return 200, {"ok": True}

    popped = await dispatch_once(redis, pg, _Node("node-a"), _config(), post)
    assert popped == "job-2"
    assert await redis.zscore("qpu:queue:ready", "job-1") == 1
    assert pg.jobs["job-2"]["status"] == "COMPLETED"
    assert seen == [{"type": "circuit"}]


async def test_transient_failure_requeues_with_the_original_timestamp_and_keeps_inflight():
    redis = _redis()
    pg, queued_at = _ready_pg()
    pg.users["user-1"]["max_concurrent_jobs"] = 3
    await redis.zadd("qpu:queue:ready", {"job-1": _exact_score(1)})

    async def post(url, payload):
        raise TimeoutError("qpu timed out")

    await dispatch_once(redis, pg, _Node("node-a"), _config(), post)
    score = await redis.zscore("qpu:queue:ready", "job-1")
    assert int(score) % 10**13 == int(queued_at.timestamp() * 1000)
    assert pg.jobs["job-1"]["retry_count"] == 1
    assert pg.jobs["job-1"]["status"] == "QUEUED"
    assert int(await redis.get("qpu:node:node-a:inflight") or 0) == 1
    assert int(await redis.hget("ratelimit:user-1", "active_count") or 0) == 0


async def test_third_transient_failure_fails_the_job_and_pushes_the_dlq():
    redis = _redis()
    pg, _queued_at = _ready_pg()
    pg.jobs["job-1"]["retry_count"] = 2
    await redis.zadd("qpu:queue:ready", {"job-1": _exact_score(1)})

    async def post(url, payload):
        return 503, {}

    await dispatch_once(redis, pg, _Node("node-a"), _config(), post)
    assert pg.jobs["job-1"]["status"] == "FAILED"
    assert await redis.lrange(DLQ_KEY, 0, -1) == ["job-1"]
    assert await redis.zscore("qpu:queue:ready", "job-1") is None
    assert int(await redis.get("qpu:node:node-a:inflight") or 0) == 0


async def test_client_error_fails_without_retry():
    redis = _redis()
    pg, _queued_at = _ready_pg()
    await redis.zadd("qpu:queue:ready", {"job-1": _exact_score(1)})

    async def post(url, payload):
        return 400, {}

    await dispatch_once(redis, pg, _Node("node-a"), _config(), post)
    assert pg.jobs["job-1"]["status"] == "FAILED"
    assert pg.jobs["job-1"]["retry_count"] == 0
    assert "400" in pg.jobs["job-1"]["error_message"]


async def test_lease_reclaim_returns_running_jobs_and_ignores_finished_ones():
    redis = _redis()
    pg, queued_at = _ready_pg()
    pg.jobs["job-1"]["status"] = "RUNNING"
    pg.jobs["job-1"]["assigned_node_id"] = "node-a"
    pg.jobs["done"] = {**pg.jobs["job-1"], "id": "done", "status": "COMPLETED"}
    lease = 1_700_000_000_000
    await redis.zadd("qpu:processing", {"job-1": lease, "done": lease})
    await redis.set("qpu:node:node-a:inflight", 2)
    await redis.hset("ratelimit:user-1", "active_count", 2)

    reclaimed = await reclaim_expired_leases(redis, pg, _config(), now_ms=lease + 1)

    assert reclaimed == 1
    score = await redis.zscore("qpu:queue:ready", "job-1")
    assert int(score) % 10**13 == int(queued_at.timestamp() * 1000)
    assert pg.jobs["job-1"]["status"] == "QUEUED"
    assert pg.jobs["job-1"]["assigned_node_id"] is None
    assert int(await redis.get("qpu:node:node-a:inflight")) == 1
    assert int(await redis.hget("ratelimit:user-1", "active_count")) == 1
    assert await redis.zscore("qpu:processing", "done") is None
    assert await redis.zscore("qpu:processing", "job-1") is None
