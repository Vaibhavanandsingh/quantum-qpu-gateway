import uuid
from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from app.config import get_settings
from app.db.pool import _init_connection
from scheduler.config import SchedulerConfig
from scheduler.aging_sweeper import aging_sweep
from scheduler.delayed_ticker import delayed_tick
from scheduler.dispatcher import dispatch_once
from scheduler.lease_watchdog import reclaim_expired_leases
from scheduler.lua_scripts import load_dequeue_lease_script, run_dequeue_lease
from scheduler.models import Job, User
from scheduler.scorer import compute_composite_score, enqueue_job
from tests.unit.test_schema_live import _apply_migrations_if_needed

pytest.importorskip("fakeredis")
from fakeredis import FakeAsyncRedis  # noqa: E402


async def _connect():
    try:
        conn = await asyncpg.connect(get_settings().database_url, timeout=2)
    except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        pytest.skip(f"PostgreSQL is not available: {exc}")
    await _init_connection(conn)
    await _apply_migrations_if_needed(conn)
    return conn


@pytest.fixture
async def redis_client():
    return FakeAsyncRedis(decode_responses=True)


@pytest.fixture
async def pg_conn():
    conn = await _connect()
    transaction = conn.transaction()
    await transaction.start()
    try:
        yield conn
    finally:
        await transaction.rollback()
        await conn.close()


async def seed_user(conn, *, role="STANDARD", max_concurrent_jobs=3, tier_weight=None) -> str:
    weights = {"ADMIN": 100, "RESEARCHER": 50, "STANDARD": 10}
    user_id = str(uuid.uuid4())
    await conn.execute(
        """
        INSERT INTO users (id, email, password_hash, role, tier_weight, max_concurrent_jobs)
        VALUES ($1, $2, 'x', $3, $4, $5)
        """,
        user_id,
        f"{user_id}@example.com",
        role,
        weights[role] if tier_weight is None else tier_weight,
        max_concurrent_jobs,
    )
    return user_id


async def seed_job(
    conn,
    user_id,
    *,
    base_priority=10,
    shots=1000,
    scheduled_for=None,
    status="QUEUED",
    queued_at=None,
    payload=None,
    retry_count=0,
) -> str:
    job_id = str(uuid.uuid4())
    await conn.execute(
        """
        INSERT INTO jobs (
            id, user_id, status, base_priority, shots, payload, scheduled_for, queued_at, retry_count
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        """,
        job_id,
        user_id,
        status,
        base_priority,
        shots,
        payload or {"type": "circuit"},
        scheduled_for,
        queued_at or datetime.now(timezone.utc),
        retry_count,
    )
    return job_id


async def seed_node(conn, node_id="qpu-alpha") -> str:
    await conn.execute(
        """
        INSERT INTO qpu_nodes (id, endpoint_url, max_qubits, max_concurrency, weight, status)
        VALUES ($1, $2, 20, 1, 1, 'HEALTHY')
        ON CONFLICT (id) DO NOTHING
        """,
        node_id,
        "http://qpu.test/run",
    )
    return node_id


class _Node:
    def __init__(self, node_id):
        self.node_id = node_id

    async def select(self, job):
        return self.node_id


async def test_priority_ordering_and_fifo(redis_client):
    config = SchedulerConfig()
    admin = User(id="admin", tier_weight=100)
    standard = User(id="standard", tier_weight=10)
    admin_job = Job(id="admin-job", shots=1000, base_priority=10)
    sjf_job = Job(id="sjf-job", shots=config.sjf_shot_threshold, base_priority=10)
    plain_job = Job(id="plain-job", shots=1000, base_priority=10)
    start = 1_700_000_000_000
    await enqueue_job(admin_job, admin, redis_client, config, enqueue_ts_ms=start)
    await enqueue_job(sjf_job, standard, redis_client, config, enqueue_ts_ms=start)
    await enqueue_job(plain_job, standard, redis_client, config, enqueue_ts_ms=start)

    assert await redis_client.zpopmin("qpu:queue:ready") == [("admin-job", compute_composite_score(admin, admin_job, start, config))]
    assert (await redis_client.zpopmin("qpu:queue:ready"))[0][0] == "sjf-job"
    assert (await redis_client.zpopmin("qpu:queue:ready"))[0][0] == "plain-job"

    earlier = Job(id="earlier", shots=1000, base_priority=10)
    later = Job(id="later", shots=1000, base_priority=10)
    await enqueue_job(earlier, standard, redis_client, config, enqueue_ts_ms=start)
    await enqueue_job(later, standard, redis_client, config, enqueue_ts_ms=start + 100)
    assert (await redis_client.zpopmin("qpu:queue:ready"))[0][0] == "earlier"
    assert (await redis_client.zpopmin("qpu:queue:ready"))[0][0] == "later"


async def test_aging_reduces_stale_scores_and_leaves_fresh_scores(redis_client):
    config = SchedulerConfig()
    user = User(id="standard", tier_weight=10)
    stale = Job(id="stale", shots=1000, base_priority=10)
    fresh = Job(id="fresh", shots=1000, base_priority=10)
    enqueue_ts = 1_700_000_000_000
    await enqueue_job(stale, user, redis_client, config, enqueue_ts_ms=enqueue_ts)
    await enqueue_job(fresh, user, redis_client, config, enqueue_ts_ms=enqueue_ts + 120_000)
    original = await redis_client.zscore("qpu:queue:ready", "stale")
    fresh_score = await redis_client.zscore("qpu:queue:ready", "fresh")
    now_ms = enqueue_ts + int((config.aging_threshold_seconds + 10) * 1000)
    assert await aging_sweep(redis_client, config, now_ms=now_ms) == 1
    assert await redis_client.zscore("qpu:queue:ready", "stale") < original
    assert await redis_client.zscore("qpu:queue:ready", "fresh") == fresh_score


async def test_delayed_promotion_end_to_end(redis_client, pg_conn):
    config = SchedulerConfig()
    user_id = await seed_user(pg_conn, role="ADMIN")
    scheduled_for = datetime.now(timezone.utc) + timedelta(milliseconds=200)
    job_id = await seed_job(pg_conn, user_id, status="DELAYED", scheduled_for=scheduled_for, shots=1000)
    user = User(id=user_id, tier_weight=100)
    job = Job(id=job_id, shots=1000, base_priority=10, scheduled_for=scheduled_for, user_id=user_id)
    await enqueue_job(job, user, redis_client, config)
    assert await redis_client.zscore("qpu:queue:ready", job_id) is None

    promotion_ts = int(scheduled_for.timestamp() * 1000) + 1
    promoted = await delayed_tick(redis_client, pg_conn, config, clock=lambda: promotion_ts)
    assert promoted == 1
    score = await redis_client.zscore("qpu:queue:ready", job_id)
    assert int(score) % 10**13 == promotion_ts
    status = await pg_conn.fetchval("SELECT status FROM jobs WHERE id = $1", job_id)
    assert status == "QUEUED"


async def test_concurrency_cap_skips_the_second_job_until_the_first_completes(redis_client, pg_conn):
    config = SchedulerConfig()
    user_id = await seed_user(pg_conn, role="STANDARD", max_concurrent_jobs=1)
    queued_at = datetime(2026, 6, 1, tzinfo=timezone.utc)
    first = await seed_job(pg_conn, user_id, status="QUEUED", queued_at=queued_at)
    second = await seed_job(pg_conn, user_id, status="QUEUED", queued_at=queued_at)
    node_id = await seed_node(pg_conn)
    user = User(id=user_id, tier_weight=10)
    await enqueue_job(
        Job(id=first, shots=1000, base_priority=20, user_id=user_id),
        user,
        redis_client,
        config,
        enqueue_ts_ms=1_700_000_000_000,
    )
    await enqueue_job(
        Job(id=second, shots=1000, base_priority=10, user_id=user_id),
        user,
        redis_client,
        config,
        enqueue_ts_ms=1_700_000_000_100,
    )

    popped = await run_dequeue_lease(redis_client, node_id, user_id, 1_700_000_030_000)
    assert popped == first
    await pg_conn.execute(
        "UPDATE jobs SET status = 'RUNNING', assigned_node_id = $2 WHERE id = $1",
        first,
        node_id,
    )
    assert int(await redis_client.hget(f"ratelimit:{user_id}", "active_count")) == 1

    async def post(url, payload):
        return 200, {"ok": True}

    assert await dispatch_once(redis_client, pg_conn, _Node(node_id), config, post) is None
    assert await redis_client.zscore("qpu:queue:ready", second) is not None

    await pg_conn.execute("UPDATE jobs SET status = 'COMPLETED' WHERE id = $1", first)
    await redis_client.decr(f"qpu:node:{node_id}:inflight")
    await redis_client.hincrby(f"ratelimit:{user_id}", "active_count", -1)
    await redis_client.zrem("qpu:processing", first)
    assert int(await redis_client.hget(f"ratelimit:{user_id}", "active_count")) == 0

    assert await dispatch_once(redis_client, pg_conn, _Node(node_id), config, post) == second


async def test_lua_rollback_restores_the_queue_inflight_and_active_count(redis_client):
    original = compute_composite_score(
        User(id="user-1", tier_weight=100),
        Job(id="job-1", shots=1000, base_priority=10),
        1_700_000_000_000,
        SchedulerConfig(),
    )
    await redis_client.zadd("qpu:queue:ready", {"job-1": original})
    script = load_dequeue_lease_script().replace(
        "local leased = redis.pcall('ZADD', KEYS[4], ARGV[1], job_id)",
        "local leased = {err = 'INJECTED'}",
        1,
    )
    with pytest.raises(Exception, match="DEQUEUE_FAILED"):
        await redis_client.eval(
            script,
            4,
            "qpu:queue:ready",
            "qpu:node:node-a:inflight",
            "ratelimit:user-1",
            "qpu:processing",
            "50",
        )
    assert await redis_client.zscore("qpu:queue:ready", "job-1") == original
    assert int(await redis_client.get("qpu:node:node-a:inflight") or 0) == 0
    assert int(await redis_client.hget("ratelimit:user-1", "active_count") or 0) == 0


async def test_lease_expiry_reclaims_a_running_job(redis_client, pg_conn):
    config = SchedulerConfig()
    user_id = await seed_user(pg_conn, role="ADMIN", max_concurrent_jobs=3)
    queued_at = datetime(2026, 6, 1, tzinfo=timezone.utc)
    job_id = await seed_job(pg_conn, user_id, status="QUEUED", queued_at=queued_at)
    node_id = await seed_node(pg_conn, "qpu-reclaim")
    user = User(id=user_id, tier_weight=100)
    job = Job(id=job_id, shots=1000, base_priority=10, user_id=user_id, queued_at=queued_at)
    await enqueue_job(job, user, redis_client, config, enqueue_ts_ms=int(queued_at.timestamp() * 1000))
    lease = 1_700_000_030_000
    popped = await run_dequeue_lease(redis_client, node_id, user_id, lease)
    assert popped == job_id
    await pg_conn.execute(
        "UPDATE jobs SET status = 'RUNNING', assigned_node_id = $2, started_at = NOW() WHERE id = $1",
        job_id,
        node_id,
    )

    reclaimed = await reclaim_expired_leases(redis_client, pg_conn, config, now_ms=lease + 1)
    assert reclaimed == 1
    score = await redis_client.zscore("qpu:queue:ready", job_id)
    assert int(score) % 10**13 == int(queued_at.timestamp() * 1000)
    assert int(await redis_client.get(f"qpu:node:{node_id}:inflight") or 0) == 0
    assert int(await redis_client.hget(f"ratelimit:{user_id}", "active_count") or 0) == 0
    status = await pg_conn.fetchval("SELECT status FROM jobs WHERE id = $1", job_id)
    assigned = await pg_conn.fetchval("SELECT assigned_node_id FROM jobs WHERE id = $1", job_id)
    assert status == "QUEUED"
    assert assigned is None
