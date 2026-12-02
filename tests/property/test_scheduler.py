from datetime import datetime, timedelta, timezone

from hypothesis import given, settings
from hypothesis import strategies as st

from scheduler.aging_sweeper import adjusted_score, aging_sweep
from scheduler.concurrency_guard import check_concurrency_cap
from scheduler.config import SchedulerConfig
from scheduler.delayed_ticker import delayed_tick
from scheduler.models import Job, User
from scheduler.scorer import compute_composite_score, compute_effective_priority, compute_sjf_bonus, enqueue_job
from tests.scheduler_fakes import TablePg

from fakeredis import FakeAsyncRedis

CONFIG = SchedulerConfig()
_EXAMPLES = settings(max_examples=100, deadline=None)
_TS = st.integers(min_value=1_000_000_000_000, max_value=2_000_000_000_000)


def _job(base_priority=10, shots=1000, payload=None, scheduled_for=None, job_id="job") -> Job:
    return Job(
        id=job_id,
        shots=shots,
        base_priority=base_priority,
        payload={"type": "circuit"} if payload is None else payload,
        scheduled_for=scheduled_for,
    )


def _user(tier_weight: int, user_id="user") -> User:
    return User(id=user_id, tier_weight=tier_weight)


@_EXAMPLES
@given(
    tier_a=st.integers(1, 200),
    tier_b=st.integers(1, 200),
    base_a=st.integers(1, 100),
    base_b=st.integers(1, 100),
    ts_a=_TS,
    ts_b=_TS,
)
async def test_property_1_score_encodes_priority_order(tier_a, tier_b, base_a, base_b, ts_a, ts_b):
    job_a = _job(base_priority=base_a, shots=1000)
    job_b = _job(base_priority=base_b, shots=1000)
    user_a = _user(tier_a, "a")
    user_b = _user(tier_b, "b")
    priority_a = compute_effective_priority(user_a, job_a, CONFIG)
    priority_b = compute_effective_priority(user_b, job_b, CONFIG)
    if priority_a == priority_b:
        return
    if priority_a > priority_b and (ts_a - ts_b) >= (priority_a - priority_b) * 10**13:
        return
    if priority_b > priority_a and (ts_b - ts_a) >= (priority_b - priority_a) * 10**13:
        return
    score_a = compute_composite_score(user_a, job_a, ts_a, CONFIG)
    score_b = compute_composite_score(user_b, job_b, ts_b, CONFIG)
    if priority_a > priority_b:
        assert score_a < score_b
    else:
        assert score_b < score_a


@_EXAMPLES
@given(
    tier=st.integers(100, 200),
    base=st.integers(1, 100),
    earlier=_TS,
    later=_TS,
)
async def test_property_2_fifo_within_equal_priority(tier, base, earlier, later):
    if earlier == later:
        return
    first, second = sorted((earlier, later))
    user = _user(tier)
    job = _job(base_priority=base, shots=1000)
    early = compute_composite_score(user, job, first, CONFIG)
    late = compute_composite_score(user, job, second, CONFIG)
    assert early < late


@_EXAMPLES
@given(base=st.integers(1, 100), bonus=st.sampled_from([0, CONFIG.sjf_bonus_value]), ts=_TS)
async def test_property_3_admin_scores_lower_than_standard(base, bonus, ts):
    payload = {"type": "calibration"} if bonus else {"type": "circuit"}
    shots = 10 if bonus else 1000
    job = _job(base_priority=base, shots=shots, payload=payload)
    admin = compute_composite_score(_user(100, "admin"), job, ts, CONFIG)
    standard = compute_composite_score(_user(10, "standard"), job, ts, CONFIG)
    assert admin < standard


@_EXAMPLES
@given(shots=st.integers(1, CONFIG.sjf_shot_threshold), base=st.integers(1, 100))
async def test_property_4_sjf_bonus_applied_at_most_once(shots, base):
    job = _job(base_priority=base, shots=shots, payload={"type": "calibration", "calibration": True})
    assert compute_sjf_bonus(job, CONFIG) == CONFIG.sjf_bonus_value


@_EXAMPLES
@given(
    shots=st.integers(CONFIG.sjf_shot_threshold + 1, 1_000_000),
    base=st.integers(1, 100),
    kind=st.sampled_from(["circuit", "ising", "qubo"]),
)
async def test_property_5_ineligible_jobs_receive_zero_bonus(shots, base, kind):
    job = _job(base_priority=base, shots=shots, payload={"type": kind, "calibration": False})
    assert compute_sjf_bonus(job, CONFIG) == 0


@_EXAMPLES
@given(
    enqueue=_TS,
    extra_ms=st.integers(1000, 86_400_000),
)
async def test_property_6_aging_strictly_decrements_scores(enqueue, extra_ms):
    score = (1000 - 110) * 10**13 + enqueue
    now_ms = enqueue + int(CONFIG.aging_threshold_seconds * 1000) + extra_ms
    updated = adjusted_score(float(score), now_ms, CONFIG)
    assert updated is not None
    assert updated <= score
    assert updated < score


@_EXAMPLES
@given(count=st.integers(1, 12), now_offset=st.integers(0, 120_000))
async def test_property_7_aging_sweep_preserves_membership(count, now_offset):
    redis = FakeAsyncRedis(decode_responses=True)
    base = 1_700_000_000_000
    mapping = {f"job-{index}": (1000 - 110) * 10**13 + base + index for index in range(count)}
    await redis.zadd("qpu:queue:ready", mapping)
    await aging_sweep(redis, CONFIG, now_ms=base + now_offset)
    assert await redis.zcard("qpu:queue:ready") == count


@_EXAMPLES
@given(
    offset_s=st.integers(-86_400, 86_400),
    base=st.integers(1, 100),
    tier=st.integers(1, 200),
)
async def test_property_8_delayed_jobs_are_absent_from_the_ready_queue(offset_s, base, tier):
    redis = FakeAsyncRedis(decode_responses=True)
    when = datetime(2026, 6, 1, tzinfo=timezone.utc) + timedelta(seconds=offset_s)
    job = _job(base_priority=base, scheduled_for=when, job_id="delayed-job")
    await enqueue_job(job, _user(tier), redis, CONFIG)
    assert await redis.zscore("qpu:queue:ready", job.id) is None
    assert await redis.zscore("qpu:queue:delayed", job.id) == int(when.timestamp() * 1000)


@_EXAMPLES
@given(
    base=st.integers(1, 100),
    promotion=_TS,
    scheduled_offset=st.integers(1, 10_000_000),
)
async def test_property_9_promoted_score_uses_promotion_time(base, promotion, scheduled_offset):
    redis = FakeAsyncRedis(decode_responses=True)
    pg = TablePg()
    pg.users["user-1"] = {"tier_weight": 100, "max_concurrent_jobs": 3}
    pg.jobs["job-1"] = {
        "id": "job-1",
        "user_id": "user-1",
        "base_priority": base,
        "shots": 1000,
        "payload": {"type": "circuit"},
        "status": "DELAYED",
        "queued_at": datetime(2026, 6, 1, tzinfo=timezone.utc),
        "retry_count": 0,
        "required_qubits": 4,
        "assigned_node_id": None,
    }
    await redis.zadd("qpu:queue:delayed", {"job-1": promotion - scheduled_offset})
    await delayed_tick(redis, pg, CONFIG, clock=lambda: promotion)
    score = await redis.zscore("qpu:queue:ready", "job-1")
    assert int(score) % 10**13 == promotion


@_EXAMPLES
@given(
    limit=st.integers(1, 5),
    events=st.lists(st.sampled_from(["dispatch", "complete"]), min_size=1, max_size=30),
)
async def test_property_10_active_count_never_exceeds_the_cap(limit, events):
    redis = FakeAsyncRedis(decode_responses=True)
    pg = TablePg()
    pg.users["user-1"] = {"tier_weight": 10, "max_concurrent_jobs": limit}
    active = 0
    for event in events:
        if event == "dispatch":
            if not await check_concurrency_cap("user-1", redis, pg):
                active += 1
                await redis.hset("ratelimit:user-1", "active_count", active)
        elif active:
            active -= 1
            await redis.hset("ratelimit:user-1", "active_count", active)
        assert active <= limit


@_EXAMPLES
@given(base=st.integers(1, 100), age_ms=st.integers(1, 3_600_000))
async def test_property_11_retried_jobs_keep_their_original_fifo_timestamp(base, age_ms):
    redis = FakeAsyncRedis(decode_responses=True)
    queued_at = datetime(2026, 1, 1, tzinfo=timezone.utc) - timedelta(milliseconds=age_ms)
    enqueue_ts_ms = int(queued_at.timestamp() * 1000)
    job = _job(base_priority=base, shots=1000, job_id="retry-job")
    job.retry_count = 1
    await enqueue_job(job, _user(100), redis, CONFIG, enqueue_ts_ms=enqueue_ts_ms)
    score = await redis.zscore("qpu:queue:ready", job.id)
    assert int(score) % 10**13 == enqueue_ts_ms
    assert int(score) % 10**13 != int(datetime.now(timezone.utc).timestamp() * 1000)
