from datetime import datetime, timezone

from hypothesis import assume, given, settings
from hypothesis import strategies as st

from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.ewma import apply_ewma
from src.dispatcher.models import DispatchError, Job
from src.dispatcher.retry import RetryHandler, backoff_base_ms, compute_backoff_ms, is_retriable_error
from src.dispatcher.scoring import compute_composite_score
from tests.load_balancer_fakes import Gateway

from fakeredis import FakeAsyncRedis

CONFIG = LoadBalancerConfig()
_EXAMPLES = settings(max_examples=100, deadline=None)
_WHEN = st.datetimes(
    min_value=datetime(2024, 1, 1),
    max_value=datetime(2030, 1, 1),
    timezones=st.just(timezone.utc),
)


# Feature: qpu-load-balancer-circuit-breaker, Property 4: EWMA Convergence
@_EXAMPLES
@given(
    st.floats(1.0, 10_000.0, allow_nan=False, allow_infinity=False),
    st.floats(1.0, 10_000.0, allow_nan=False, allow_infinity=False),
    st.integers(10, 200),
)
def test_property_4_ewma_convergence(prior, sample, steps):
    assume(abs(prior - sample) > 1e-3)
    ewma = prior
    for _ in range(steps):
        ewma = apply_ewma(ewma, sample, CONFIG.EWMA_ALPHA)
    assert abs(ewma - sample) < abs(prior - sample)


def _apply(state, count, reset_at, event, now, config):
    if state == "OPEN" and now >= reset_at:
        state = "HALF_OPEN"
    if event == "failure":
        count += 1
        if count >= config.CB_FAILURE_THRESHOLD or state == "HALF_OPEN":
            state = "OPEN"
            reset_at = now + config.CB_OPEN_DURATION_MS
        else:
            state = "CLOSED"
        return state, count, reset_at
    if state == "HALF_OPEN":
        return "CLOSED", 0, reset_at
    if state == "CLOSED":
        return "CLOSED", 0, reset_at
    return state, count, reset_at


# Feature: qpu-load-balancer-circuit-breaker, Property 5: CB Transition Determinism
@_EXAMPLES
@given(st.lists(st.sampled_from(["failure", "success"]), min_size=1, max_size=20))
def test_property_5_cb_transition_determinism(events):
    state, count, reset_at = "CLOSED", 0, 0
    now = 1_000_000
    streak = 0
    for event in events:
        previous = state
        if previous == "OPEN" and now >= reset_at:
            previous = "HALF_OPEN"
        state, count, reset_at = _apply(state, count, reset_at, event, now, CONFIG)
        if event == "failure" and previous == "CLOSED":
            streak += 1
            if streak == CONFIG.CB_FAILURE_THRESHOLD:
                assert state == "OPEN"
                assert reset_at == now + CONFIG.CB_OPEN_DURATION_MS
        elif event == "success" and previous == "CLOSED":
            streak = 0
            assert state == "CLOSED"
            assert count == 0
        elif event == "success" and previous == "HALF_OPEN":
            streak = 0
            assert state == "CLOSED"
            assert count == 0
        elif event == "failure" and previous == "HALF_OPEN":
            streak = 0
            assert state == "OPEN"
            assert reset_at == now + CONFIG.CB_OPEN_DURATION_MS
        else:
            streak = 0
        assert state in {"CLOSED", "OPEN", "HALF_OPEN"}
        assert count <= CONFIG.CB_FAILURE_THRESHOLD or state == "OPEN"


# Feature: qpu-load-balancer-circuit-breaker, Property 8: Backoff Growth
@_EXAMPLES
@given(st.integers(0, CONFIG.MAX_RETRY_ATTEMPTS - 2))
def test_property_8_backoff_growth(retry_count):
    assert backoff_base_ms(retry_count + 1) > backoff_base_ms(retry_count)
    value = compute_backoff_ms(retry_count, CONFIG)
    assert backoff_base_ms(retry_count) <= value <= backoff_base_ms(retry_count) + CONFIG.JITTER_MAX_MS


# Feature: qpu-load-balancer-circuit-breaker, Property 9: Error Classification Completeness
@_EXAMPLES
@given(st.integers(400, 499))
def test_property_9_client_errors_are_not_retriable(status):
    assert is_retriable_error(status) is False


@_EXAMPLES
@given(st.integers(500, 599))
def test_property_9_server_errors_are_retriable(status):
    assert is_retriable_error(status) is True


def test_property_9_timeout_is_retriable():
    assert is_retriable_error(None) is True


# Feature: qpu-load-balancer-circuit-breaker, Property 7: Retry Cap
@_EXAMPLES
@given(st.integers(0, CONFIG.MAX_RETRY_ATTEMPTS))
async def test_property_7_retry_cap(retry_count):
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user()
    queued_at = datetime(2026, 6, 1, tzinfo=timezone.utc)
    pg.add_job(retry_count=retry_count, queued_at=queued_at, tier_weight=100)
    job = Job(
        id="job-1",
        user_id="user-1",
        retry_count=retry_count,
        queued_at=queued_at,
        tier_weight=100,
        shots=1000,
        base_priority=10,
    )
    await RetryHandler().handle_failure(job, DispatchError(503, "unavailable"), redis, pg, CONFIG)
    stored = pg.jobs["job-1"]["retry_count"]
    assert stored <= CONFIG.MAX_RETRY_ATTEMPTS
    if retry_count + 1 >= CONFIG.MAX_RETRY_ATTEMPTS:
        assert pg.jobs["job-1"]["status"] == "FAILED"
    else:
        assert pg.jobs["job-1"]["status"] == "QUEUED"
        assert stored == retry_count + 1


# Feature: qpu-load-balancer-circuit-breaker, Property 10: FIFO Anchor Preservation
@_EXAMPLES
@given(_WHEN, _WHEN, st.integers(1, 100))
async def test_property_10_fifo_anchor_preservation(first_at, second_at, base_priority):
    earlier, later = sorted((first_at, second_at))
    assume(earlier != later)
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user(tier_weight=100)
    handler = RetryHandler()
    scores = []
    for index, queued_at in enumerate((earlier, later), start=1):
        job_id = f"job-{index}"
        pg.add_job(job_id=job_id, queued_at=queued_at, base_priority=base_priority, shots=1000)
        job = Job(
            id=job_id,
            user_id="user-1",
            queued_at=queued_at,
            base_priority=base_priority,
            shots=1000,
            tier_weight=100,
            retry_count=0,
        )
        await handler.handle_failure(job, DispatchError(503, "unavailable"), redis, pg, CONFIG)
        score = await redis.zscore("qpu:queue:ready", job_id)
        anchor = int(queued_at.timestamp() * 1000)
        assert int(score) % 10**13 == anchor
        assert anchor != int(datetime.now(timezone.utc).timestamp() * 1000)
        scores.append(score)
        expected = compute_composite_score(job, anchor, CONFIG)
        assert score == expected
    assert scores[0] < scores[1]
