from hypothesis import given, settings
from hypothesis import strategies as st

from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.dispatcher import dispatch_once
from tests.load_balancer_fakes import Gateway

from fakeredis import FakeAsyncRedis

# Feature: qpu-load-balancer-circuit-breaker, Property 6: Inflight Invariant
@settings(max_examples=100, deadline=None)
@given(st.lists(st.sampled_from(["ok", "client", "server", "timeout"]), min_size=1, max_size=4))
async def test_property_6_inflight_returns_to_zero(outcomes):
    redis = FakeAsyncRedis(decode_responses=True)
    pg = Gateway()
    pg.add_user(max_concurrent_jobs=5)
    pg.add_node()
    pg.add_job()
    await redis.zadd("qpu:queue:ready", {"job-1": 1})
    cursor = {"index": 0}

    async def post(_url, _payload):
        outcome = outcomes[min(cursor["index"], len(outcomes) - 1)]
        cursor["index"] += 1
        if outcome == "ok":
            return 200, {"ok": True}
        if outcome == "client":
            return 400, {"detail": "bad"}
        if outcome == "timeout":
            raise TimeoutError("timed out")
        return 503, {"detail": "QPU unavailable"}

    async def sleep(_seconds):
        return None

    from src.dispatcher import dispatcher as dispatcher_module

    original = dispatcher_module.asyncio.sleep
    dispatcher_module.asyncio.sleep = sleep
    try:
        for _ in range(6):
            if pg.jobs["job-1"]["status"] in {"COMPLETED", "FAILED"}:
                break
            await dispatch_once(redis, pg, LoadBalancerConfig(), post)
    finally:
        dispatcher_module.asyncio.sleep = original
    assert pg.jobs["job-1"]["status"] in {"COMPLETED", "FAILED"}
    assert int(await redis.get("qpu:node:qpu-fast:inflight") or 0) == 0
    assert int(await redis.get("ratelimit:user-1") or 0) == 0
