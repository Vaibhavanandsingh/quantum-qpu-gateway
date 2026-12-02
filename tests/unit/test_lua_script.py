import pytest
from redis.exceptions import ResponseError

from src.dispatcher.lua_scripts import run_dequeue_lease

pytest.importorskip("fakeredis")
from fakeredis import FakeAsyncRedis  # noqa: E402


def _keys():
    return [
        "qpu:queue:ready",
        "qpu:processing",
        "qpu:node:node-a:inflight",
        "ratelimit:user-1",
    ]


async def test_lua_script_atomicity():
    redis = FakeAsyncRedis(decode_responses=True)
    await redis.zadd("qpu:queue:ready", {"job-1": 1, "job-2": 5})
    job_id = await run_dequeue_lease(redis, _keys(), ["1700000030000"])
    assert job_id == "job-1"
    assert await redis.zcard("qpu:queue:ready") == 1
    assert await redis.zscore("qpu:queue:ready", "job-1") is None
    assert await redis.zscore("qpu:processing", "job-1") == 1_700_000_030_000
    assert await redis.get("qpu:node:node-a:inflight") == "1"
    assert await redis.get("ratelimit:user-1") == "1"


async def test_lua_script_rollback_on_bad_key_type():
    redis = FakeAsyncRedis(decode_responses=True)
    await redis.set("qpu:queue:ready", "not-a-zset")
    with pytest.raises(ResponseError):
        await run_dequeue_lease(redis, _keys(), ["50"])
    assert int(await redis.get("qpu:node:node-a:inflight") or 0) == 0
    assert int(await redis.get("ratelimit:user-1") or 0) == 0


async def test_lua_script_empty_queue():
    redis = FakeAsyncRedis(decode_responses=True)
    with pytest.raises(ResponseError, match="ERR_QUEUE_EMPTY"):
        await run_dequeue_lease(redis, _keys(), ["50"])
    assert await redis.get("qpu:node:node-a:inflight") is None
