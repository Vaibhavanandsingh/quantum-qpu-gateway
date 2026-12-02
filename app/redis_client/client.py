from redis.asyncio import Redis

from app.config import get_settings

_client: Redis | None = None


async def init_redis() -> None:
    global _client
    _client = Redis.from_url(get_settings().redis_url, decode_responses=True)


async def close_redis() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


def get_redis() -> Redis:
    if _client is None:
        raise RuntimeError("Redis client is not initialised")
    return _client
