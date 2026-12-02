"""Dispatcher process: route ready jobs and reclaim expired leases."""

import asyncio

from app.db.pool import close_pool, get_pool, init_pool
from app.redis_client.client import close_redis, get_redis, init_redis
from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.dispatcher import dispatch_loop
from src.dispatcher.watchdog import lease_reclaim_watchdog


async def main() -> None:
    await init_pool()
    await init_redis()
    config = LoadBalancerConfig.from_env()
    pool = get_pool()
    redis = get_redis()
    try:
        await asyncio.gather(
            dispatch_loop(redis, pool, config),
            lease_reclaim_watchdog(redis, pool, config),
        )
    finally:
        await close_redis()
        await close_pool()


if __name__ == "__main__":
    asyncio.run(main())
