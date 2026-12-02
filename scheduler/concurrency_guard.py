_MAX_CONCURRENT = """
SELECT max_concurrent_jobs FROM users WHERE id = $1
"""


async def check_concurrency_cap(user_id: str, redis, pg) -> bool:
    """Return True when the user is at the cap and the dispatcher should skip the job.

    Read-only: does not change the job or any Redis key.
    """
    limit = await pg.fetchval(_MAX_CONCURRENT, user_id)
    if limit is None:
        return False
    raw = await redis.hget(f"ratelimit:{user_id}", "active_count")
    active = int(raw or 0)
    return active >= int(limit)
