import asyncio
import time

from scheduler.config import SchedulerConfig
from scheduler.models import Job, User
from scheduler.scorer import enqueue_job

PROCESSING = "qpu:processing"

_LOAD = """
SELECT j.user_id, j.assigned_node_id, j.queued_at, j.status,
       j.base_priority, j.shots, j.payload, u.tier_weight
FROM jobs j
JOIN users u ON u.id = j.user_id
WHERE j.id = $1
"""

_REQUEUE = """
UPDATE jobs
SET status = 'QUEUED', assigned_node_id = NULL
WHERE id = $1 AND status = 'RUNNING'
"""


async def reclaim_expired_leases(redis, pg, config: SchedulerConfig, now_ms: int | None = None) -> int:
    current = int(time.time() * 1000) if now_ms is None else now_ms
    expired = await redis.zrangebyscore(PROCESSING, "-inf", current - 1)
    reclaimed = 0
    for raw_id in expired:
        job_id = str(raw_id)
        row = await pg.fetchrow(_LOAD, job_id)
        if row is None or row["status"] != "RUNNING":
            await redis.zrem(PROCESSING, job_id)
            continue
        user = User(id=str(row["user_id"]), tier_weight=row["tier_weight"])
        payload = row["payload"] if isinstance(row["payload"], dict) else {}
        job = Job(
            id=job_id,
            shots=row["shots"],
            base_priority=row["base_priority"],
            payload=payload,
            scheduled_for=None,
            queued_at=row["queued_at"],
            user_id=str(row["user_id"]),
        )
        enqueue_ts = int(row["queued_at"].timestamp() * 1000)
        await enqueue_job(job, user, redis, config, enqueue_ts_ms=enqueue_ts)
        node_id = row["assigned_node_id"]
        if node_id:
            await redis.decr(f"qpu:node:{node_id}:inflight")
        await redis.hincrby(f"ratelimit:{user.id}", "active_count", -1)
        await redis.zrem(PROCESSING, job_id)
        await pg.execute(_REQUEUE, job_id)
        reclaimed += 1
    return reclaimed


async def run_lease_reclaim_watchdog(redis, pg, config: SchedulerConfig) -> None:
    while True:
        await reclaim_expired_leases(redis, pg, config)
        await asyncio.sleep(config.dispatch_lease_ms / 1000 / 2)
