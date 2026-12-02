import asyncio
import time

from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.models import Job
from src.dispatcher.scoring import compute_composite_score, queued_at_ms

PROCESSING = "qpu:processing"
READY_QUEUE = "qpu:queue:ready"

_LOAD = """
SELECT j.id, j.assigned_node_id, j.user_id, u.tier_weight, j.base_priority, j.shots,
       j.queued_at, j.payload, j.required_qubits, j.retry_count, j.status
FROM jobs j
JOIN users u ON u.id = j.user_id
WHERE j.id = $1
"""

_REQUEUE = """
UPDATE jobs
SET status = 'QUEUED', assigned_node_id = NULL
WHERE id = $1
"""


async def reclaim_expired_leases(redis_client, pg_pool, config: LoadBalancerConfig, now_ms: int | None = None) -> int:
    current = int(time.time() * 1000) if now_ms is None else now_ms
    expired = await redis_client.zrangebyscore(PROCESSING, "-inf", current)
    reclaimed = 0
    for raw_id in expired:
        job_id = str(raw_id)
        row = await pg_pool.fetchrow(_LOAD, job_id)
        node_id = None if row is None else row["assigned_node_id"]
        user_id = None if row is None else str(row["user_id"])
        if node_id:
            await redis_client.decr(f"qpu:node:{node_id}:inflight")
        if user_id:
            await redis_client.decr(f"ratelimit:{user_id}")
        await redis_client.zrem(PROCESSING, job_id)
        if row is None:
            continue
        payload = row["payload"] if isinstance(row["payload"], dict) else {}
        job = Job(
            id=job_id,
            user_id=user_id,
            base_priority=row["base_priority"],
            shots=row["shots"],
            queued_at=row["queued_at"],
            payload=payload,
            required_qubits=row["required_qubits"],
            retry_count=row["retry_count"],
            tier_weight=row["tier_weight"],
            status=row["status"],
        )
        anchor = queued_at_ms(job.queued_at) if job.queued_at is not None else current
        score = compute_composite_score(job, anchor, config)
        await redis_client.zadd(READY_QUEUE, {job_id: score})
        await pg_pool.execute(_REQUEUE, job_id)
        reclaimed += 1
    return reclaimed


async def lease_reclaim_watchdog(redis_client, pg_pool, config: LoadBalancerConfig) -> None:
    while True:
        await reclaim_expired_leases(redis_client, pg_pool, config)
        await asyncio.sleep(config.LEASE_DURATION_MS / 1000)
