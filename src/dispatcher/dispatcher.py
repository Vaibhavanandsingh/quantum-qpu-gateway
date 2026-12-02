import asyncio
import time

import httpx

from src.dispatcher.circuit_breaker import CircuitBreakerManager
from src.dispatcher.config import LoadBalancerConfig
from src.dispatcher.lua_scripts import run_dequeue_lease
from src.dispatcher.models import DispatchError, Job, NodeSnapshot
from src.dispatcher.retry import RetryHandler
from src.dispatcher.routing import filter_eligible_nodes, select_best_node
from src.dispatcher.ewma import update_ewma
from redis.exceptions import ResponseError

READY_QUEUE = "qpu:queue:ready"
PROCESSING = "qpu:processing"

_LOAD_NODES = """
SELECT id, endpoint_url, max_qubits, max_concurrency, weight, status
FROM qpu_nodes
WHERE status = 'HEALTHY'
"""

_LOAD_JOB = """
SELECT j.id, j.user_id, j.assigned_node_id, j.status, j.base_priority, j.required_qubits,
       j.shots, j.estimated_duration_ms, j.retry_count, j.queued_at, j.scheduled_for, j.payload,
       u.tier_weight, u.max_concurrent_jobs
FROM jobs j
JOIN users u ON u.id = j.user_id
WHERE j.id = $1
"""

_MARK_RUNNING = """
UPDATE jobs
SET status = 'RUNNING', assigned_node_id = $2, started_at = NOW()
WHERE id = $1
"""

_MARK_COMPLETED = """
UPDATE jobs
SET status = 'COMPLETED', result = $2, completed_at = NOW()
WHERE id = $1
"""


def _as_job(row) -> Job:
    payload = row["payload"] if isinstance(row["payload"], dict) else {}
    return Job(
        id=str(row["id"]),
        user_id=str(row["user_id"]),
        assigned_node_id=None if row["assigned_node_id"] is None else str(row["assigned_node_id"]),
        status=row["status"],
        base_priority=row["base_priority"],
        required_qubits=row["required_qubits"],
        shots=row["shots"],
        estimated_duration_ms=row["estimated_duration_ms"],
        retry_count=row["retry_count"],
        queued_at=row["queued_at"],
        scheduled_for=row["scheduled_for"],
        payload=payload,
        tier_weight=row["tier_weight"],
        max_concurrent_jobs=row["max_concurrent_jobs"],
    )


async def _default_post(url: str, payload: dict, timeout_s: float) -> tuple[int, dict]:
    async with httpx.AsyncClient(timeout=timeout_s) as client:
        response = await client.post(url, json=payload)
        body = response.json() if response.content else {}
        return response.status_code, body


async def load_node_snapshots(redis_client, pg_pool, config: LoadBalancerConfig, now_ms: int | None = None) -> list[NodeSnapshot]:
    rows = await pg_pool.fetch(_LOAD_NODES)
    manager = CircuitBreakerManager()
    snapshots = []
    for row in rows:
        node_id = str(row["id"])
        state = await manager.get_state(node_id, redis_client, now_ms=now_ms)
        data = await redis_client.hgetall(f"qpu:node:{node_id}:cb")
        inflight = int(await redis_client.get(f"qpu:node:{node_id}:inflight") or 0)
        ewma_raw = data.get("ewma_latency_ms")
        snapshots.append(
            NodeSnapshot(
                node_id=node_id,
                endpoint_url=row["endpoint_url"],
                max_qubits=row["max_qubits"],
                max_concurrency=row["max_concurrency"],
                weight=row["weight"],
                status=row["status"],
                cb_state=state,
                inflight=inflight,
                ewma_latency_ms=float(ewma_raw) if ewma_raw is not None else float(config.EWMA_BOOTSTRAP_MS),
                failure_count=int(data.get("failure_count") or 0),
                reset_at=int(data.get("reset_at") or 0),
            )
        )
    return snapshots


async def dispatch_once(
    redis_client,
    pg_pool,
    config: LoadBalancerConfig,
    http_post=None,
    now_ms: int | None = None,
) -> str | None:
    current = int(time.time() * 1000) if now_ms is None else now_ms
    snapshots = await load_node_snapshots(redis_client, pg_pool, config, now_ms=current)
    candidates = await redis_client.zrange(READY_QUEUE, 0, 9, withscores=True)
    if not candidates:
        await asyncio.sleep(0.05)
        return None

    prefix: list[tuple[str, float]] = []
    stale: list[str] = []
    chosen: tuple[Job, NodeSnapshot] | None = None
    for raw_id, score in candidates:
        job_id = str(raw_id)
        row = await pg_pool.fetchrow(_LOAD_JOB, job_id)
        if row is None:
            stale.append(job_id)
            continue
        job = _as_job(row)
        active = int(await redis_client.get(f"ratelimit:{job.user_id}") or 0)
        if active >= job.max_concurrent_jobs:
            prefix.append((job_id, float(score)))
            continue
        eligible = filter_eligible_nodes(job, snapshots)
        if not eligible:
            prefix.append((job_id, float(score)))
            continue
        chosen = (job, select_best_node(eligible))
        break

    if stale:
        await redis_client.zrem(READY_QUEUE, *stale)
    if chosen is None:
        await asyncio.sleep(0.1)
        return None

    removed = False
    job, node = chosen
    try:
        if prefix:
            await redis_client.zrem(READY_QUEUE, *[job_id for job_id, _score in prefix])
            removed = True
        lease_expires_at = current + config.LEASE_DURATION_MS
        keys = [
            READY_QUEUE,
            PROCESSING,
            f"qpu:node:{node.node_id}:inflight",
            f"ratelimit:{job.user_id}",
        ]
        try:
            popped = await run_dequeue_lease(redis_client, keys, [str(lease_expires_at)])
        except ResponseError as exc:
            if "ERR_QUEUE_EMPTY" in str(exc):
                await asyncio.sleep(0.05)
                return None
            raise
        if popped != job.id:
            replacement = await pg_pool.fetchrow(_LOAD_JOB, popped)
            if replacement is None:
                await redis_client.zrem(PROCESSING, popped)
                await redis_client.decr(f"qpu:node:{node.node_id}:inflight")
                await redis_client.decr(f"ratelimit:{job.user_id}")
                return None
            job = _as_job(replacement)
        await pg_pool.execute(_MARK_RUNNING, job.id, node.node_id)
        await _execute(redis_client, pg_pool, config, job, node, http_post, current)
        return job.id
    finally:
        if removed and prefix:
            await redis_client.zadd(READY_QUEUE, {job_id: score for job_id, score in prefix})


async def _execute(redis_client, pg_pool, config, job: Job, node: NodeSnapshot, http_post, now_ms: int) -> None:
    timeout_s = config.DISPATCH_TIMEOUT_MS / 1000
    started = time.perf_counter()
    try:
        if http_post is None:
            status, body = await _default_post(node.endpoint_url.rstrip("/") + "/execute", job.payload, timeout_s)
        else:
            status, body = await http_post(node.endpoint_url.rstrip("/") + "/execute", job.payload)
    except (httpx.TimeoutException, TimeoutError, asyncio.TimeoutError) as exc:
        status, body = None, {}
        error = DispatchError(None, str(exc) or "timeout", True)
        await _fail(redis_client, pg_pool, config, job, node, error, now_ms)
        return
    except httpx.HTTPError as exc:
        error = DispatchError(None, str(exc), False)
        await _fail(redis_client, pg_pool, config, job, node, error, now_ms)
        return

    if status == 200:
        await pg_pool.execute(_MARK_COMPLETED, job.id, body)
        await redis_client.zrem(PROCESSING, job.id)
        await redis_client.decr(f"qpu:node:{node.node_id}:inflight")
        await redis_client.decr(f"ratelimit:{job.user_id}")
        sample_ms = (time.perf_counter() - started) * 1000
        await update_ewma(node.node_id, sample_ms, redis_client, config)
        await CircuitBreakerManager().record_success(node.node_id, redis_client)
        return

    message = body.get("detail") if isinstance(body, dict) else ""
    error = DispatchError(status, str(message or f"HTTP {status}"))
    await _fail(redis_client, pg_pool, config, job, node, error, now_ms)


async def _fail(redis_client, pg_pool, config, job, node, error: DispatchError, now_ms: int) -> None:
    if error.http_status is None or error.http_status >= 500:
        await CircuitBreakerManager().record_failure(node.node_id, redis_client, config, now_ms=now_ms)
    await RetryHandler().handle_failure(job, error, redis_client, pg_pool, config)
    await redis_client.decr(f"qpu:node:{node.node_id}:inflight")
    await redis_client.decr(f"ratelimit:{job.user_id}")


async def dispatch_loop(redis_client, pg_pool, config: LoadBalancerConfig, http_post=None) -> None:
    while True:
        await dispatch_once(redis_client, pg_pool, config, http_post=http_post)
