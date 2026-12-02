import json
import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from app.config import get_settings
from app.db import pool as db_pool
from app.db.pool import DatabaseUnavailable
from app.errors import ForbiddenException, NotFoundError, ServiceUnavailableError, error_response
from app.redis_client import client as redis_client
from app.scoring import compute_composite_score, compute_sjf_bonus

logger = logging.getLogger(__name__)

router = APIRouter()

INSERT_JOB = """
INSERT INTO jobs (
    user_id, status, base_priority, required_qubits, shots,
    estimated_duration_ms, payload, scheduled_for
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
RETURNING id, status, queued_at, base_priority, shots, scheduled_for, payload
"""

SELECT_JOB = """
SELECT id, user_id, status, queued_at, started_at, completed_at,
       assigned_node_id, result, error_message, retry_count, payload
FROM jobs
WHERE id = $1
"""


class JobSubmitRequest(BaseModel):
    payload: dict
    shots: int = Field(1, ge=1, le=1_000_000)
    base_priority: int = Field(10, ge=1, le=100)
    required_qubits: int = Field(4, ge=1)
    estimated_duration_ms: int = Field(500, ge=1)
    scheduled_for: datetime | None = None


def unix_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1000)


def _aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _iso(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return _aware(value).isoformat().replace("+00:00", "Z")


def _json_value(value):
    if isinstance(value, str):
        return json.loads(value)
    return value


def job_status_for(scheduled_for: datetime | None, now: datetime | None = None) -> str:
    current = now or datetime.now(timezone.utc)
    scheduled = _aware(scheduled_for)
    if scheduled is not None and scheduled > current:
        return "DELAYED"
    return "QUEUED"


def job_response(row) -> dict:
    body = {
        "job_id": str(row["id"]),
        "status": row["status"],
        "queued_at": _iso(row["queued_at"]),
        "started_at": _iso(row["started_at"]),
        "completed_at": _iso(row["completed_at"]),
        "assigned_node_id": row["assigned_node_id"],
        "payload": _json_value(row["payload"]),
    }
    if row["status"] == "COMPLETED":
        body["result"] = _json_value(row["result"])
    if row["status"] == "FAILED":
        body["error_message"] = row["error_message"]
        body["retry_count"] = row["retry_count"]
    return body


async def _rollback(tx) -> None:
    try:
        await tx.rollback()
    except Exception:
        return


async def _enqueue(redis, queue: str, member: str, score: float, job_id) -> None:
    error = None
    for _ in range(2):
        try:
            await redis.zadd(queue, {member: score})
            return
        except Exception as exc:
            error = exc
    logger.warning("redis enqueue failed job_id=%s", job_id, exc_info=error)


@router.post("/v1/jobs")
async def submit_job(request: Request, body: JobSubmitRequest):
    conn = getattr(request.state, "db_conn", None)
    tx = getattr(request.state, "db_txn", None)
    if conn is None or tx is None:
        return error_response(500, "Internal server error", "INTERNAL_ERROR")

    now = datetime.now(timezone.utc)
    scheduled_for = _aware(body.scheduled_for)
    status = job_status_for(scheduled_for, now)
    base_priority = min(100, max(1, body.base_priority))
    try:
        row = await conn.fetchrow(
            INSERT_JOB,
            request.state.user.id,
            status,
            base_priority,
            body.required_qubits,
            body.shots,
            body.estimated_duration_ms,
            body.payload,
            scheduled_for,
        )
        await tx.commit()
    except Exception:
        logger.exception("job insert failed")
        await _rollback(tx)
        return error_response(500, "Internal server error", "INTERNAL_ERROR")

    payload_type = body.payload.get("type") if isinstance(body.payload, dict) else None
    sjf_bonus = compute_sjf_bonus(body.shots, payload_type)
    queued_at = row["queued_at"]
    response_body = {"job_id": str(row["id"]), "status": row["status"]}
    try:
        redis = redis_client.get_redis()
        member = str(row["id"])
        if scheduled_for is not None and scheduled_for > now:
            await _enqueue(redis, "qpu:queue:delayed", member, float(unix_ms(scheduled_for)), row["id"])
        else:
            score = compute_composite_score(
                request.state.user.tier_weight,
                row["base_priority"],
                sjf_bonus,
                unix_ms(queued_at),
            )
            await _enqueue(redis, "qpu:queue:ready", member, float(score), row["id"])
        idempotency_key = getattr(request.state, "idempotency_key", None)
        if idempotency_key:
            await redis.set(
                idempotency_key,
                json.dumps(response_body, separators=(",", ":")),
                ex=get_settings().idempotency_ttl_seconds,
            )
    except Exception:
        logger.warning("redis enqueue failed job_id=%s", row["id"], exc_info=True)
    return JSONResponse(status_code=202, content=response_body)


@router.get("/v1/jobs/{job_id}")
async def get_job(job_id: str, request: Request):
    try:
        job_uuid = uuid.UUID(job_id)
    except ValueError as exc:
        raise NotFoundError("Job not found") from exc
    try:
        async with db_pool.get_conn() as conn:
            row = await conn.fetchrow(SELECT_JOB, job_uuid)
    except DatabaseUnavailable as exc:
        raise ServiceUnavailableError("Database unavailable") from exc
    if row is None:
        raise NotFoundError("Job not found")
    if row["user_id"] != request.state.user.id and request.state.user.role != "ADMIN":
        raise ForbiddenException("Access denied")
    return job_response(row)
