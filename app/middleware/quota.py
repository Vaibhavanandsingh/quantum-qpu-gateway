import json
from datetime import datetime, timedelta, timezone

from pydantic import ValidationError
from starlette.requests import Request
from starlette.types import ASGIApp, Receive, Scope, Send

from app.db import pool as db_pool
from app.db.pool import DatabaseUnavailable
from app.errors import error_response
from app.middleware.rbac import normalize_path
from app.routes.jobs import JobSubmitRequest

QUOTA_SQL = """
SELECT COALESCE(SUM(shots), 0) AS used_shots
FROM jobs
WHERE user_id = $1
  AND queued_at >= DATE_TRUNC('day', NOW() AT TIME ZONE 'UTC')
  AND status NOT IN ('CANCELLED', 'FAILED')
"""


def quota_reset_at(now: datetime | None = None) -> datetime:
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    else:
        current = current.astimezone(timezone.utc)
    next_day = (current + timedelta(days=1)).date()
    return datetime(next_day.year, next_day.month, next_day.day, tzinfo=timezone.utc)


def quota_reset_header(now: datetime | None = None) -> str:
    return quota_reset_at(now).strftime("%Y-%m-%dT%H:%M:%SZ")


def _replay(body: bytes):
    sent = False

    async def receive():
        nonlocal sent
        if sent:
            return {"type": "http.disconnect"}
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return receive


class QuotaMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = normalize_path(scope.get("path", ""))
        if scope.get("type") != "http" or scope.get("method") != "POST" or path != "/v1/jobs":
            await self.app(scope, receive, send)
            return

        request = Request(scope, receive)
        body = await request.body()
        downstream = _replay(body)
        try:
            payload = json.loads(body) if body else {}
            job = JobSubmitRequest.model_validate(payload)
        except (json.JSONDecodeError, ValidationError):
            await self.app(scope, downstream, send)
            return

        try:
            async with db_pool.get_conn() as conn:
                tx = conn.transaction()
                await tx.start()
                request.state.db_conn = conn
                request.state.db_txn = tx
                try:
                    used = await conn.fetchval(QUOTA_SQL, request.state.user.id)
                    used_shots = int(used or 0)
                    if used_shots + job.shots > request.state.user.daily_shot_quota:
                        await _rollback(tx)
                        reset = quota_reset_header()
                        response = error_response(
                            429,
                            "Daily shot quota exceeded",
                            "QUOTA_EXCEEDED",
                            headers={"X-Quota-Reset": reset},
                            extra={
                                "current_usage": used_shots,
                                "quota_limit": request.state.user.daily_shot_quota,
                                "quota_resets_at": reset,
                            },
                        )
                        await response(scope, downstream, send)
                        return
                    await self.app(scope, downstream, send)
                finally:
                    await _rollback(tx)
        except DatabaseUnavailable:
            response = error_response(503, "Database unavailable", "SERVICE_UNAVAILABLE")
            await response(scope, downstream, send)


async def _rollback(tx) -> None:
    try:
        await tx.rollback()
    except Exception:
        return
