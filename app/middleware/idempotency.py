import logging

from redis.exceptions import RedisError
from starlette.requests import Request
from starlette.responses import Response
from starlette.types import ASGIApp, Receive, Scope, Send

from app.config import get_settings
from app.errors import error_response
from app.middleware.rbac import normalize_path
from app.redis_client import client as redis_client

logger = logging.getLogger(__name__)


def idempotency_redis_key(user_id, idempotency_key: str) -> str:
    return f"idempotency:{user_id}:{idempotency_key}"


def _is_job_submit(scope: Scope) -> bool:
    if scope.get("type") != "http":
        return False
    path = normalize_path(scope.get("path", ""))
    return scope.get("method") == "POST" and path == "/v1/jobs"


class IdempotencyMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if not _is_job_submit(scope):
            await self.app(scope, receive, send)
            return

        request = Request(scope, receive)
        header = request.headers.get("idempotency-key")
        if header is None or not header.strip():
            response = error_response(
                400,
                "Missing Idempotency-Key header",
                "INVALID_REQUEST",
            )
            await response(scope, receive, send)
            return

        user = request.state.user
        key = idempotency_redis_key(user.id, header.strip())
        ttl = get_settings().idempotency_ttl_seconds
        redis = redis_client.get_redis()
        try:
            created = await redis.set(key, "", nx=True, ex=ttl)
        except (RedisError, ConnectionError, TimeoutError, OSError):
            response = error_response(503, "Cache unavailable", "SERVICE_UNAVAILABLE")
            await response(scope, receive, send)
            return

        if not created:
            try:
                cached = await redis.get(key)
            except (RedisError, ConnectionError, TimeoutError, OSError):
                response = error_response(503, "Cache unavailable", "SERVICE_UNAVAILABLE")
                await response(scope, receive, send)
                return
            response = Response(
                content=cached or "",
                status_code=202,
                media_type="application/json",
            )
            await response(scope, receive, send)
            return

        request.state.idempotency_key = key
        status_code = 500

        async def send_wrapper(message):
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            if status_code != 202:
                try:
                    await redis.delete(key)
                except (RedisError, ConnectionError, TimeoutError, OSError):
                    logger.warning("failed to release idempotency key %s", key)
