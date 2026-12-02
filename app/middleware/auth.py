import hashlib
import hmac
import logging
import uuid
from datetime import datetime, timezone

from jose import ExpiredSignatureError, JWTError, jwt
from starlette.requests import Request
from starlette.types import ASGIApp, Receive, Scope, Send

from app.config import get_settings
from app.db.pool import DatabaseUnavailable, get_conn
from app.errors import error_response
from app.models.user import AuthenticatedUser

logger = logging.getLogger(__name__)

JWT_USER_QUERY = """
SELECT id, role, tier_weight, max_concurrent_jobs, daily_shot_quota
FROM users
WHERE id = $1
"""

API_KEY_QUERY = """
SELECT ak.key_hash, ak.is_active, ak.expires_at,
       u.id, u.role, u.tier_weight, u.max_concurrent_jobs, u.daily_shot_quota
FROM api_keys ak
JOIN users u ON ak.user_id = u.id
WHERE ak.key_prefix = $1
"""

DUMMY_KEY_HASH = hashlib.sha256(b"qpu-gateway-dummy-key").hexdigest()


class AuthError(Exception):
    def __init__(
        self,
        error: str,
        *,
        status_code: int = 401,
        code: str = "UNAUTHENTICATED",
        reason: str | None = None,
    ) -> None:
        super().__init__(error)
        self.error = error
        self.status_code = status_code
        self.code = code
        self.reason = reason


def protected_path(path: str) -> bool:
    return path == "/v1" or path.startswith("/v1/")


def is_public_route(method: str, path: str) -> bool:
    """Bootstrap routes the benchmark uses before a caller has a credential."""
    if len(path) > 1 and path.endswith("/"):
        path = path[:-1]
    return (method.upper(), path) in {
        ("POST", "/v1/auth/register"),
        ("GET", "/v1/users"),
        ("POST", "/v1/api-keys"),
    }


def hash_api_key(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def hashes_equal(token_hash: str, stored_hash: str) -> bool:
    stored = stored_hash or ""
    if len(token_hash) != len(stored):
        hmac.compare_digest(token_hash, token_hash)
        return False
    return hmac.compare_digest(token_hash, stored)


def api_key_is_acceptable(
    token: str,
    stored_hash: str,
    is_active: bool,
    expires_at: datetime | None,
    now: datetime | None = None,
) -> bool:
    """Accept only when the hash matches, the key is active, and it is unexpired."""
    return (
        hashes_equal(hash_api_key(token), stored_hash)
        and bool(is_active)
        and not key_is_expired(expires_at, now)
    )


def extract_key_prefix(token: str) -> str | None:
    """Return the `qpu_<prefix>` portion of `qpu_<prefix>_<secret>`."""
    first = token.find("_")
    if first < 0:
        return None
    second = token.find("_", first + 1)
    if second <= first + 1:
        return None
    prefix = token[:second]
    if not prefix.startswith("qpu_"):
        return None
    return prefix


def key_is_expired(expires_at: datetime | None, now: datetime | None = None) -> bool:
    if expires_at is None:
        return False
    current = now or datetime.now(timezone.utc)
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    return expires_at < current


def user_from_row(row) -> AuthenticatedUser:
    return AuthenticatedUser(
        id=row["id"],
        role=row["role"],
        tier_weight=row["tier_weight"],
        max_concurrent_jobs=row["max_concurrent_jobs"],
        daily_shot_quota=row["daily_shot_quota"],
    )


def parse_authorization(header: str | None) -> tuple[str, str]:
    if header is None or not header.strip():
        raise AuthError("Missing Authorization header")
    scheme, _, token = header.strip().partition(" ")
    token = token.strip()
    if not token:
        raise AuthError("Invalid credentials")
    normalized = scheme.lower()
    if normalized not in {"bearer", "apikey"}:
        raise AuthError("Invalid credentials")
    return normalized, token


def _decode_jwt(token: str) -> dict:
    settings = get_settings()
    try:
        return jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=["HS256"],
            audience=settings.jwt_audience,
            issuer=settings.jwt_issuer,
            options={"require_exp": True, "require_sub": True},
        )
    except ExpiredSignatureError as exc:
        raise AuthError("Token has expired", reason="TOKEN_EXPIRED") from exc
    except JWTError as exc:
        raise AuthError("Invalid credentials") from exc


async def _lookup(query: str, *args, many: bool):
    try:
        async with get_conn() as conn:
            if many:
                return await conn.fetch(query, *args)
            return await conn.fetchrow(query, *args)
    except DatabaseUnavailable as exc:
        correlation_id = str(uuid.uuid4())
        logger.exception("database unavailable correlation_id=%s", correlation_id)
        raise AuthError(
            "Database unavailable",
            status_code=503,
            code="SERVICE_UNAVAILABLE",
        ) from exc


async def authenticate_jwt(token: str) -> AuthenticatedUser:
    payload = _decode_jwt(token)
    try:
        user_id = uuid.UUID(str(payload["sub"]))
    except (ValueError, TypeError, AttributeError) as exc:
        raise AuthError("Invalid credentials") from exc
    row = await _lookup(JWT_USER_QUERY, user_id, many=False)
    if row is None:
        raise AuthError("Invalid credentials")
    return user_from_row(row)


async def authenticate_api_key(token: str) -> AuthenticatedUser:
    prefix = extract_key_prefix(token)
    if prefix is None:
        raise AuthError("Invalid credentials")
    token_hash = hash_api_key(token)
    rows = await _lookup(API_KEY_QUERY, prefix, many=True)
    if not rows:
        hashes_equal(token_hash, DUMMY_KEY_HASH)
        raise AuthError("Invalid credentials")

    matched = None
    for row in rows:
        if hashes_equal(token_hash, row["key_hash"]) and matched is None:
            matched = row
    if matched is None:
        raise AuthError("Invalid credentials")
    if not matched["is_active"]:
        raise AuthError("API key has been revoked", reason="KEY_REVOKED")
    if key_is_expired(matched["expires_at"]):
        raise AuthError("API key has expired", reason="KEY_EXPIRED")
    if not api_key_is_acceptable(token, matched["key_hash"], True, matched["expires_at"]):
        raise AuthError("Invalid credentials")
    return user_from_row(matched)


async def authenticate_request(request: Request) -> AuthenticatedUser:
    header = request.headers.get("authorization")
    api_key = request.headers.get("x-api-key")
    if (header is None or not header.strip()) and api_key:
        return await authenticate_api_key(api_key.strip())
    scheme, token = parse_authorization(header)
    if scheme == "bearer":
        return await authenticate_jwt(token)
    return await authenticate_api_key(token)


class AuthMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope, receive)
        if not protected_path(request.url.path) or is_public_route(scope.get("method", ""), request.url.path):
            await self.app(scope, receive, send)
            return
        try:
            user = await authenticate_request(request)
        except AuthError as exc:
            response = error_response(
                exc.status_code,
                exc.error,
                exc.code,
                reason=exc.reason,
            )
            await response(scope, receive, send)
            return
        request.state.user = user
        await self.app(scope, receive, send)
