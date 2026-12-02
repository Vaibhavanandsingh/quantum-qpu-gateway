from datetime import datetime, timedelta, timezone

import uuid

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from app.errors import (
    ForbiddenException,
    IdempotencyConflict,
    NotFoundError,
    QuotaExceededException,
    ServiceUnavailableError,
    UnauthenticatedException,
    register_exception_handlers,
)
from app.models.user import AuthenticatedUser
from tests.support import FakeRedis, MemoryDB, build_app, connect


async def test_error_codes_map_to_status():
    application = FastAPI()
    register_exception_handlers(application)

    @application.get("/err/{name}")
    async def raise_error(name: str):
        exc_type = {
            "unauthenticated": UnauthenticatedException,
            "forbidden": ForbiddenException,
            "not_found": NotFoundError,
            "quota": QuotaExceededException,
            "conflict": IdempotencyConflict,
            "unavailable": ServiceUnavailableError,
        }[name]
        raise exc_type(name)

    expected = {
        "unauthenticated": (401, "UNAUTHENTICATED"),
        "forbidden": (403, "FORBIDDEN"),
        "not_found": (404, "NOT_FOUND"),
        "quota": (429, "QUOTA_EXCEEDED"),
        "conflict": (409, "IDEMPOTENCY_CONFLICT"),
        "unavailable": (503, "SERVICE_UNAVAILABLE"),
    }
    async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
        for name, (status, code) in expected.items():
            response = await client.get(f"/err/{name}")
            assert response.status_code == status
            assert response.json()["code"] == code


async def test_validation_error_includes_details(monkeypatch):
    account = AuthenticatedUser(
        id=uuid.uuid4(),
        role="STANDARD",
        tier_weight=10,
        max_concurrent_jobs=3,
        daily_shot_quota=10,
    )

    async def authenticate_request(_request):
        return account

    monkeypatch.setattr("app.middleware.auth.authenticate_request", authenticate_request)
    monkeypatch.setattr("app.db.pool.get_conn", connect(MemoryDB()))
    monkeypatch.setattr("app.redis_client.client.get_redis", lambda: FakeRedis())
    async with AsyncClient(transport=ASGITransport(app=build_app()), base_url="http://test") as client:
        response = await client.post(
            "/v1/jobs",
            headers={"Idempotency-Key": "invalid"},
            json={"shots": 0},
        )
    assert response.status_code == 422
    details = response.json()["details"]
    assert details
    assert all("field" in item and "message" in item for item in details)


async def test_401_omits_user_header():
    application = build_app()
    async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
        response = await client.post("/v1/jobs", json={"payload": {}})
    assert response.status_code == 401
    assert "x-user-id" not in response.headers


async def test_403_includes_user_header(monkeypatch):
    application = build_app()
    account = AuthenticatedUser(
        id=uuid.uuid4(),
        role="STANDARD",
        tier_weight=10,
        max_concurrent_jobs=3,
        daily_shot_quota=10,
    )

    async def authenticate_request(_request):
        return account

    monkeypatch.setattr("app.middleware.auth.authenticate_request", authenticate_request)
    async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
        response = await client.get("/v1/admin/users")
    assert response.status_code == 403
    assert response.headers["x-user-id"] == str(account.id)


async def test_unhandled_exception_hides_internals():
    application = FastAPI()
    register_exception_handlers(application)

    @application.get("/boom")
    async def boom():
        raise RuntimeError("secret traceback marker")

    async with AsyncClient(
        transport=ASGITransport(app=application, raise_app_exceptions=False),
        base_url="http://test",
    ) as client:
        response = await client.get("/boom")
    assert response.status_code == 500
    assert response.json() == {"error": "Internal server error", "code": "INTERNAL_ERROR"}
    assert "secret traceback marker" not in response.text
    assert "Traceback" not in response.text
