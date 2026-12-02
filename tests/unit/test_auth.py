import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI, Request
from httpx import ASGITransport, AsyncClient
from jose import jwt

from app.config import get_settings
from app.db.pool import DatabaseUnavailable
from app.middleware.auth import (
    API_KEY_QUERY,
    JWT_USER_QUERY,
    AuthMiddleware,
    extract_key_prefix,
    hash_api_key,
    hashes_equal,
    key_is_expired,
)
from app.middleware.rbac import RBACMiddleware

USER_ID = uuid.UUID("11111111-1111-1111-1111-111111111111")


def _token(*, sub: str | None = None, expired: bool = False, secret: str | None = None, issuer: str | None = None):
    settings = get_settings()
    now = datetime.now(timezone.utc)
    exp = now - timedelta(minutes=5) if expired else now + timedelta(minutes=15)
    return jwt.encode(
        {
            "sub": str(USER_ID) if sub is None else sub,
            "iss": settings.jwt_issuer if issuer is None else issuer,
            "aud": settings.jwt_audience,
            "exp": exp,
        },
        settings.jwt_secret if secret is None else secret,
        algorithm="HS256",
    )


def _user_row(**overrides):
    row = {
        "id": USER_ID,
        "role": "STANDARD",
        "tier_weight": 10,
        "max_concurrent_jobs": 3,
        "daily_shot_quota": 10000,
    }
    row.update(overrides)
    return row


def _install_conn(monkeypatch, *, fetchrow=None, fetch=None, error: Exception | None = None):
    class Conn:
        async def fetchrow(self, query, *args):
            if error:
                raise error
            assert query == JWT_USER_QUERY
            return fetchrow

        async def fetch(self, query, *args):
            if error:
                raise error
            assert query == API_KEY_QUERY
            return fetch if fetch is not None else []

    @asynccontextmanager
    async def get_conn():
        if error is DatabaseUnavailable:
            raise DatabaseUnavailable("down")
        yield Conn()

    monkeypatch.setattr("app.middleware.auth.get_conn", get_conn)


def _app(hits: dict) -> FastAPI:
    application = FastAPI()
    application.add_middleware(RBACMiddleware)
    application.add_middleware(AuthMiddleware)

    @application.post("/v1/jobs")
    async def post_jobs(request: Request):
        hits["post_jobs"] = hits.get("post_jobs", 0) + 1
        body = await request.json()
        return {
            "id": str(request.state.user.id),
            "role": request.state.user.role,
            "tier_weight": request.state.tier_weight,
            "shots": body["shots"],
        }

    @application.get("/v1/jobs/{job_id}")
    async def get_job(job_id: str, request: Request):
        hits["get_job"] = hits.get("get_job", 0) + 1
        return {"job_id": job_id, "tier_weight": request.state.tier_weight}

    @application.post("/v1/admin/nodes")
    async def create_node(request: Request):
        hits["create_node"] = hits.get("create_node", 0) + 1
        return {"role": request.state.user.role}

    @application.delete("/v1/admin/nodes/{node_id}")
    async def delete_node(node_id: str, request: Request):
        hits["delete_node"] = hits.get("delete_node", 0) + 1
        return {"node_id": node_id, "role": request.state.user.role}

    @application.get("/v1/admin/users")
    async def list_users(request: Request):
        hits["list_users"] = hits.get("list_users", 0) + 1
        return {"role": request.state.user.role, "tier_weight": request.state.tier_weight}

    return application


@pytest.fixture
def hits():
    return {}


@pytest.fixture
async def client(hits):
    async with AsyncClient(transport=ASGITransport(app=_app(hits)), base_url="http://test") as http:
        yield http


def test_extract_key_prefix_uses_text_before_second_underscore():
    assert extract_key_prefix("qpu_abc_secret") == "qpu_abc"
    assert extract_key_prefix("qpu_abc_sec_ret") == "qpu_abc"
    assert extract_key_prefix("qpu_secret") is None
    assert extract_key_prefix("not-a-key") is None


def test_hash_comparison_is_sha256_hex():
    token = "qpu_abc_secret"
    digest = hash_api_key(token)
    assert hashes_equal(digest, digest)
    assert not hashes_equal(digest, digest.upper())
    assert not hashes_equal(digest, hash_api_key("qpu_abc_other"))
    assert not hashes_equal(digest, "short")


def test_key_expiry_treats_null_and_equal_timestamp_as_valid():
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    assert not key_is_expired(None, now)
    assert not key_is_expired(now, now)
    assert key_is_expired(now - timedelta(seconds=1), now)


async def test_valid_jwt_attaches_user_and_preserves_body(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row(tier_weight=42, role="STANDARD"))
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"Bearer {_token()}"},
        json={"shots": 25},
    )
    assert response.status_code == 200
    assert response.json() == {
        "id": str(USER_ID),
        "role": "STANDARD",
        "tier_weight": 42,
        "shots": 25,
    }
    assert hits["post_jobs"] == 1


async def test_invalid_jwt_signature_is_401_and_skips_route(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row())
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"Bearer {_token(secret='other-secret')}"},
        json={"shots": 1},
    )
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHENTICATED"
    assert "reason" not in response.json()
    assert "x-user-id" not in response.headers
    assert hits == {}


async def test_expired_jwt_returns_token_expired(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row())
    response = await client.get(
        "/v1/jobs/job-1",
        headers={"Authorization": f"Bearer {_token(expired=True)}"},
    )
    assert response.status_code == 401
    body = response.json()
    assert body["code"] == "UNAUTHENTICATED"
    assert body["reason"] == "TOKEN_EXPIRED"
    assert hits == {}


async def test_jwt_subject_missing_from_users_is_401(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=None)
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"Bearer {_token()}"},
        json={"shots": 1},
    )
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHENTICATED"
    assert hits == {}


async def test_missing_authorization_header_is_401(client, hits):
    response = await client.post("/v1/jobs", json={"shots": 1})
    assert response.status_code == 401
    assert response.json() == {"error": "Missing Authorization header", "code": "UNAUTHENTICATED"}
    assert hits == {}


async def test_database_unavailable_is_503(client, hits, monkeypatch):
    _install_conn(monkeypatch, error=DatabaseUnavailable("down"))
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"Bearer {_token()}"},
        json={"shots": 1},
    )
    assert response.status_code == 503
    assert response.json()["code"] == "SERVICE_UNAVAILABLE"
    assert hits == {}


def _key_row(**overrides):
    token = overrides.pop("token", "qpu_abc_secret")
    row = {
        "key_hash": hash_api_key(token),
        "is_active": True,
        "expires_at": None,
        "id": USER_ID,
        "role": "RESEARCHER",
        "tier_weight": 50,
        "max_concurrent_jobs": 3,
        "daily_shot_quota": 10000,
    }
    row.update(overrides)
    return token, row


async def test_active_api_key_attaches_user(client, hits, monkeypatch):
    token, row = _key_row(tier_weight=17)
    _install_conn(monkeypatch, fetch=[row])
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"ApiKey {token}"},
        json={"shots": 3},
    )
    assert response.status_code == 200
    assert response.json()["tier_weight"] == 17
    assert response.json()["role"] == "RESEARCHER"
    assert hits["post_jobs"] == 1


async def test_revoked_api_key_is_401(client, hits, monkeypatch):
    token, row = _key_row(is_active=False)
    _install_conn(monkeypatch, fetch=[row])
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"ApiKey {token}"},
        json={"shots": 1},
    )
    assert response.status_code == 401
    assert response.json()["reason"] == "KEY_REVOKED"
    assert hits == {}


async def test_expired_api_key_is_401(client, hits, monkeypatch):
    token, row = _key_row(expires_at=datetime.now(timezone.utc) - timedelta(minutes=1))
    _install_conn(monkeypatch, fetch=[row])
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": f"ApiKey {token}"},
        json={"shots": 1},
    )
    assert response.status_code == 401
    assert response.json()["reason"] == "KEY_EXPIRED"
    assert hits == {}


async def test_api_key_hash_mismatch_is_401_without_reason(client, hits, monkeypatch):
    _token_value, row = _key_row()
    row["key_hash"] = hash_api_key("qpu_abc_different")
    _install_conn(monkeypatch, fetch=[row])
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": "ApiKey qpu_abc_secret"},
        json={"shots": 1},
    )
    assert response.status_code == 401
    assert response.json()["code"] == "UNAUTHENTICATED"
    assert "reason" not in response.json()
    assert hits == {}


async def test_api_key_prefix_not_found_is_401(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetch=[])
    response = await client.post(
        "/v1/jobs",
        headers={"Authorization": "ApiKey qpu_missing_secret"},
        json={"shots": 1},
    )
    assert response.status_code == 401
    assert "reason" not in response.json()
    assert hits == {}


async def test_api_key_matches_the_row_with_the_correct_hash(client, monkeypatch):
    token, good = _key_row(role="ADMIN", tier_weight=100)
    bad = dict(good)
    bad["key_hash"] = hash_api_key("qpu_abc_other")
    bad["is_active"] = False
    bad["role"] = "STANDARD"
    _install_conn(monkeypatch, fetch=[bad, good])
    response = await client.post(
        "/v1/admin/nodes",
        headers={"Authorization": f"ApiKey {token}"},
    )
    assert response.status_code == 200
    assert response.json()["role"] == "ADMIN"
