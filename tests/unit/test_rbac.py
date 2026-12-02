from datetime import datetime, timedelta, timezone

import pytest
from httpx import ASGITransport, AsyncClient
from jose import jwt

from app.config import get_settings
from app.middleware.rbac import match_allowed_roles
from tests.unit.test_auth import USER_ID, _app, _install_conn, _user_row


def _token():
    settings = get_settings()
    return jwt.encode(
        {
            "sub": str(USER_ID),
            "iss": settings.jwt_issuer,
            "aud": settings.jwt_audience,
            "exp": datetime.now(timezone.utc) + timedelta(minutes=15),
        },
        settings.jwt_secret,
        algorithm="HS256",
    )


@pytest.fixture
def hits():
    return {}


@pytest.fixture
async def client(hits):
    async with AsyncClient(transport=ASGITransport(app=_app(hits)), base_url="http://test") as http:
        yield http


def test_access_matrix_templates():
    assert match_allowed_roles("POST", "/v1/jobs") == frozenset({"ADMIN", "RESEARCHER", "STANDARD"})
    assert match_allowed_roles("GET", "/v1/jobs/abc") == frozenset({"ADMIN", "RESEARCHER", "STANDARD"})
    assert match_allowed_roles("POST", "/v1/admin/nodes") == frozenset({"ADMIN"})
    assert match_allowed_roles("DELETE", "/v1/admin/nodes/qpu-photonic-alpha") == frozenset({"ADMIN"})
    assert match_allowed_roles("GET", "/v1/admin/users") == frozenset({"ADMIN"})
    assert match_allowed_roles("PATCH", "/v1/jobs") is None


@pytest.mark.parametrize("role", ["ADMIN", "RESEARCHER", "STANDARD"])
async def test_all_roles_can_submit_and_read_jobs(client, monkeypatch, role):
    weight = {"ADMIN": 100, "RESEARCHER": 50, "STANDARD": 10}[role]
    _install_conn(monkeypatch, fetchrow=_user_row(role=role, tier_weight=weight))
    headers = {"Authorization": f"Bearer {_token()}"}
    created = await client.post("/v1/jobs", headers=headers, json={"shots": 1})
    fetched = await client.get("/v1/jobs/job-9", headers=headers)
    assert created.status_code == 200
    assert fetched.status_code == 200
    assert created.json()["tier_weight"] == weight


async def test_researcher_cannot_create_nodes(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row(role="RESEARCHER", tier_weight=50))
    response = await client.post(
        "/v1/admin/nodes",
        headers={"Authorization": f"Bearer {_token()}"},
    )
    assert response.status_code == 403
    assert response.json() == {
        "error": "Insufficient role",
        "code": "FORBIDDEN",
        "required_role": "ADMIN",
    }
    assert response.headers["x-user-id"] == str(USER_ID)
    assert hits == {}


async def test_standard_cannot_list_users(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row(role="STANDARD", tier_weight=10))
    response = await client.get(
        "/v1/admin/users",
        headers={"Authorization": f"Bearer {_token()}"},
    )
    assert response.status_code == 403
    assert response.json()["required_role"] == "ADMIN"
    assert hits == {}


async def test_standard_cannot_delete_nodes(client, hits, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row(role="STANDARD", tier_weight=10))
    response = await client.delete(
        "/v1/admin/nodes/qpu-photonic-alpha",
        headers={"Authorization": f"Bearer {_token()}"},
    )
    assert response.status_code == 403
    assert hits == {}


async def test_admin_can_call_every_protected_endpoint(client, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row(role="ADMIN", tier_weight=7))
    headers = {"Authorization": f"Bearer {_token()}"}
    responses = [
        await client.post("/v1/jobs", headers=headers, json={"shots": 1}),
        await client.get("/v1/jobs/job-1", headers=headers),
        await client.post("/v1/admin/nodes", headers=headers),
        await client.delete("/v1/admin/nodes/qpu-1", headers=headers),
        await client.get("/v1/admin/users", headers=headers),
    ]
    assert [response.status_code for response in responses] == [200, 200, 200, 200, 200]
    assert responses[-1].json()["tier_weight"] == 7


async def test_tier_weight_comes_from_the_user_row(client, monkeypatch):
    _install_conn(monkeypatch, fetchrow=_user_row(role="ADMIN", tier_weight=3))
    response = await client.get(
        "/v1/admin/users",
        headers={"Authorization": f"Bearer {_token()}"},
    )
    assert response.status_code == 200
    assert response.json()["tier_weight"] == 3
