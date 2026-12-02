import asyncio
import uuid
from datetime import datetime, timedelta, timezone

from hypothesis import given, settings
from hypothesis import strategies as st
from httpx import ASGITransport, AsyncClient
from jose import jwt

from app.config import get_settings
from app.middleware.auth import api_key_is_acceptable, hash_api_key
from app.scoring import compute_composite_score
from tests.support import FakeRedis, MemoryDB, build_app, connect, user

ADMIN_ENDPOINTS = [
    ("POST", "/v1/admin/nodes"),
    ("DELETE", "/v1/admin/nodes/qpu-1"),
    ("GET", "/v1/admin/users"),
]


def _run(coro):
    return asyncio.run(coro)


async def _client_for(account, db, redis):
    import app.db.pool as pool
    import app.middleware.auth as auth
    import app.redis_client.client as redis_module

    application = build_app()
    originals = (
        auth.authenticate_request,
        auth.get_conn,
        pool.get_conn,
        redis_module.get_redis,
    )

    async def authenticate_request(_request):
        return account

    auth.authenticate_request = authenticate_request
    pool.get_conn = connect(db)
    redis_module.get_redis = lambda: redis

    class _Restorer:
        async def __aenter__(self):
            return application

        async def __aexit__(self, exc_type, exc, tb):
            (
                auth.authenticate_request,
                auth.get_conn,
                pool.get_conn,
                redis_module.get_redis,
            ) = originals

    return _Restorer()


@settings(max_examples=100, deadline=None)
@given(
    a=st.tuples(
        st.integers(10, 100),
        st.integers(1, 100),
        st.integers(0, 10),
        st.integers(0, 2**53),
    ),
    b=st.tuples(
        st.integers(10, 100),
        st.integers(1, 100),
        st.integers(0, 10),
        st.integers(0, 2**53),
    ),
)
def test_property_5_composite_score_ordering(a, b):
    """Feature: control-plane-auth-idempotency, Property 5: composite score ordering preserves priority and FIFO"""
    score_a = compute_composite_score(*a)
    score_b = compute_composite_score(*b)
    priority_a = a[0] + a[1] + a[2]
    priority_b = b[0] + b[1] + b[2]
    # A one-point priority gap is 10^13 ms. Real enqueue clocks differ by far less
    # than that, so the priority term decides order whenever the timestamp gap cannot.
    if priority_a > priority_b and (a[3] - b[3]) < (priority_a - priority_b) * 10**13:
        assert score_a < score_b
    if priority_b > priority_a and (b[3] - a[3]) < (priority_b - priority_a) * 10**13:
        assert score_b < score_a
    if priority_a == priority_b and a[3] < b[3]:
        assert score_a < score_b


@settings(max_examples=100, deadline=None)
@given(
    token=st.text(min_size=1, max_size=40),
    stored_hash=st.text(max_size=80),
    is_active=st.booleans(),
    offset=st.integers(-3600, 3600),
    missing_expiry=st.booleans(),
)
def test_property_7_api_key_hash_comparison(token, stored_hash, is_active, offset, missing_expiry):
    """Feature: control-plane-auth-idempotency, Property 7: API key hash comparison correctness"""
    now = datetime(2026, 6, 1, tzinfo=timezone.utc)
    expires_at = None if missing_expiry else now + timedelta(seconds=offset)
    expected = (
        hash_api_key(token) == stored_hash
        and is_active
        and (expires_at is None or expires_at >= now)
    )
    assert api_key_is_acceptable(token, stored_hash, is_active, expires_at, now) is expected


json_atoms = st.none() | st.booleans() | st.integers(min_value=-1000, max_value=1000) | st.text(
    alphabet="abc123",
    max_size=8,
)
json_values = st.recursive(
    json_atoms,
    lambda children: st.lists(children, max_size=3) | st.dictionaries(st.text(alphabet="abc", min_size=1, max_size=6), children, max_size=3),
    max_leaves=12,
)


@settings(max_examples=30, deadline=None)
@given(payload=st.dictionaries(st.text(alphabet="abc", min_size=1, max_size=6), json_values, max_size=4))
def test_property_1_payload_round_trip(payload):
    """Feature: control-plane-auth-idempotency, Property 1: payload round-trip fidelity"""

    async def scenario():
        account = user()
        db = MemoryDB()
        redis = FakeRedis()
        async with await _client_for(account, db, redis) as application:
            client_cm = AsyncClient(transport=ASGITransport(app=application), base_url="http://test")
            async with client_cm as client:
                first = await client.post(
                    "/v1/jobs",
                    headers={"Idempotency-Key": "p1-a"},
                    json={"payload": payload, "shots": 1},
                )
                assert first.status_code == 202
                fetched = await client.get(f"/v1/jobs/{first.json()['job_id']}")
                assert fetched.json()["payload"] == payload
                second = await client.post(
                    "/v1/jobs",
                    headers={"Idempotency-Key": "p1-b"},
                    json={"payload": fetched.json()["payload"], "shots": 1},
                )
                assert second.status_code == 202
                again = await client.get(f"/v1/jobs/{second.json()['job_id']}")
                assert again.json()["payload"] == fetched.json()["payload"]

    _run(scenario())


@settings(max_examples=20, deadline=None)
@given(
    shots=st.integers(1, 20),
    repeats=st.integers(2, 5),
    key=st.text(alphabet="abcdef0123456789", min_size=4, max_size=12),
)
def test_property_2_idempotency_replay(shots, repeats, key):
    """Feature: control-plane-auth-idempotency, Property 2: idempotency replay consistency"""

    async def scenario():
        account = user()
        db = MemoryDB()
        redis = FakeRedis()
        body = {"payload": {"type": "circuit"}, "shots": shots}
        async with await _client_for(account, db, redis) as application:
            async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
                responses = []
                for _ in range(repeats):
                    responses.append(
                        await client.post("/v1/jobs", headers={"Idempotency-Key": key}, json=body)
                    )
        assert {response.status_code for response in responses} == {202}
        job_ids = {response.json()["job_id"] for response in responses}
        assert len(job_ids) == 1
        assert len(db.jobs) == 1

    _run(scenario())


@settings(max_examples=30, deadline=None)
@given(
    quota=st.integers(0, 30),
    shots=st.lists(st.integers(1, 12), min_size=1, max_size=6),
)
def test_property_3_quota_monotonicity(quota, shots):
    """Feature: control-plane-auth-idempotency, Property 3: quota monotonicity"""

    async def scenario():
        account = user(quota=quota)
        db = MemoryDB()
        redis = FakeRedis()
        running = 0
        async with await _client_for(account, db, redis) as application:
            async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
                for index, amount in enumerate(shots):
                    response = await client.post(
                        "/v1/jobs",
                        headers={"Idempotency-Key": f"q-{index}"},
                        json={"payload": {"type": "circuit"}, "shots": amount},
                    )
                    if running + amount <= quota:
                        assert response.status_code == 202
                        running += amount
                    else:
                        assert response.status_code == 429
        assert sum(job["shots"] for job in db.jobs.values()) == running

    _run(scenario())


@settings(max_examples=20, deadline=None)
@given(kind=st.sampled_from(["garbage", "expired", "revoked", "missing"]), noise=st.text(alphabet="abcXYZ012", max_size=12))
def test_property_4_auth_failure_has_no_side_effects(kind, noise):
    """Feature: control-plane-auth-idempotency, Property 4: auth failure short-circuits all downstream logic"""

    async def scenario():
        db = MemoryDB()
        redis = FakeRedis()
        settings = get_settings()
        token = f"qpu_rev_{noise or 'x'}"
        if kind == "revoked":
            db.api_rows.append(
                {
                    "key_prefix": token.rsplit("_", 1)[0] if token.count("_") >= 2 else "qpu_rev",
                    "key_hash": hash_api_key(token),
                    "is_active": False,
                    "expires_at": None,
                    "id": uuid.uuid4(),
                    "role": "STANDARD",
                    "tier_weight": 10,
                    "max_concurrent_jobs": 3,
                    "daily_shot_quota": 10,
                }
            )
        prefix = "qpu_rev"
        if kind == "revoked":
            # extract_key_prefix uses the text before the second underscore.
            prefix = token.split("_")[0] + "_" + token.split("_")[1]
            db.api_rows[0]["key_prefix"] = prefix
        import app.db.pool as pool
        import app.middleware.auth as auth
        import app.redis_client.client as redis_module

        originals = (auth.authenticate_request, auth.get_conn, pool.get_conn, redis_module.get_redis)
        auth.get_conn = connect(db)
        pool.get_conn = connect(db)
        redis_module.get_redis = lambda: redis
        application = build_app()
        try:
            await _property_4_request(kind, noise, token, application, db, redis)
        finally:
            (
                auth.authenticate_request,
                auth.get_conn,
                pool.get_conn,
                redis_module.get_redis,
            ) = originals

    _run(scenario())


async def _property_4_request(kind, noise, token, application, db, redis):
    settings = get_settings()
    if kind == "expired":
        header = jwt.encode(
            {
                "sub": str(uuid.uuid4()),
                "iss": settings.jwt_issuer,
                "aud": settings.jwt_audience,
                "exp": datetime.now(timezone.utc) - timedelta(minutes=5),
            },
            settings.jwt_secret,
            algorithm="HS256",
        )
        authorization = f"Bearer {header}"
    elif kind == "revoked":
        authorization = f"ApiKey {token}"
    elif kind == "missing":
        authorization = "ApiKey qpu_missing_secret"
    else:
        authorization = f"Bearer not-a-token-{noise}"
    async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
        response = await client.post(
            "/v1/jobs",
            headers={"Authorization": authorization, "Idempotency-Key": "nope"},
            json={"payload": {"type": "circuit"}, "shots": 1},
        )
    assert response.status_code == 401
    assert db.jobs == {}
    assert redis.store == {}
    assert redis.zsets == {}


@settings(max_examples=20, deadline=None)
@given(
    role=st.sampled_from(["RESEARCHER", "STANDARD"]),
    endpoint=st.sampled_from(ADMIN_ENDPOINTS),
)
def test_property_6_forbidden_role_has_no_side_effects(role, endpoint):
    """Feature: control-plane-auth-idempotency, Property 6: forbidden roles produce no side effects"""

    async def scenario():
        account = user(role=role, tier_weight=50 if role == "RESEARCHER" else 10)
        db = MemoryDB()
        redis = FakeRedis()
        method, path = endpoint
        async with await _client_for(account, db, redis) as application:
            async with AsyncClient(transport=ASGITransport(app=application), base_url="http://test") as client:
                response = await client.request(method, path)
        assert response.status_code == 403
        assert db.jobs == {}
        assert redis.store == {}
        assert redis.zsets == {}

    _run(scenario())
