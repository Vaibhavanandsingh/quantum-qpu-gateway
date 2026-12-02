import logging

logger = logging.getLogger(__name__)

_ACCOUNTS = (
    ("ADMIN", "admin@bench.local"),
    ("RESEARCHER", "researcher@bench.local"),
    ("STANDARD", "standard@bench.local"),
)
_PASSWORD = "bench-password"


async def _request(session, method: str, url: str, **kwargs):
    async with session.request(method, url, **kwargs) as response:
        body = await response.json()
        return response.status, body


async def seed_users(api_base_url: str, session=None) -> dict[str, str]:
    """Create the three benchmark users and return one API key per role."""
    import aiohttp

    owns_session = session is None
    session = session or aiohttp.ClientSession()
    keys: dict[str, str] = {}
    try:
        for role, email in _ACCOUNTS:
            status, _body = await _request(
                session,
                "GET",
                f"{api_base_url}/v1/users",
                params={"email": email},
            )
            if status == 404:
                created, payload = await _request(
                    session,
                    "POST",
                    f"{api_base_url}/v1/auth/register",
                    json={
                        "email": email,
                        "password": _PASSWORD,
                        "role": role,
                        "max_concurrent_jobs": 300,
                        "daily_shot_quota": 10_000_000,
                    },
                )
                if created not in {200, 201}:
                    raise RuntimeError(f"register {email} failed: {created} {payload}")
            minted, key_body = await _request(
                session,
                "POST",
                f"{api_base_url}/v1/api-keys",
                json={"email": email, "password": _PASSWORD},
            )
            if minted not in {200, 201} or "api_key" not in key_body:
                raise RuntimeError(f"api key for {email} failed: {minted} {key_body}")
            keys[role] = key_body["api_key"]
        return keys
    finally:
        if owns_session:
            await session.close()
