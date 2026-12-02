import hashlib
import secrets
import uuid

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.db.pool import get_conn

router = APIRouter()

_WEIGHTS = {"ADMIN": 100, "RESEARCHER": 50, "STANDARD": 10}


class RegisterRequest(BaseModel):
    email: str
    password: str = Field(min_length=1)
    role: str
    max_concurrent_jobs: int = 3
    daily_shot_quota: int = 10_000_000


class ApiKeyRequest(BaseModel):
    email: str
    password: str


def password_hash(password: str) -> str:
    return hashlib.sha256(password.encode("utf-8")).hexdigest()


def _new_api_key() -> tuple[str, str, str]:
    prefix = f"qpu_{secrets.token_hex(4)}"
    secret = secrets.token_hex(16)
    token = f"{prefix}_{secret}"
    return token, prefix, hashlib.sha256(token.encode("utf-8")).hexdigest()


@router.post("/v1/auth/register", status_code=201)
async def register(body: RegisterRequest):
    if body.role not in _WEIGHTS:
        raise HTTPException(status_code=422, detail="role must be ADMIN, RESEARCHER, or STANDARD")
    async with get_conn() as conn:
        existing = await conn.fetchrow("SELECT id FROM users WHERE email = $1", body.email)
        if existing is not None:
            raise HTTPException(status_code=409, detail="email already registered")
        user_id = await conn.fetchval(
            """
            INSERT INTO users (email, password_hash, role, tier_weight, max_concurrent_jobs, daily_shot_quota)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id
            """,
            body.email,
            password_hash(body.password),
            body.role,
            _WEIGHTS[body.role],
            body.max_concurrent_jobs,
            body.daily_shot_quota,
        )
    return {"user_id": str(user_id), "email": body.email, "role": body.role}


@router.get("/v1/users")
async def lookup_user(email: str):
    async with get_conn() as conn:
        row = await conn.fetchrow("SELECT id, email, role FROM users WHERE email = $1", email)
    if row is None:
        raise HTTPException(status_code=404, detail="user not found")
    return {"id": str(row["id"]), "email": row["email"], "role": row["role"]}


@router.post("/v1/api-keys", status_code=201)
async def create_api_key(body: ApiKeyRequest):
    digest = password_hash(body.password)
    async with get_conn() as conn:
        user = await conn.fetchrow(
            "SELECT id, password_hash FROM users WHERE email = $1",
            body.email,
        )
        if user is None or user["password_hash"] != digest:
            raise HTTPException(status_code=401, detail="invalid credentials")
        token, prefix, key_hash = _new_api_key()
        await conn.execute(
            """
            INSERT INTO api_keys (id, user_id, key_prefix, key_hash, is_active)
            VALUES ($1, $2, $3, $4, TRUE)
            """,
            uuid.uuid4(),
            user["id"],
            prefix,
            key_hash,
        )
    return {"api_key": token, "key_prefix": prefix}
