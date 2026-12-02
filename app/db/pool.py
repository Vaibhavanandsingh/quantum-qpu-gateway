import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from app.config import get_settings

_pool: asyncpg.Pool | None = None


class DatabaseUnavailable(Exception):
    """Raised when the PostgreSQL pool cannot serve a connection."""


async def _init_connection(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
        format="text",
    )


async def init_pool() -> None:
    global _pool
    settings = get_settings()
    _pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=1,
        max_size=10,
        init=_init_connection,
    )


def get_pool() -> asyncpg.Pool:
    if _pool is None:
        raise DatabaseUnavailable("Database pool is not initialised")
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


@asynccontextmanager
async def get_conn() -> AsyncIterator[asyncpg.Connection]:
    if _pool is None:
        raise DatabaseUnavailable("Database pool is not initialised")
    try:
        conn = await _pool.acquire()
    except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError, ConnectionError, TimeoutError) as exc:
        raise DatabaseUnavailable("Database connection failed") from exc
    try:
        yield conn
    finally:
        await _pool.release(conn)
