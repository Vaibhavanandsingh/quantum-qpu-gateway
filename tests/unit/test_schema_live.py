import uuid
from pathlib import Path

import asyncpg
import pytest

from app.config import get_settings

MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"

EXPECTED_COLUMNS = {
    "users": [
        "id",
        "email",
        "password_hash",
        "role",
        "tier_weight",
        "max_concurrent_jobs",
        "daily_shot_quota",
        "created_at",
    ],
    "api_keys": [
        "id",
        "user_id",
        "key_prefix",
        "key_hash",
        "is_active",
        "expires_at",
        "created_at",
    ],
    "qpu_nodes": [
        "id",
        "endpoint_url",
        "max_qubits",
        "max_concurrency",
        "weight",
        "status",
        "last_heartbeat",
    ],
    "jobs": [
        "id",
        "user_id",
        "assigned_node_id",
        "status",
        "base_priority",
        "required_qubits",
        "shots",
        "estimated_duration_ms",
        "payload",
        "result",
        "error_message",
        "retry_count",
        "scheduled_for",
        "queued_at",
        "started_at",
        "completed_at",
    ],
}


def _statements(sql: str) -> list[str]:
    statements = []
    for chunk in sql.split(";"):
        kept = [line for line in chunk.splitlines() if not line.strip().startswith("--")]
        statement = "\n".join(kept).strip()
        if statement:
            statements.append(statement)
    return statements


async def _apply_migrations_if_needed(conn) -> None:
    if await conn.fetchval("SELECT to_regclass('public.users')") is not None:
        return
    for path in sorted(MIGRATIONS.glob("*.sql")):
        for statement in _statements(path.read_text()):
            await conn.execute(statement)


async def _connect():
    try:
        return await asyncpg.connect(get_settings().database_url, timeout=2)
    except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        pytest.skip(f"PostgreSQL is not available: {exc}")


async def test_live_schema_matches_migrations():
    conn = await _connect()
    try:
        await _apply_migrations_if_needed(conn)
        for table, columns in EXPECTED_COLUMNS.items():
            rows = await conn.fetch(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = $1
                ORDER BY ordinal_position
                """,
                table,
            )
            assert [row["column_name"] for row in rows] == columns

        indexes = {
            row["indexname"]
            for row in await conn.fetch("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
        }
        assert {
            "idx_users_email",
            "idx_api_keys_prefix",
            "idx_jobs_user_queued",
            "idx_jobs_status",
        } <= indexes

        transaction = conn.transaction()
        await transaction.start()
        try:
            user_id = await conn.fetchval(
                """
                INSERT INTO users (email, password_hash, role, tier_weight)
                VALUES ($1, $2, 'RESEARCHER', 50)
                RETURNING id
                """,
                f"schema-{uuid.uuid4()}@example.com",
                "hash",
            )
            await conn.execute(
                """
                INSERT INTO api_keys (user_id, key_prefix, key_hash)
                VALUES ($1, $2, $3)
                """,
                user_id,
                "qpu_schema",
                f"hash-{uuid.uuid4()}",
            )
            await conn.execute(
                """
                INSERT INTO qpu_nodes (id, endpoint_url, max_qubits)
                VALUES ($1, 'http://qpu.local', 16)
                """,
                f"qpu-{uuid.uuid4()}",
            )
            status = await conn.fetchval(
                """
                INSERT INTO jobs (user_id, status, payload)
                VALUES ($1, 'QUEUED', '{"type":"circuit"}'::jsonb)
                RETURNING status
                """,
                user_id,
            )
            assert status == "QUEUED"
            weight = await conn.fetchval("SELECT tier_weight FROM users WHERE id = $1", user_id)
            assert weight == 50

            with pytest.raises(asyncpg.CheckViolationError):
                async with conn.transaction():
                    await conn.execute(
                        """
                        INSERT INTO jobs (user_id, status, payload)
                        VALUES ($1, 'BOGUS', '{}'::jsonb)
                        """,
                        user_id,
                    )

            with pytest.raises(asyncpg.CheckViolationError):
                async with conn.transaction():
                    await conn.execute(
                        """
                        INSERT INTO users (email, password_hash, role)
                        VALUES ($1, 'hash', 'OWNER')
                        """,
                        f"bad-{uuid.uuid4()}@example.com",
                    )
        finally:
            await transaction.rollback()
    finally:
        await conn.close()
