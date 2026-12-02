from pathlib import Path

import asyncpg
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from app.config import get_settings

STATEMENTS = [
    statement.strip()
    for statement in Path("db/init.sql").read_text().split(";")
    if statement.strip()
]


# Feature: mock-cluster-benchmark, Property 10: Seed Script Idempotency
@settings(max_examples=100, deadline=None)
@given(st.integers(min_value=1, max_value=5))
async def test_property_10_seed_script_idempotency(executions):
    try:
        conn = await asyncpg.connect(get_settings().database_url, timeout=2)
    except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        pytest.skip(f"PostgreSQL is not available: {exc}")
    transaction = conn.transaction()
    await transaction.start()
    try:
        for _ in range(executions):
            for statement in STATEMENTS:
                await conn.execute(statement)
        seeded = await conn.fetchval(
            """
            SELECT COUNT(*) FROM qpu_nodes
            WHERE id IN ('qpu-fast', 'qpu-large', 'qpu-flaky')
            """
        )
        assert seeded == 3
    finally:
        await transaction.rollback()
        await conn.close()
