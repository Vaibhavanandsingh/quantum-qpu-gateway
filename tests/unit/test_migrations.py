from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MIGRATIONS = ROOT / "migrations"


def _sql(name: str) -> str:
    return (MIGRATIONS / name).read_text()


def test_migration_files_exist_in_order():
    names = sorted(path.name for path in MIGRATIONS.glob("*.sql"))
    assert names == [
        "001_create_users.sql",
        "002_create_api_keys.sql",
        "003_create_qpu_nodes.sql",
        "004_create_jobs.sql",
    ]


def test_users_ddl_matches_steering_schema():
    sql = _sql("001_create_users.sql")
    for column in (
        "id",
        "email",
        "password_hash",
        "role",
        "tier_weight",
        "max_concurrent_jobs",
        "daily_shot_quota",
        "created_at",
    ):
        assert column in sql
    assert "CHECK (role IN ('ADMIN', 'RESEARCHER', 'STANDARD'))" in sql
    assert "gen_random_uuid()" in sql
    assert "CREATE INDEX idx_users_email ON users(email)" in sql


def test_api_keys_ddl_matches_steering_schema():
    sql = _sql("002_create_api_keys.sql")
    for column in ("id", "user_id", "key_prefix", "key_hash", "is_active", "expires_at", "created_at"):
        assert column in sql
    assert "REFERENCES users(id) ON DELETE CASCADE" in sql
    assert "CREATE INDEX idx_api_keys_prefix ON api_keys(key_prefix)" in sql


def test_qpu_nodes_ddl_matches_steering_schema():
    sql = _sql("003_create_qpu_nodes.sql")
    for column in (
        "id",
        "endpoint_url",
        "max_qubits",
        "max_concurrency",
        "weight",
        "status",
        "last_heartbeat",
    ):
        assert column in sql
    assert "CHECK (status IN ('HEALTHY', 'DEGRADED', 'OFFLINE', 'CALIBRATING'))" in sql


def test_jobs_ddl_matches_steering_schema():
    sql = _sql("004_create_jobs.sql")
    for column in (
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
    ):
        assert column in sql
    assert "'QUEUED','DELAYED','RUNNING','COMPLETED','FAILED','CANCELLED'" in sql
    assert "CREATE INDEX idx_jobs_user_queued ON jobs(user_id, queued_at)" in sql
    assert "CREATE INDEX idx_jobs_status ON jobs(status)" in sql
