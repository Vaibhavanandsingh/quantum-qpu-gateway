CREATE TABLE IF NOT EXISTS users (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email               TEXT        UNIQUE NOT NULL,
    password_hash       TEXT        NOT NULL,
    role                TEXT        NOT NULL CHECK (role IN ('ADMIN', 'RESEARCHER', 'STANDARD')),
    tier_weight         INT         NOT NULL DEFAULT 1,
    max_concurrent_jobs INT         NOT NULL DEFAULT 3,
    daily_shot_quota    INT         NOT NULL DEFAULT 10000,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);

CREATE TABLE IF NOT EXISTS api_keys (
    id          UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    key_prefix  TEXT        NOT NULL,
    key_hash    TEXT        UNIQUE NOT NULL,
    is_active   BOOLEAN     NOT NULL DEFAULT TRUE,
    expires_at  TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_api_keys_prefix ON api_keys(key_prefix);

CREATE TABLE IF NOT EXISTS qpu_nodes (
    id               TEXT        PRIMARY KEY,
    endpoint_url     TEXT        NOT NULL,
    max_qubits       INT         NOT NULL,
    max_concurrency  INT         NOT NULL DEFAULT 1,
    weight           INT         NOT NULL DEFAULT 1,
    status           TEXT        NOT NULL DEFAULT 'HEALTHY'
                                 CHECK (status IN ('HEALTHY', 'DEGRADED', 'OFFLINE', 'CALIBRATING')),
    last_heartbeat   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS jobs (
    id                    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id               UUID        NOT NULL REFERENCES users(id),
    assigned_node_id      TEXT        REFERENCES qpu_nodes(id),
    status                TEXT        NOT NULL
                                      CHECK (status IN ('QUEUED','DELAYED','RUNNING','COMPLETED','FAILED','CANCELLED')),
    base_priority         INT         NOT NULL DEFAULT 10,
    required_qubits       INT         NOT NULL DEFAULT 4,
    shots                 INT         NOT NULL DEFAULT 1000,
    estimated_duration_ms INT         NOT NULL DEFAULT 500,
    payload               JSONB       NOT NULL,
    result                JSONB,
    error_message         TEXT,
    retry_count           INT         NOT NULL DEFAULT 0,
    scheduled_for         TIMESTAMPTZ,
    queued_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at            TIMESTAMPTZ,
    completed_at          TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_jobs_user_queued ON jobs(user_id, queued_at);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);

INSERT INTO qpu_nodes (id, endpoint_url, max_qubits, max_concurrency, weight, status)
VALUES
    ('qpu-fast',  'http://qpu-fast:8080',  8,  2, 3, 'HEALTHY'),
    ('qpu-large', 'http://qpu-large:8080', 32, 1, 1, 'HEALTHY'),
    ('qpu-flaky', 'http://qpu-flaky:8080', 16, 2, 2, 'HEALTHY')
ON CONFLICT (id) DO NOTHING;
