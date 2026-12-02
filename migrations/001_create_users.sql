CREATE TABLE users (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    email               TEXT        UNIQUE NOT NULL,
    password_hash       TEXT        NOT NULL,
    role                TEXT        NOT NULL CHECK (role IN ('ADMIN', 'RESEARCHER', 'STANDARD')),
    tier_weight         INT         NOT NULL DEFAULT 1,  -- ADMIN=100, RESEARCHER=50, STANDARD=10
    max_concurrent_jobs INT         NOT NULL DEFAULT 3,
    daily_shot_quota    INT         NOT NULL DEFAULT 10000,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_users_email ON users(email);
