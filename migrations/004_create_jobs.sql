CREATE TABLE jobs (
    id                   UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id              UUID        NOT NULL REFERENCES users(id),
    assigned_node_id     TEXT        REFERENCES qpu_nodes(id),
    status               TEXT        NOT NULL
                                     CHECK (status IN ('QUEUED','DELAYED','RUNNING','COMPLETED','FAILED','CANCELLED')),
    base_priority        INT         NOT NULL DEFAULT 10,       -- User-requested priority (1–100)
    required_qubits      INT         NOT NULL DEFAULT 4,
    shots                INT         NOT NULL DEFAULT 1000,
    estimated_duration_ms INT        NOT NULL DEFAULT 500,
    payload              JSONB       NOT NULL,                  -- Circuit / Ising Hamiltonian / QUBO matrix
    result               JSONB,                                 -- JSON response from QPU
    error_message        TEXT,
    retry_count          INT         NOT NULL DEFAULT 0,
    scheduled_for        TIMESTAMPTZ,                           -- NULL for immediate execution
    queued_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at           TIMESTAMPTZ,
    completed_at         TIMESTAMPTZ
);

CREATE INDEX idx_jobs_user_queued ON jobs(user_id, queued_at);
CREATE INDEX idx_jobs_status ON jobs(status);
