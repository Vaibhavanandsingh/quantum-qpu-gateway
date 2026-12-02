CREATE TABLE qpu_nodes (
    id               TEXT        PRIMARY KEY,  -- e.g., 'qpu-photonic-alpha'
    endpoint_url     TEXT        NOT NULL,
    max_qubits       INT         NOT NULL,
    max_concurrency  INT         NOT NULL DEFAULT 1,  -- QPUs typically run 1 circuit at a time
    weight           INT         NOT NULL DEFAULT 1,
    status           TEXT        NOT NULL DEFAULT 'HEALTHY'
                                 CHECK (status IN ('HEALTHY', 'DEGRADED', 'OFFLINE', 'CALIBRATING')),
    last_heartbeat   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
