INSERT INTO qpu_nodes (id, endpoint_url, max_qubits, max_concurrency, weight, status)
VALUES
    ('qpu-fast', 'http://localhost:8001', 8, 2, 1, 'HEALTHY'),
    ('qpu-large', 'http://localhost:8002', 32, 1, 1, 'HEALTHY'),
    ('qpu-flaky', 'http://localhost:8003', 16, 2, 1, 'HEALTHY')
ON CONFLICT (id) DO NOTHING;
