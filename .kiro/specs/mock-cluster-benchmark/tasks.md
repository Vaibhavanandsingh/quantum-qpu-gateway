# Implementation Plan: Mock Cluster Benchmark

## Overview

This plan breaks down the Mock Cluster Benchmark feature into concrete implementation tasks. The feature provides a fully self-contained local test environment comprising three mock QPU services with fault injection, an async benchmark harness that fires 200 concurrent mixed-priority jobs, and a docker-compose stack. All implementation follows the scheduling, architecture, and data-schema steering documents.

## Tasks

- [x] 1. Set up project structure and dependencies
  - Create directory structure: `./mock_qpu/`, `./benchmark/`, `./db/`, `./docs/`
  - Create `./mock_qpu/requirements.txt` with `fastapi>=0.109.0`, `uvicorn>=0.27.0`, `pydantic>=2.5.0`, `pydantic-settings>=2.1.0`
  - Create `./benchmark/requirements.txt` with `aiohttp>=3.9.0`, `psycopg[binary]>=3.1.0`, `redis>=5.0.0`, `hypothesis>=6.98.0`, `pytest>=7.4.0`
  - Create `.env.example` with all required environment variables documented
  - _Requirements: 1.1, 1.2, 7.8, 10.1_

- [x] 2. Implement MockQPUServer configuration and validation
  - [x] 2.1 Create `mock_qpu/config.py` with `MockConfig` Pydantic settings class
    - Define fields: `qubit_capacity: int`, `max_concurrency: int`, `latency_ms: int`, `error_rate: float` (ge=0.0, le=1.0), `node_id: str`
    - All fields read from environment variables via `Field(..., env="VARIABLE_NAME")`
    - Add startup validation hook that catches `ValidationError` and calls `sys.exit(1)` with named missing variables
    - _Requirements: 1.1, 1.2_
  
  - [x]* 2.2 Write unit tests for MockConfig validation
    - Test missing each required env var individually raises `ValidationError` with correct field name
    - Test invalid `error_rate` values (negative, >1.0) raise validation errors
    - Test valid configuration loads successfully
    - _Requirements: 1.2_

- [x] 3. Implement MockQPUServer concurrency enforcement and request handling
  - [x] 3.1 Create `mock_qpu/server.py` with FastAPI app and semaphore-based concurrency control
    - Initialize `asyncio.Semaphore(config.max_concurrency)` at module level
    - Implement `POST /execute` endpoint with non-blocking `semaphore.acquire(blocking=False)`
    - Return `503 {"error": "service_unavailable", "reason": "concurrency_limit_exceeded"}` immediately when semaphore exhausted (before latency simulation)
    - Use `try/finally` to ensure semaphore release after response
    - _Requirements: 2.1, 2.2, 2.3, 2.4_
  
  - [x] 3.2 Implement probabilistic error injection in `/execute`
    - After semaphore acquired, check `random.random() < config.error_rate`
    - If true, return `503 {"error": "service_unavailable", "reason": "simulated_fault"}` without waiting
    - Ensure concurrency check precedes error injection check
    - _Requirements: 1.6, 2.4_
  
  - [x] 3.3 Implement latency simulation and success response
    - Calculate jitter: `jitter_ms = config.latency_ms * 0.1 * (2 * random.random() - 1)`  (±10%)
    - `await asyncio.sleep((config.latency_ms + jitter_ms) / 1000.0)`
    - Generate synthetic measurement outcomes: list of `payload['shots']` random integers in `{0, 1}`
    - Return `200 {"job_id": payload.get("job_id"), "node_id": config.node_id, "measurement_outcomes": [...], "shots": shots, "execution_time_ms": elapsed}`
    - _Requirements: 1.4, 1.5_
  
  - [x] 3.4 Implement `GET /health` endpoint
    - Return `200 {"status": "ok", "qubit_capacity": config.qubit_capacity, "max_concurrency": config.max_concurrency}`
    - Used by docker-compose health checks
    - _Requirements: 1.8_
  
  - [x]* 3.5 Write property test for concurrency enforcement (Property 4)
    - **Property 4: Concurrency Enforcement**
    - **Validates: Requirements 2.2, 2.3**
    - Use Hypothesis with `@given(st.integers(min_value=1, max_value=10))` for `MAX_CONCURRENCY`
    - Fire `MAX_CONCURRENCY + 1` simultaneous requests using `asyncio.gather`
    - Assert at least one receives `503` with `reason=concurrency_limit_exceeded`
    - Instrument semaphore to verify never more than N handlers active simultaneously
  
  - [x]* 3.6 Write property test for error rate accuracy (Property 5)
    - **Property 5: Error Rate Accuracy**
    - **Validates: Requirements 1.6**
    - Use Hypothesis with `@given(st.floats(min_value=0.0, max_value=1.0))` for `ERROR_RATE`
    - Send 1000 independent requests to non-saturated MockQPU
    - Assert fraction of `503 simulated_fault` responses in `[error_rate - 0.05, error_rate + 0.05]`
  
  - [x]* 3.7 Write property test for latency simulation bounds (Property 7)
    - **Property 7: Latency Simulation Bounds**
    - **Validates: Requirements 1.4**
    - Use Hypothesis with `@given(st.integers(min_value=1, max_value=5000))` for `LATENCY_MS`
    - Measure wall-clock time of successful `/execute` request (excluding 503s)
    - Assert response time in `[LATENCY_MS * 0.9, LATENCY_MS * 1.1]` milliseconds

- [x] 4. Create database seed script for qpu_nodes
  - [x] 4.1 Create `db/init.sql` with CREATE TABLE statements and seed data
    - Include all table definitions from data-schema steering document: `users`, `api_keys`, `qpu_nodes`, `jobs`
    - Add `INSERT INTO qpu_nodes` with three rows: `qpu-fast` (endpoint=http://qpu-fast:8080, max_qubits=8, max_concurrency=2, weight=3), `qpu-large` (endpoint=http://qpu-large:8080, max_qubits=32, max_concurrency=1, weight=1), `qpu-flaky` (endpoint=http://qpu-flaky:8080, max_qubits=16, max_concurrency=2, weight=2)
    - Use `INSERT ... ON CONFLICT (id) DO NOTHING` for idempotency
    - _Requirements: 3.4, 3.5_
  
  - [x]* 4.2 Write property test for seed idempotency (Property 10)
    - **Property 10: Seed Script Idempotency**
    - **Validates: Requirements 3.5**
    - Use Hypothesis with `@given(st.integers(min_value=1, max_value=5))` for execution count
    - Execute seed script k times against same PostgreSQL instance
    - Assert `qpu_nodes` table contains exactly 3 rows after all executions
    - Assert no errors raised on any execution after the first

- [x] 5. Create docker-compose.yml stack
  - [x] 5.1 Create `docker-compose.yml` with postgres, redis, and health checks
    - Define `postgres:16` service with `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` from `.env`
    - Add health check: `pg_isready -U ${POSTGRES_USER}` with 5s interval, 3s timeout, 10 retries
    - Create named volume `postgres_data` mounted at `/var/lib/postgresql/data`
    - Mount `./db/init.sql:/docker-entrypoint-initdb.d/init.sql:ro`
    - Define `redis:7` service with health check: `redis-cli ping` with 5s interval, 3s timeout, 10 retries
    - _Requirements: 7.1, 7.4, 7.5, 7.6_
  
  - [x] 5.2 Add api and dispatcher services to docker-compose.yml
    - Define `api` service: `build: ./api`, `env_file: .env`, `ports: ["8000:8000"]`, `depends_on: {postgres: {condition: service_healthy}, redis: {condition: service_healthy}}`
    - Define `dispatcher` service: `build: ./dispatcher`, `env_file: .env`, `depends_on: {postgres: {condition: service_healthy}, redis: {condition: service_healthy}, qpu-fast: {condition: service_started}, qpu-large: {condition: service_started}, qpu-flaky: {condition: service_started}}`
    - _Requirements: 7.2, 7.3, 7.8_
  
  - [x] 5.3 Add three mock QPU services to docker-compose.yml
    - Define `qpu-fast`: `build: ./mock_qpu`, `environment: {QUBIT_CAPACITY: 8, MAX_CONCURRENCY: 2, LATENCY_MS: 150, ERROR_RATE: 0.01, NODE_ID: qpu-fast}`
    - Define `qpu-large`: `build: ./mock_qpu`, `environment: {QUBIT_CAPACITY: 32, MAX_CONCURRENCY: 1, LATENCY_MS: 800, ERROR_RATE: 0.02, NODE_ID: qpu-large}`
    - Define `qpu-flaky`: `build: ./mock_qpu`, `environment: {QUBIT_CAPACITY: 16, MAX_CONCURRENCY: 2, LATENCY_MS: 300, ERROR_RATE: 0.30, NODE_ID: qpu-flaky}`
    - All services on default bridge network
    - _Requirements: 3.1, 3.2, 3.3, 7.7_

- [x] 6. Implement BenchmarkHarness job generation
  - [x] 6.1 Create `benchmark/models.py` with dataclasses
    - Define `JobSpec` dataclass: `user_role: str`, `base_priority: int`, `required_qubits: int`, `shots: int`, `estimated_duration_ms: int`, `payload: dict`
    - Define `JobRecord` dataclass: `job_id: str`, `submit_time: datetime`, `status: str`, `started_at: datetime | None`, `completed_at: datetime | None`, `assigned_node_id: str | None`, `retry_count: int`, `timed_out: bool = False`
    - Define `MetricsReport` dataclass: `p50_wait_ms: float`, `p95_wait_ms: float`, `node_distribution: dict[str, int]`, `dropped_jobs: int`, `cb_trip_count: int`, `retry_histogram: dict[int, int]`
    - _Requirements: 4.1, 5.1, 5.2_
  
  - [x] 6.2 Implement `generate_job_mix(n: int) -> list[JobSpec]` in `benchmark/job_generator.py`
    - Set fixed random seed for reproducibility (e.g., `random.seed(42)`)
    - Allocate `ceil(n * 0.20)` slots to each qubit bucket: ≤8q, 9–16q, 17–32q; fill remaining proportionally
    - Within each bucket, pick `required_qubits` uniformly at random in bucket range
    - Reserve 10 slots for `base_priority ∈ [90, 100]`, 10 slots for `base_priority ∈ [1, 10]`; fill rest uniformly from `[11, 89]`
    - Mark at least 20 jobs with `shots < 100` (SJF_SHOT_THRESHOLD default); rest use `shots ∈ [100, 8192]`
    - Cycle through `[ADMIN, RESEARCHER, STANDARD]` for user role assignment
    - Generate simple payload: `{"circuit": "mock", "type": "gate_model"}`
    - Return list of exactly n `JobSpec` objects
    - _Requirements: 4.1, 4.3, 4.4, 4.5_
  
  - [x]* 6.3 Write property test for job mix qubit distribution (Property 8)
    - **Property 8: Job Mix Qubit Distribution**
    - **Validates: Requirements 4.1, 4.3**
    - Use Hypothesis with `@given(st.integers(min_value=10, max_value=500))` for n
    - Call `generate_job_mix(n)`
    - Assert returns exactly n `JobSpec` objects
    - Assert at least `ceil(n * 0.20)` jobs in each of three qubit buckets (≤8q, 9–16q, 17–32q)

- [x] 7. Implement BenchmarkHarness user seeding and execution
  - [x] 7.1 Implement `seed_users(api_base_url: str) -> dict[str, str]` in `benchmark/setup.py`
    - Create three users via `POST /v1/auth/register`: ADMIN (email=admin@bench.local, max_concurrent_jobs=300), RESEARCHER (email=researcher@bench.local, max_concurrent_jobs=300), STANDARD (email=standard@bench.local, max_concurrent_jobs=300)
    - Idempotent: check if user exists via `GET /v1/users?email={email}` before creating
    - Mint one API key per user via `POST /v1/api-keys`
    - Return `{"ADMIN": api_key, "RESEARCHER": api_key, "STANDARD": api_key}`
    - _Requirements: 4.2, 4.6_
  
  - [x] 7.2 Implement `run_benchmark(api_base_url: str, job_mix: list[JobSpec], api_keys: dict[str, str]) -> list[JobRecord]` in `benchmark/runner.py`
    - Create 200 asyncio tasks: `submit_job(spec, api_keys[spec.user_role])` for each spec
    - `submit_job` sends `POST /v1/jobs` with `Idempotency-Key` header, records `submit_time = datetime.utcnow()`
    - Use `asyncio.gather(*tasks)` to fire all 200 requests simultaneously
    - Return list of `{job_id, submit_time}` tuples
    - _Requirements: 4.1, 5.1_
  
  - [x] 7.3 Implement `poll_until_terminal(submissions: list, timeout: int, interval: float) -> list[JobRecord]` in `benchmark/runner.py`
    - Poll each job via `GET /v1/jobs/{job_id}` at `interval` seconds (default 0.5s)
    - Continue until job status in `{COMPLETED, FAILED}` or `elapsed > timeout` (default 300s)
    - On timeout, set `timed_out=True` and log job ID and last status
    - Collect `job_id`, `submit_time`, `status`, `started_at`, `completed_at`, `assigned_node_id`, `retry_count`
    - Return list of `JobRecord` objects
    - _Requirements: 5.7, 5.8_

- [x] 8. Implement metrics collection and invariant assertions
  - [x] 8.1 Implement `collect_metrics(jobs: list[JobRecord]) -> MetricsReport` in `benchmark/metrics.py`
    - Compute wait times: `[(j.started_at - j.submit_time).total_seconds() * 1000 for j in jobs if j.started_at]`
    - Calculate `p50 = statistics.quantiles(wait_times, n=100)[49]`, `p95 = statistics.quantiles(wait_times, n=100)[94]`
    - Build `node_distribution = Counter(j.assigned_node_id for j in jobs if j.assigned_node_id)`
    - Build `retry_histogram = Counter(j.retry_count for j in jobs)`
    - Count `dropped_jobs = sum(1 for j in jobs if j.timed_out or j.status not in {"COMPLETED", "FAILED"})`
    - Fetch `cb_trip_count` from Redis `qpu:node:qpu-flaky:cb` or log scan (set -1 if unavailable)
    - Return `MetricsReport` dataclass
    - _Requirements: 5.2, 5.3, 5.4, 5.5, 5.6_
  
  - [x] 8.2 Implement `assert_invariants(report: MetricsReport, total: int)` in `benchmark/metrics.py`
    - Assert `report.dropped_jobs == 0` with message `"FAIL: Zero Dropped Jobs — {count} dropped"`
    - Assert `sum(report.node_distribution.values()) == total` with descriptive message
    - Assert `report.p50_wait_ms <= report.p95_wait_ms` with message `"FAIL: p50 > p95"`
    - _Requirements: 5.4, 6.1_
  
  - [x]* 8.3 Write property test for zero job loss (Property 1)
    - **Property 1: Zero Job Loss**
    - **Validates: Requirements 5.4, 6.1**
    - Use Hypothesis to generate list of job IDs submitted
    - Mock Gateway + Dispatcher with injected job IDs
    - Assert every submitted job ID appears in final `jobs` table with terminal status
  
  - [x]* 8.4 Write property test for node distribution sum (Property 2)
    - **Property 2: Metric Completeness — Node Distribution Sum**
    - **Validates: Requirements 5.3**
    - Use Hypothesis with `@given(st.lists(st.builds(JobRecord, ...)))`
    - Call `collect_metrics(job_records)`
    - Assert `sum(report.node_distribution.values()) == len([j for j in jobs if j.assigned_node_id])`
  
  - [x]* 8.5 Write property test for percentile ordering (Property 3)
    - **Property 3: Percentile Ordering Invariant**
    - **Validates: Requirements 5.2**
    - Use Hypothesis with `@given(st.lists(st.floats(min_value=0, allow_nan=False, allow_infinity=False), min_size=1))`
    - Build synthetic `JobRecord` list from wait times
    - Call `collect_metrics(...)`
    - Assert `report.p50_wait_ms <= report.p95_wait_ms`
  
  - [x]* 8.6 Write property test for retry histogram completeness (Property 9)
    - **Property 9: Retry Histogram Completeness**
    - **Validates: Requirements 5.6**
    - Use Hypothesis with `@given(st.lists(st.builds(JobRecord, ...)))`
    - Call `collect_metrics(job_records)`
    - Assert `sum(report.retry_histogram.values()) == len(job_records)`

- [x] 9. Checkpoint — MockQPU and docker-compose verification
  - Run all MockQPU unit tests and property tests: `pytest mock_qpu/tests/ -v --hypothesis-seed=42`
  - Start docker-compose stack: `docker-compose up --wait`
  - Assert stack reaches fully operational state within 60 seconds
  - Verify `GET http://localhost:8080/health` returns `200 {"status": "ok"}` for all three mock QPU nodes (ports 8080, 8081, 8082 or use service names internally)
  - Verify `qpu_nodes` table contains exactly 3 rows via `psql -U postgres -d quantum_gateway -c "SELECT COUNT(*) FROM qpu_nodes;"`
  - _Requirements: 1.8, 7.9_

- [x] 10. Create benchmark CLI and end-to-end execution
  - [x] 10.1 Create `benchmark/run.py` with CLI interface
    - Accept arguments: `--api-url` (default http://localhost:8000), `--jobs` (default 200), `--timeout` (default 300), `--output` (default benchmark_results.json)
    - Main flow: call `seed_users()`, `generate_job_mix(args.jobs)`, `run_benchmark(...)`, `collect_metrics(...)`, `assert_invariants(...)`
    - Print `MetricsReport` to stdout as formatted JSON
    - Write `MetricsReport` to `args.output` file
    - Exit with code 0 if all invariants pass, code 1 otherwise
    - _Requirements: 5.1, 5.2, 10.3_
  
  - [x]* 10.2 Write integration test for full benchmark run
    - Start docker-compose stack in test fixture
    - Execute `python benchmark/run.py --api-url http://localhost:8000 --jobs 200`
    - Assert exit code 0 (all invariants pass)
    - Assert `dropped_jobs == 0` in output JSON
    - Assert `cb_trip_count > 0` (qpu-flaky's high error rate triggered at least one CB transition)
    - _Requirements: 6.1, 6.5_

- [x] 11. Create OpenAPI specification
  - [x] 11.1 Create `docs/openapi.yaml` with OpenAPI 3.1 spec
    - Define `POST /v1/jobs` endpoint with `JobSubmitRequest` schema
    - `JobSubmitRequest` properties: `payload` (object, required), `base_priority` (integer 1–100, default 10), `required_qubits` (integer ≥1, default 4), `shots` (integer ≥1, default 1000), `estimated_duration_ms` (integer ≥1, default 500), `scheduled_for` (string date-time, nullable)
    - Document required headers: `Idempotency-Key` (string), `Authorization` (Bearer {jwt}) or `X-API-Key` (string)
    - Define `JobSubmitResponse` schema: `job_id` (uuid), `status` (enum: QUEUED, DELAYED)
    - Define `GET /v1/jobs/{job_id}` endpoint with `JobStatusResponse` schema
    - `JobStatusResponse` mirrors all `jobs` table columns: `id`, `user_id`, `assigned_node_id`, `status` (enum: QUEUED, DELAYED, RUNNING, COMPLETED, FAILED, CANCELLED), `base_priority`, `required_qubits`, `shots`, `estimated_duration_ms`, `payload`, `result`, `error_message`, `retry_count`, `scheduled_for`, `queued_at`, `started_at`, `completed_at`
    - Define `ErrorResponse` schema: `error` (string), `message` (string), `details` (object, nullable)
    - Document error responses: 401 (unauthorized), 403 (forbidden), 422 (validation failure), 429 (rate limit exceeded), 503 (no eligible QPU nodes)
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 8.5, 8.6_
  
  - [x] 11.2 Create `docs/curl_examples.sh` with executable curl examples
    - Example 1: ADMIN user submits job with `base_priority=95`, `Idempotency-Key` header
    - Example 2: RESEARCHER user submits job with `base_priority=55`
    - Example 3: STANDARD user submits job with `base_priority=15`
    - Example 4: Poll job status via `GET /v1/jobs/{job_id}` with expected status transitions annotated as comments
    - Example 5: Submit delayed job with `scheduled_for` set to future ISO 8601 timestamp; assert initial `status=DELAYED`
    - Example 6: Submit high-qubit job with `required_qubits=24`; assert routes to qpu-large only
    - Example 7: Demonstrate idempotency by repeating request with same `Idempotency-Key`; assert same `job_id` returned
    - Include example error response bodies for each HTTP error code (401, 403, 422, 429, 503)
    - Make file executable: `chmod +x docs/curl_examples.sh`
    - _Requirements: 9.1, 9.2, 9.3, 9.4, 9.5, 9.6_

- [x] 12. Create README and documentation
  - [x] 12.1 Create `README.md` with prerequisites and quick start
    - Prerequisites section: Docker 24+, Docker Compose 2.20+, Python 3.11+, curl, psql (optional)
    - Quick Start numbered steps:
      1. Clone repository: `git clone <repo_url> && cd quantum-qpu-gateway`
      2. Copy environment file: `cp .env.example .env` (edit if needed)
      3. Start stack: `docker-compose up --wait`
      4. Verify health: `curl http://localhost:8000/health` (or appropriate health endpoint)
      5. Run benchmark: `python benchmark/run.py --api-url http://localhost:8000 --jobs 200`
    - Expected output section: show sample `MetricsReport` JSON with field descriptions
    - Troubleshooting section: port conflicts (edit docker-compose.yml ports), postgres volume reset (`docker-compose down -v`), missing dependencies (`pip install -r benchmark/requirements.txt`)
    - _Requirements: 10.1, 10.2, 10.3, 10.4, 10.5_
  
  - [x] 12.2 Add architecture diagram and metrics interpretation to README
    - Embed architecture diagram (or reference design.md)
    - Explain each metric in `MetricsReport`: p50/p95 queue wait (goal: <5000ms p95), node_distribution (expect jobs distributed by qubit capacity + weight), dropped_jobs (must be 0), cb_trip_count (expect >0 for qpu-flaky), retry_histogram (expect some retries due to qpu-flaky 30% error rate)
    - Link to `docs/openapi.yaml` and `docs/curl_examples.sh`
    - _Requirements: 10.4_

- [x] 13. Final checkpoint — full system verification
  - Clean environment: `docker-compose down -v && docker system prune -f`
  - Full cold start: `docker-compose up --wait`
  - Assert all services healthy within 60 seconds
  - Run full test suite: `pytest -v --hypothesis-seed=42` (all unit, property, and integration tests)
  - Run benchmark: `python benchmark/run.py --api-url http://localhost:8000 --jobs 200`
  - Assert benchmark completes with `dropped_jobs == 0` and exit code 0
  - Verify all 10 property-based tests pass with minimum 100 iterations each
  - _Requirements: 6.1, 7.9_

## Notes

- Tasks marked with `*` are optional and can be skipped for faster MVP
- Each task references specific requirements for traceability
- Property-based tests use Hypothesis with minimum 100 iterations per property (`@settings(max_examples=100)`)
- The MockQPUServer is stateless and can be restarted without loss
- docker-compose health checks ensure proper startup ordering
- The benchmark harness is fully async and fires all 200 jobs simultaneously before polling
- Idempotency ensures safe retries of the benchmark run
- All property tests validate correctness properties from the design document

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1"] },
    { "id": 1, "tasks": ["2.1", "4.1", "5.1", "6.1"] },
    { "id": 2, "tasks": ["2.2", "3.1", "4.2", "5.2", "6.2"] },
    { "id": 3, "tasks": ["3.2", "5.3", "6.3"] },
    { "id": 4, "tasks": ["3.3"] },
    { "id": 5, "tasks": ["3.4"] },
    { "id": 6, "tasks": ["3.5", "3.6", "3.7", "7.1"] },
    { "id": 7, "tasks": ["7.2"] },
    { "id": 8, "tasks": ["7.3", "8.1"] },
    { "id": 9, "tasks": ["8.2"] },
    { "id": 10, "tasks": ["8.3", "8.4", "8.5", "8.6"] },
    { "id": 11, "tasks": ["9"] },
    { "id": 12, "tasks": ["10.1"] },
    { "id": 13, "tasks": ["10.2", "11.1"] },
    { "id": 14, "tasks": ["11.2", "12.1"] },
    { "id": 15, "tasks": ["12.2"] },
    { "id": 16, "tasks": ["13"] }
  ]
}
```
