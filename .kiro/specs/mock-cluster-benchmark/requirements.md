# Requirements Document

## Introduction

The Mock Cluster Benchmark feature provides a fully self-contained local test environment for the Quantum Hardware Access Gateway. It comprises three mock HTTP QPU services with tunable fault injection, an async benchmark harness that fires 200 concurrent mixed-priority jobs, a docker-compose stack that brings the entire system up with a single command, and API documentation with curl examples. The feature enables developers and QA engineers to validate the scheduling, load balancing, circuit-breaker, and retry subsystems against realistic hardware failure patterns without requiring access to physical QPU hardware.

## Glossary

- **Mock_QPU**: A lightweight HTTP service that simulates a physical QPU node by accepting circuit payloads, applying configurable latency and error injection, and returning synthetic measurement outcomes.
- **Benchmark_Harness**: An asyncio-based Python script that submits concurrent jobs to the Gateway and collects scheduling metrics.
- **Gateway**: The Quantum Hardware Access Gateway API (FastAPI or Go) running in the Control Plane.
- **Dispatcher**: The background worker process in the Execution Plane that dequeues jobs from Redis and dispatches them to QPU nodes.
- **qpu-fast**: The Mock_QPU instance configured with 8-qubit capacity, `max_concurrency=2`, ~150 ms latency, and 1% HTTP 503 error rate.
- **qpu-large**: The Mock_QPU instance configured with 32-qubit capacity, `max_concurrency=1`, ~800 ms latency, and 2% HTTP 503 error rate.
- **qpu-flaky**: The Mock_QPU instance configured with 16-qubit capacity, `max_concurrency=2`, ~300 ms latency, and 30% HTTP 503 error rate (simulating hardware recalibration).
- **Composite_Score**: The Redis ZSET score encoding effective priority and enqueue timestamp: `(1000 − effective_priority) × 10¹³ + enqueue_timestamp_ms`.
- **Effective_Priority**: `user.tier_weight + job.base_priority + sjf_bonus`.
- **SJF_Bonus**: The Shortest-Job-First priority bonus awarded to low-shot or calibration-class jobs.
- **Circuit_Breaker**: Per-node fault-detection state machine stored in `qpu:node:{id}:cb`, with states `CLOSED`, `OPEN`, and `HALF_OPEN`.
- **Lease**: A 30-second visibility window recorded in `qpu:processing` during which a Dispatcher holds exclusive ownership of a job.
- **DLQ**: Dead Letter Queue — the destination for jobs that exhaust all retry attempts.
- **EWMA**: Exponentially Weighted Moving Average of observed round-trip latency per QPU node, updated with α = 0.2.
- **Idempotency_Key**: A client-supplied header value used to deduplicate mutating requests within a 24-hour window via `idempotency:{key}` in Redis.
- **tier_weight**: The fixed integer priority weight stored on `users.tier_weight` at account creation (ADMIN=100, RESEARCHER=50, STANDARD=10).

---

## Requirements

### Requirement 1: Mock QPU Service — Configurable Behaviour

**User Story:** As a developer, I want each mock QPU service to be fully configurable via environment variables, so that I can tune latency, qubit capacity, concurrency limits, and error rates without rebuilding the container image.

#### Acceptance Criteria

1. THE Mock_QPU SHALL read its operational parameters from the following environment variables at startup: `QUBIT_CAPACITY` (integer, qubit count), `MAX_CONCURRENCY` (integer, maximum simultaneous in-flight requests), `LATENCY_MS` (integer, mean simulated processing latency in milliseconds), and `ERROR_RATE` (float in [0.0, 1.0], probability of returning HTTP 503 on any given request).
2. WHEN the `QUBIT_CAPACITY`, `MAX_CONCURRENCY`, `LATENCY_MS`, or `ERROR_RATE` environment variable is absent at startup, THEN THE Mock_QPU SHALL exit with a non-zero status code and log a descriptive error naming the missing variable.
3. THE Mock_QPU SHALL expose a `POST /execute` endpoint that accepts a JSONB-compatible request body matching the `payload` field schema defined in the `jobs` PostgreSQL table (circuit, Ising Hamiltonian, or QUBO matrix formats).
4. WHEN a valid `POST /execute` request is received, THE Mock_QPU SHALL wait for `LATENCY_MS` milliseconds (±10% jitter) before responding, simulating hardware processing time.
5. WHEN a valid `POST /execute` request is received and the probabilistic error condition is not triggered, THE Mock_QPU SHALL return HTTP 200 with a JSON body containing simulated measurement outcomes (a `counts` map of bitstring keys to integer occurrence values and a `shots` integer).
6. WHEN a `POST /execute` request is received and a uniform random sample in [0.0, 1.0) is less than `ERROR_RATE`, THEN THE Mock_QPU SHALL return HTTP 503 with a JSON error body `{"error": "service_unavailable", "reason": "simulated_fault"}` without waiting for `LATENCY_MS`.
7. THE Mock_QPU SHALL be stateless — it SHALL NOT persist any job state to disk or external storage between requests.
8. WHEN the Mock_QPU container is restarted, THE Mock_QPU SHALL become ready to accept requests within 5 seconds of the container reaching a running state, with no manual intervention required.

---

### Requirement 2: Mock QPU Service — Concurrency Enforcement

**User Story:** As a developer, I want each mock QPU service to enforce its `MAX_CONCURRENCY` limit, so that I can verify the Gateway's capability-filtering and load-balancing logic under realistic hardware capacity constraints.

#### Acceptance Criteria

1. THE Mock_QPU SHALL maintain an atomic in-process counter of currently in-flight `POST /execute` requests.
2. WHEN a `POST /execute` request arrives and the in-flight counter equals `MAX_CONCURRENCY`, THEN THE Mock_QPU SHALL return HTTP 503 with a JSON error body `{"error": "service_unavailable", "reason": "concurrency_limit_exceeded"}` immediately, without incrementing the counter or simulating latency.
3. WHEN a `POST /execute` request arrives and the in-flight counter is less than `MAX_CONCURRENCY`, THE Mock_QPU SHALL increment the counter before beginning latency simulation and decrement it after sending the response, regardless of whether the response is a success or a probabilistic error.
4. THE concurrency enforcement check in Requirement 2 Criterion 2 SHALL be evaluated before the probabilistic error check in Requirement 1 Criterion 6, so that the concurrency limit takes precedence.

---

### Requirement 3: Mock QPU Cluster — Predefined Node Profiles

**User Story:** As a developer, I want three named mock QPU instances with distinct hardware profiles, so that I can exercise the Gateway's capability-aware routing across nodes with different qubit counts, latencies, and reliability characteristics.

#### Acceptance Criteria

1. THE docker-compose stack SHALL include a `qpu-fast` service running the Mock_QPU with `QUBIT_CAPACITY=8`, `MAX_CONCURRENCY=2`, `LATENCY_MS=150`, and `ERROR_RATE=0.01`.
2. THE docker-compose stack SHALL include a `qpu-large` service running the Mock_QPU with `QUBIT_CAPACITY=32`, `MAX_CONCURRENCY=1`, `LATENCY_MS=800`, and `ERROR_RATE=0.02`.
3. THE docker-compose stack SHALL include a `qpu-flaky` service running the Mock_QPU with `QUBIT_CAPACITY=16`, `MAX_CONCURRENCY=2`, `LATENCY_MS=300`, and `ERROR_RATE=0.30`.
4. THE Gateway's `qpu_nodes` PostgreSQL table SHALL be seeded at startup with one row per mock QPU service, using `id` values `qpu-fast`, `qpu-large`, and `qpu-flaky` respectively, with `max_qubits`, `max_concurrency`, and `weight` values matching the profiles above.
5. WHEN the docker-compose stack starts, THE Gateway's seed script SHALL insert the `qpu_nodes` rows using `INSERT … ON CONFLICT DO NOTHING` so that repeated restarts do not cause duplicate key errors.

---

### Requirement 4: Async Benchmark Harness — Job Submission

**User Story:** As a QA engineer, I want the benchmark harness to submit exactly 200 concurrent jobs with realistic diversity of user tiers, qubit requirements, priorities, and shot counts, so that I can observe the full scheduling and routing logic under load.

#### Acceptance Criteria

1. THE Benchmark_Harness SHALL submit exactly 200 jobs concurrently using Python asyncio, with all 200 HTTP requests in-flight simultaneously before any result is awaited.
2. THE Benchmark_Harness SHALL distribute jobs across three user tier accounts — one ADMIN account (`tier_weight=100`), one RESEARCHER account (`tier_weight=50`), and one STANDARD account (`tier_weight=10`) — created in the Gateway before the benchmark run.
3. THE Benchmark_Harness SHALL assign `required_qubits` values such that at least 20% of jobs require ≤8 qubits (eligible for qpu-fast, qpu-large, and qpu-flaky), at least 20% require 9–16 qubits (eligible for qpu-large and qpu-flaky only), and at least 20% require 17–32 qubits (eligible for qpu-large only).
4. THE Benchmark_Harness SHALL assign `base_priority` values drawn from the full range 1–100 across the 200 jobs, ensuring that at least 10 jobs carry `base_priority` ≥ 90 and at least 10 jobs carry `base_priority` ≤ 10.
5. THE Benchmark_Harness SHALL assign `shots` values such that at least 20 jobs have `shots` below the SJF_Bonus threshold defined in the Dispatcher configuration, making those jobs eligible for the SJF_Bonus.
6. WHEN the Benchmark_Harness creates the three user accounts, THE Benchmark_Harness SHALL set `max_concurrent_jobs` to a value high enough that no user's concurrency cap is the binding constraint during the benchmark run, isolating the queue scheduling logic as the variable under test.

---

### Requirement 5: Async Benchmark Harness — Metrics Collection

**User Story:** As a QA engineer, I want the benchmark harness to collect and report scheduling metrics after all jobs complete, so that I can verify the correctness and fairness of the scheduling system.

#### Acceptance Criteria

1. THE Benchmark_Harness SHALL record, for each submitted job, the timestamp at which the job submission request was sent (`submit_time`) and the value of `jobs.started_at` returned by the Gateway after the job reaches `RUNNING` status.
2. WHEN all 200 jobs have reached a terminal status (`COMPLETED` or `FAILED`), THE Benchmark_Harness SHALL compute and print the p50 and p95 queue wait time, defined as `started_at − submit_time` in milliseconds.
3. WHEN all 200 jobs have reached a terminal status, THE Benchmark_Harness SHALL print the per-node job distribution: for each QPU node (`qpu-fast`, `qpu-large`, `qpu-flaky`), the count of jobs assigned to that node and its percentage of the total 200 jobs.
4. WHEN all 200 jobs have reached a terminal status, THE Benchmark_Harness SHALL assert that the count of jobs in a non-terminal status equals zero, and SHALL print a PASS or FAIL verdict labelled "Zero Dropped Jobs".
5. WHEN all 200 jobs have reached a terminal status, THE Benchmark_Harness SHALL print the count of Circuit_Breaker OPEN transitions observed on `qpu-flaky` during the benchmark run, sourced from the Gateway's circuit breaker state logs or the `qpu:node:qpu-flaky:cb` Redis hash history.
6. WHEN all 200 jobs have reached a terminal status, THE Benchmark_Harness SHALL print a histogram of `jobs.retry_count` values (buckets: 0, 1, 2, 3) showing the count of jobs in each retry bucket.
7. THE Benchmark_Harness SHALL poll job status via `GET /v1/jobs/{job_id}` at a configurable interval (default 500 ms) until each job reaches a terminal status or a configurable timeout (default 300 seconds) elapses.
8. IF a job has not reached a terminal status within the configured polling timeout, THEN THE Benchmark_Harness SHALL mark that job as "timed out", include it in the dropped-job count, and log the job ID and its last known status.

---

### Requirement 6: Async Benchmark Harness — Correctness Under Fault Injection

**User Story:** As a QA engineer, I want the benchmark to pass the zero-dropped-jobs assertion even when qpu-flaky is triggering circuit breaker trips, so that I can confirm the retry and circuit-breaker recovery logic is correct end-to-end.

#### Acceptance Criteria

1. WHEN the Benchmark_Harness run completes and qpu-flaky has triggered at least one Circuit_Breaker OPEN transition, THE Benchmark_Harness SHALL still report zero dropped jobs (all 200 jobs reach `COMPLETED` or `FAILED`).
2. WHEN a job assigned to qpu-flaky fails due to a 503 response and `jobs.retry_count` is less than 3, THE Dispatcher SHALL requeue the job in `qpu:queue:ready` with backoff calculated as `2^retry_count` seconds plus random jitter in milliseconds, incrementing `jobs.retry_count` in PostgreSQL.
3. WHEN a job has exhausted 3 retry attempts (i.e., `jobs.retry_count` equals 3) and the last attempt returns a transient failure, THE Dispatcher SHALL set `jobs.status` to `FAILED` in PostgreSQL and remove the job from all Redis queue ZSETs.
4. WHEN a job receives a 4xx response from a Mock_QPU (indicating a non-retriable error such as a malformed payload), THE Dispatcher SHALL set `jobs.status` to `FAILED` immediately without incrementing `jobs.retry_count` or requeuing.
5. WHEN qpu-flaky's Circuit_Breaker transitions to `OPEN` after 3 consecutive 503 responses, THE Dispatcher SHALL exclude qpu-flaky from routing for all subsequent jobs until the Circuit_Breaker transitions to `HALF_OPEN` after the 15-second reset window elapses.

---

### Requirement 7: docker-compose Deployment

**User Story:** As a developer, I want a single `docker-compose up` command to bring the entire stack online and ready to accept requests, so that I can reproduce the benchmark environment on any machine with Docker installed.

#### Acceptance Criteria

1. THE docker-compose.yml file SHALL declare the following services: `postgres`, `redis`, `api`, `dispatcher`, `qpu-fast`, `qpu-large`, and `qpu-flaky`.
2. THE `api` service SHALL declare `depends_on` entries for `postgres` and `redis` with `condition: service_healthy`.
3. THE `dispatcher` service SHALL declare `depends_on` entries for `postgres`, `redis`, `qpu-fast`, `qpu-large`, and `qpu-flaky` with `condition: service_healthy` for `postgres` and `redis`, and `condition: service_started` for the three Mock_QPU services.
4. THE `postgres` service SHALL include a health check that executes `pg_isready -U ${POSTGRES_USER}` and SHALL report healthy only after the check succeeds.
5. THE `redis` service SHALL include a health check that executes `redis-cli ping` and SHALL report healthy only after the check returns `PONG`.
6. THE docker-compose.yml SHALL define a named volume `postgres_data` and mount it into the `postgres` container at the standard PostgreSQL data directory, ensuring job and node data persists across container restarts.
7. THE docker-compose.yml SHALL inject all configurable parameters for each Mock_QPU service (`QUBIT_CAPACITY`, `MAX_CONCURRENCY`, `LATENCY_MS`, `ERROR_RATE`) via the `environment` section, using the values defined in Requirement 3.
8. THE docker-compose.yml SHALL inject all required environment variables for the `api` and `dispatcher` services (database connection string, Redis URL, JWT secret) via an `.env` file reference or inline `environment` entries.
9. WHEN `docker-compose up` is executed in the repository root with Docker and Docker Compose installed, THE stack SHALL reach a fully operational state — with all health checks passing and the `api` service accepting HTTP requests on its published port — within 60 seconds on a standard developer workstation.

---

### Requirement 8: API Documentation — OpenAPI Specification

**User Story:** As an API consumer, I want a complete OpenAPI specification for the Gateway, so that I can understand all endpoints, request schemas, response schemas, and error codes without reading source code.

#### Acceptance Criteria

1. THE API documentation SHALL include an OpenAPI 3.0 (or later) specification file covering the `POST /v1/jobs` and `GET /v1/jobs/{job_id}` endpoints.
2. THE `POST /v1/jobs` request schema SHALL document all user-supplied fields: `payload` (JSONB object), `base_priority` (integer 1–100, default 10), `required_qubits` (integer, default 4), `shots` (integer, default 1000), `estimated_duration_ms` (integer, default 500), and `scheduled_for` (ISO 8601 timestamp string, nullable).
3. THE `POST /v1/jobs` request schema SHALL document the required `Idempotency-Key` header and the authentication header (`Authorization: Bearer <jwt>` or `X-API-Key: <key>`).
4. THE `GET /v1/jobs/{job_id}` response schema SHALL document all fields from the `jobs` PostgreSQL table: `id`, `user_id`, `assigned_node_id`, `status`, `base_priority`, `required_qubits`, `shots`, `estimated_duration_ms`, `payload`, `result`, `error_message`, `retry_count`, `scheduled_for`, `queued_at`, `started_at`, `completed_at`.
5. THE `GET /v1/jobs/{job_id}` response schema SHALL enumerate all valid `status` values: `QUEUED`, `DELAYED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`.
6. THE API documentation SHALL include response schema definitions for the following HTTP error codes: 401 (missing or invalid credentials), 403 (insufficient role permissions), 422 (request body validation failure), 429 (rate limit or daily shot quota exceeded), and 503 (all eligible QPU nodes unavailable).

---

### Requirement 9: API Documentation — curl Examples

**User Story:** As a developer new to the Gateway, I want ready-to-run curl examples for every major use case, so that I can verify my environment is working and understand the API protocol without writing client code.

#### Acceptance Criteria

1. THE documentation SHALL include a curl example for submitting a job as an ADMIN user, a RESEARCHER user, and a STANDARD user, each using a different `base_priority` value that reflects the tier's scheduling weight.
2. THE documentation SHALL include a curl example for polling job status via `GET /v1/jobs/{job_id}` and annotate the expected `status` field values at each lifecycle stage (`QUEUED`, `RUNNING`, `COMPLETED`).
3. THE documentation SHALL include a curl example demonstrating the `Idempotency-Key` header on `POST /v1/jobs` and explain that repeating the request with the same key within 24 hours returns the original `202 Accepted` response without re-submitting the job.
4. THE documentation SHALL include a curl example for submitting a delayed job by supplying a `scheduled_for` field set to a future ISO 8601 timestamp, with an annotation that the returned `status` will be `DELAYED` until the scheduled time is reached.
5. THE documentation SHALL include a curl example for submitting a high-qubit job with `required_qubits=24`, annotating that the Gateway will route this job exclusively to `qpu-large` because qpu-fast (8 qubits) and qpu-flaky (16 qubits) cannot satisfy the requirement.
6. THE documentation SHALL include example JSON response bodies for each HTTP error code listed in Requirement 8 Criterion 6.

---

### Requirement 10: README and Quick-Start Guide

**User Story:** As a developer setting up the project for the first time, I want a README with prerequisites, quick-start instructions, and the benchmark run command, so that I can go from a clean checkout to a running benchmark in under 10 minutes.

#### Acceptance Criteria

1. THE README SHALL list all prerequisites with minimum versions: Docker, Docker Compose, Python (for the Benchmark_Harness), and any required Python packages (e.g., `aiohttp`, `asyncio`).
2. THE README SHALL provide a numbered quick-start section with the following steps in order: clone the repository, copy the example `.env` file, run `docker-compose up`, verify the stack is healthy, and confirm the Gateway is accepting requests via a sample `curl` command.
3. THE README SHALL include the exact command to execute the Benchmark_Harness against the running docker-compose stack, including any required environment variable overrides such as the Gateway base URL and authentication credentials.
4. THE README SHALL describe the expected benchmark output format, including the five reported metrics (p50/p95 queue wait, per-node distribution, zero-dropped-jobs verdict, circuit breaker trip count, retry histogram) so that a reader can interpret results without reading the harness source code.
5. WHEN the README documents the benchmark run command, THE README SHALL note that the benchmark requires all three user accounts (ADMIN, RESEARCHER, STANDARD) to be pre-created in the Gateway, and SHALL provide the creation commands or reference a seed script.
