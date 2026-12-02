# Design Document: Mock Cluster Benchmark

## Overview

The Mock Cluster Benchmark feature delivers a fully self-contained local test environment for the Quantum Hardware Access Gateway. It has four moving parts:

1. **MockQPUServer** — a FastAPI service that simulates physical QPU hardware with configurable latency, qubit capacity, concurrency limits, and fault injection.
2. **BenchmarkHarness** — an asyncio Python script that seeds users, fires 200 concurrent jobs, polls for completion, and computes scheduling metrics.
3. **docker-compose stack** — a single-command environment that wires together PostgreSQL, Redis, the API Gateway, the Dispatcher worker, and three MockQPU instances.
4. **API documentation** — an OpenAPI 3.1 spec and curl examples covering every Gateway endpoint and error code.

The design directly implements the scheduling, load-balancing, circuit-breaker, and retry rules defined in the workspace steering documents (scheduling, data-schema, architecture). No new data schemas are introduced beyond what those documents specify.

---

## Architecture

### Component Diagram

```mermaid
graph TB
    subgraph "Developer Machine"
        BH["BenchmarkHarness<br/>(asyncio Python)"]
    end

    subgraph "docker-compose stack"
        subgraph "Control Plane"
            API["api<br/>(FastAPI / Go Gateway)"]
        end

        subgraph "Execution Plane"
            DISP["dispatcher<br/>(background worker)"]
        end

        subgraph "Data Stores"
            PG["postgres:16<br/>(PostgreSQL)"]
            RD["redis:7<br/>(Redis)"]
        end

        subgraph "Mock QPU Cluster"
            QF["qpu-fast<br/>(8q, 2 conc, 150ms, 1% err)"]
            QL["qpu-large<br/>(32q, 1 conc, 800ms, 2% err)"]
            QK["qpu-flaky<br/>(16q, 2 conc, 300ms, 30% err)"]
        end
    end

    BH -->|"POST /v1/jobs\nGET /v1/jobs/:id"| API
    API -->|"INSERT jobs"| PG
    API -->|"ZADD qpu:queue:ready"| RD
    API -->|"SETNX idempotency:{key}"| RD
    DISP -->|"EVAL lua dequeue"| RD
    DISP -->|"UPDATE jobs"| PG
    DISP -->|"POST /execute"| QF
    DISP -->|"POST /execute"| QL
    DISP -->|"POST /execute"| QK
    DISP -->|"HSET qpu:node:{id}:cb"| RD
```

### Sequence Diagram — Successful Job

```mermaid
sequenceDiagram
    participant BH as BenchmarkHarness
    participant API as api (Gateway)
    participant PG as PostgreSQL
    participant RD as Redis
    participant DISP as Dispatcher
    participant QF as qpu-fast (MockQPU)

    BH->>API: POST /v1/jobs {payload, base_priority, required_qubits, shots}
    API->>RD: SETNX idempotency:{key}
    RD-->>API: OK (new key)
    API->>PG: INSERT INTO jobs (status=QUEUED)
    API->>RD: ZADD qpu:queue:ready score job_id
    API-->>BH: 202 Accepted {job_id}

    Note over DISP: dispatch loop iteration
    DISP->>RD: EVAL lua_dequeue_script(node_id=qpu-fast)
    Note over RD: ZPOPMIN ready → INCR inflight → INCR ratelimit → ZADD processing
    RD-->>DISP: job_id
    DISP->>PG: UPDATE jobs SET status=RUNNING, assigned_node_id=qpu-fast, started_at=NOW()
    DISP->>QF: POST /execute {payload}
    QF-->>DISP: 200 {counts, shots, execution_time_ms}
    DISP->>PG: UPDATE jobs SET status=COMPLETED, result={...}, completed_at=NOW()
    DISP->>RD: DECR qpu:node:qpu-fast:inflight
    DISP->>RD: DECR ratelimit:{user_id}
    DISP->>RD: ZREM qpu:processing job_id
    DISP->>RD: HSET qpu:node:qpu-fast:cb ewma_latency_ms <updated>

    BH->>API: GET /v1/jobs/{job_id}
    API->>PG: SELECT * FROM jobs WHERE id=job_id
    API-->>BH: 200 {status: COMPLETED, result: {...}}
```

### Sequence Diagram — qpu-flaky Circuit Breaker Trip and Recovery

```mermaid
sequenceDiagram
    participant DISP as Dispatcher
    participant RD as Redis
    participant QK as qpu-flaky (MockQPU)
    participant QF as qpu-fast (MockQPU)

    Note over DISP,QK: Three consecutive 503s trigger CB OPEN
    DISP->>QK: POST /execute
    QK-->>DISP: 503 simulated_fault
    DISP->>RD: HSET qpu:node:qpu-flaky:cb failure_count=1

    DISP->>QK: POST /execute (retry, backoff 1s)
    QK-->>DISP: 503 simulated_fault
    DISP->>RD: HSET qpu:node:qpu-flaky:cb failure_count=2

    DISP->>QK: POST /execute (retry, backoff 2s)
    QK-->>DISP: 503 simulated_fault
    DISP->>RD: HSET qpu:node:qpu-flaky:cb state=OPEN, failure_count=3, reset_at=now+15000ms

    Note over DISP: Capability filter excludes qpu-flaky (CB=OPEN)
    DISP->>QF: POST /execute (routed to qpu-fast instead)
    QF-->>DISP: 200 success

    Note over DISP: 15 seconds elapse → reset_at reached
    DISP->>RD: HGET qpu:node:qpu-flaky:cb reset_at
    Note over DISP: now >= reset_at → transition to HALF_OPEN
    DISP->>RD: HSET qpu:node:qpu-flaky:cb state=HALF_OPEN
    DISP->>QK: POST /execute (single probe)
    QK-->>DISP: 200 success (error rate didn't fire)
    DISP->>RD: HSET qpu:node:qpu-flaky:cb state=CLOSED, failure_count=0
    Note over DISP: qpu-flaky re-enters routing pool
```

### Sequence Diagram — Benchmark Run

```mermaid
sequenceDiagram
    participant BH as BenchmarkHarness
    participant API as api (Gateway)
    participant PG as PostgreSQL
    participant RD as Redis

    BH->>BH: generate_job_mix(n=200) → List[JobSpec]
    BH->>API: seed_users() — create ADMIN, RESEARCHER, STANDARD accounts
    API-->>BH: {admin_key, researcher_key, standard_key}

    Note over BH: Fire all 200 jobs simultaneously
    loop 200 concurrent asyncio tasks
        BH->>API: POST /v1/jobs (with appropriate API key)
        API-->>BH: 202 Accepted {job_id}
    end
    BH->>BH: store List[job_id] with submit_time timestamps

    Note over BH: Poll until all terminal or timeout
    loop until all_terminal or elapsed > 300s
        BH->>API: GET /v1/jobs/{job_id} (per pending job, 500ms interval)
        API-->>BH: {status, started_at, assigned_node_id, retry_count}
    end

    BH->>PG: SELECT id, assigned_node_id, started_at, retry_count FROM jobs WHERE id IN (...)
    BH->>RD: HGETALL qpu:node:qpu-flaky:cb (cb_trip_count from history)

    BH->>BH: collect_metrics(jobs) → MetricsReport
    BH->>BH: assert_invariants(report)
    BH->>BH: print report
```

---

## Components and Interfaces

### MockQPUServer

**Location:** `./mock_qpu/`

The MockQPUServer is a single-file FastAPI application. It reads all configuration from environment variables at startup and validates them before the server enters its listen loop.

#### `MockConfig` (Pydantic settings)

```python
class MockConfig(BaseSettings):
    qubit_capacity: int   = Field(..., env="QUBIT_CAPACITY")
    max_concurrency: int  = Field(..., env="MAX_CONCURRENCY")
    latency_ms: int       = Field(..., env="LATENCY_MS")
    error_rate: float     = Field(..., env="ERROR_RATE", ge=0.0, le=1.0)
```

Pydantic raises a `ValidationError` on missing or invalid values; the startup hook catches this, logs the missing field names, and calls `sys.exit(1)`.

#### Concurrency Enforcement

An `asyncio.Semaphore(max_concurrency)` guards the `/execute` handler. The semaphore is checked with `acquire(blocking=False)`:

- If acquire fails (semaphore exhausted): return `503` with `{"error": "service_unavailable", "reason": "concurrency_limit_exceeded"}` immediately, before any latency simulation.
- If acquire succeeds: proceed to the probabilistic error check, then latency simulation, then synthesize and return the response; release the semaphore in a `finally` block.

This ordering ensures Requirement 2 Criterion 4 — the concurrency check always precedes the error-rate check.

#### `/execute` Endpoint

```
POST /execute
Content-Type: application/json

Request body: matches jobs.payload schema (circuit / Ising Hamiltonian / QUBO matrix)

Success response (HTTP 200):
{
  "job_id": "<uuid echoed from request if present>",
  "node_id": "<NODE_ID env var>",
  "measurement_outcomes": [<list of integer shot results>],
  "shots": <int>,
  "execution_time_ms": <float>
}

Error response (HTTP 503):
{"error": "service_unavailable", "reason": "simulated_fault" | "concurrency_limit_exceeded"}
```

#### Latency Simulation

```python
jitter_ms = latency_ms * 0.1 * (2 * random.random() - 1)   # ±10%
await asyncio.sleep((latency_ms + jitter_ms) / 1000.0)
```

#### Probabilistic Error Injection

```python
if random.random() < error_rate:
    return JSONResponse(status_code=503, content={"error": "service_unavailable", "reason": "simulated_fault"})
```

This check runs after the concurrency gate is passed.

#### Health Endpoint

```
GET /health → 200 {"status": "ok", "qubit_capacity": N, "max_concurrency": M}
```

Used by docker-compose health checks and the dispatcher's startup probe.

---

### BenchmarkHarness

**Location:** `./benchmark/harness.py`

#### `JobSpec` (dataclass)

```python
@dataclass
class JobSpec:
    user_role: str           # "ADMIN" | "RESEARCHER" | "STANDARD"
    base_priority: int       # 1–100
    required_qubits: int
    shots: int
    estimated_duration_ms: int
    payload: dict
```

#### `generate_job_mix(n: int = 200) -> list[JobSpec]`

Produces a deterministically seeded but statistically diverse job list:

- **Qubit buckets**: allocate `ceil(n * 0.20)` slots each to ≤8q, 9–16q, and 17–32q; fill remaining slots proportionally. Within each bucket, pick `required_qubits` uniformly at random in the bucket range.
- **Priority tails**: reserve 10 slots for `base_priority ∈ [90, 100]` and 10 slots for `base_priority ∈ [1, 10]`; fill the rest uniformly from `[11, 89]`.
- **SJF-eligible jobs**: mark at least 20 jobs with `shots < SJF_SHOT_THRESHOLD` (read from `config.SJF_SHOT_THRESHOLD`, default 100). The remaining jobs use `shots ∈ [100, 8192]`.
- **User assignment**: cycle through `[ADMIN, RESEARCHER, STANDARD]` across the 200 jobs so each tier gets ~67 jobs.

#### `seed_users(pg_conn) -> dict[str, str]`

Creates one user per RBAC tier (or returns existing users on conflict) and mints one API key per user. Sets `max_concurrent_jobs = 300` so the concurrency cap is never the binding constraint. Returns `{"ADMIN": api_key, "RESEARCHER": api_key, "STANDARD": api_key}`.

#### `run_benchmark(api_base_url: str) -> BenchmarkResult`

```python
async def run_benchmark(api_base_url: str) -> BenchmarkResult:
    job_specs = generate_job_mix(200)
    api_keys = await seed_users(...)
    
    # Fire all 200 requests concurrently
    tasks = [submit_job(spec, api_keys[spec.user_role]) for spec in job_specs]
    submissions = await asyncio.gather(*tasks)   # all 200 in-flight simultaneously
    
    # Poll until terminal or timeout
    records = await poll_until_terminal(submissions, timeout=POLL_TIMEOUT_S, interval=POLL_INTERVAL_S)
    
    return collect_metrics(records)
```

#### `JobRecord` (dataclass)

```python
@dataclass
class JobRecord:
    job_id: str
    submit_time: datetime
    status: str                        # terminal status
    started_at: datetime | None
    completed_at: datetime | None
    assigned_node_id: str | None
    retry_count: int
    timed_out: bool = False
```

#### `collect_metrics(jobs: list[JobRecord]) -> MetricsReport`

```python
def collect_metrics(jobs: list[JobRecord]) -> MetricsReport:
    wait_times = [(j.started_at - j.submit_time).total_seconds() * 1000
                  for j in jobs if j.started_at]
    p50 = statistics.quantiles(wait_times, n=100)[49]
    p95 = statistics.quantiles(wait_times, n=100)[94]

    node_dist = Counter(j.assigned_node_id for j in jobs if j.assigned_node_id)
    retry_hist = Counter(j.retry_count for j in jobs)
    dropped = sum(1 for j in jobs if j.timed_out or j.status not in {"COMPLETED", "FAILED"})
    cb_trips = fetch_cb_trip_count(redis_client, "qpu-flaky")

    return MetricsReport(
        p50_wait_ms=p50,
        p95_wait_ms=p95,
        node_distribution=dict(node_dist),
        dropped_jobs=dropped,
        cb_trip_count=cb_trips,
        retry_histogram=dict(retry_hist),
    )
```

#### `MetricsReport` (dataclass)

| Field | Type | Description |
|---|---|---|
| `p50_wait_ms` | `float` | 50th percentile queue wait time (`started_at − submit_time`) |
| `p95_wait_ms` | `float` | 95th percentile queue wait time |
| `node_distribution` | `dict[str, int]` | Job counts per QPU node ID |
| `dropped_jobs` | `int` | Jobs that did not reach terminal status (timed out) |
| `cb_trip_count` | `int` | Number of times qpu-flaky's CB transitioned to OPEN |
| `retry_histogram` | `dict[int, int]` | Count of jobs with each `retry_count` value (0–3) |

#### `assert_invariants(report: MetricsReport)`

```python
def assert_invariants(report: MetricsReport, total: int = 200):
    assert report.dropped_jobs == 0, f"FAIL: Zero Dropped Jobs — {report.dropped_jobs} dropped"
    assert sum(report.node_distribution.values()) == total, \
        f"FAIL: node_distribution sums to {sum(report.node_distribution.values())}, expected {total}"
    assert report.p50_wait_ms <= report.p95_wait_ms, \
        f"FAIL: p50 ({report.p50_wait_ms:.1f}ms) > p95 ({report.p95_wait_ms:.1f}ms)"
    if P95_WAIT_THRESHOLD_MS is not None:
        assert report.p95_wait_ms < P95_WAIT_THRESHOLD_MS, \
            f"FAIL: p95 {report.p95_wait_ms:.1f}ms exceeds threshold {P95_WAIT_THRESHOLD_MS}ms"
```

---

## Data Models

### MockQPU Request/Response Schemas

The MockQPU `/execute` endpoint reuses the `jobs.payload` JSONB structure already defined in the data-schema steering document. No new tables are needed. The success response body is:

```json
{
  "job_id": "string | null",
  "node_id": "string",
  "measurement_outcomes": [0, 1, 0, 1, ...],
  "shots": 1024,
  "execution_time_ms": 148.3
}
```

`measurement_outcomes` is a list of `shots` integers in `{0, 1}` representing a simplified single-qubit measurement register. For multi-qubit circuits the list is flattened bitstrings encoded as integers.

### OpenAPI Schemas (components/schemas)

**`JobSubmitRequest`**
```yaml
type: object
required: [payload]
properties:
  payload:
    type: object
    description: Circuit, Ising Hamiltonian, or QUBO matrix
  base_priority:
    type: integer
    minimum: 1
    maximum: 100
    default: 10
  required_qubits:
    type: integer
    minimum: 1
    default: 4
  shots:
    type: integer
    minimum: 1
    default: 1000
  estimated_duration_ms:
    type: integer
    minimum: 1
    default: 500
  scheduled_for:
    type: string
    format: date-time
    nullable: true
```

**`JobSubmitResponse`**
```yaml
type: object
properties:
  job_id:
    type: string
    format: uuid
  status:
    type: string
    enum: [QUEUED, DELAYED]
```

**`JobStatusResponse`** — mirrors all columns of the `jobs` PostgreSQL table, with `status` as an enum of all six values: `QUEUED`, `DELAYED`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLED`.

**`ErrorResponse`**
```yaml
type: object
properties:
  error:
    type: string
  message:
    type: string
  details:
    type: object
    nullable: true
```

Error codes covered: 401, 403, 422, 429, 503.

---

## docker-compose Stack

### Service Graph

```mermaid
graph TD
    PG["postgres:16"]
    RD["redis:7"]
    API["api<br/>(Gateway)"]
    DISP["dispatcher"]
    QF["qpu-fast"]
    QL["qpu-large"]
    QK["qpu-flaky"]

    API -->|"service_healthy"| PG
    API -->|"service_healthy"| RD
    DISP -->|"service_healthy"| PG
    DISP -->|"service_healthy"| RD
    DISP -->|"service_started"| QF
    DISP -->|"service_started"| QL
    DISP -->|"service_started"| QK
```

### Key docker-compose.yml Structure

```yaml
version: "3.9"

services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      POSTGRES_DB: ${POSTGRES_DB}
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./db/init.sql:/docker-entrypoint-initdb.d/init.sql:ro
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "${POSTGRES_USER}"]
      interval: 5s
      timeout: 3s
      retries: 10

  redis:
    image: redis:7
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 10

  api:
    build: ./api
    env_file: .env
    ports:
      - "8000:8000"
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy

  dispatcher:
    build: ./dispatcher
    env_file: .env
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
      qpu-fast:
        condition: service_started
      qpu-large:
        condition: service_started
      qpu-flaky:
        condition: service_started

  qpu-fast:
    build: ./mock_qpu
    environment:
      QUBIT_CAPACITY: 8
      MAX_CONCURRENCY: 2
      LATENCY_MS: 150
      ERROR_RATE: 0.01
      NODE_ID: qpu-fast

  qpu-large:
    build: ./mock_qpu
    environment:
      QUBIT_CAPACITY: 32
      MAX_CONCURRENCY: 1
      LATENCY_MS: 800
      ERROR_RATE: 0.02
      NODE_ID: qpu-large

  qpu-flaky:
    build: ./mock_qpu
    environment:
      QUBIT_CAPACITY: 16
      MAX_CONCURRENCY: 2
      LATENCY_MS: 300
      ERROR_RATE: 0.30
      NODE_ID: qpu-flaky

volumes:
  postgres_data:
```

### Database Initialisation

`./db/init.sql` creates all tables (from the data-schema steering document) and seeds `qpu_nodes`:

```sql
INSERT INTO qpu_nodes (id, endpoint_url, max_qubits, max_concurrency, weight, status)
VALUES
  ('qpu-fast',  'http://qpu-fast:8080',  8,  2, 2, 'HEALTHY'),
  ('qpu-large', 'http://qpu-large:8080', 32, 1, 1, 'HEALTHY'),
  ('qpu-flaky', 'http://qpu-flaky:8080', 16, 2, 1, 'HEALTHY')
ON CONFLICT (id) DO NOTHING;
```

---

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Zero Job Loss

*For any* set of job IDs successfully submitted to the Gateway (HTTP 202 received), every job ID must appear in the final `jobs` table with a terminal status (`COMPLETED` or `FAILED`) after the benchmark completes.

**Validates: Requirements 5.4, 6.1**

---

### Property 2: Metric Completeness — Node Distribution Sum

*For any* list of `JobRecord` objects passed to `collect_metrics`, the sum of all values in `MetricsReport.node_distribution` must equal the number of records with a non-null `assigned_node_id`.

**Validates: Requirements 5.3**

---

### Property 3: Percentile Ordering Invariant

*For any* non-empty list of positive wait-time samples, the computed p50 must be less than or equal to the computed p95.

**Validates: Requirements 5.2**

---

### Property 4: Concurrency Enforcement

*For any* `MAX_CONCURRENCY` value N and any burst of N+1 or more simultaneous `POST /execute` requests to a MockQPUServer, at least one request must receive a 503 response with `reason=concurrency_limit_exceeded`, and the MockQPUServer must never have more than N handlers active simultaneously.

**Validates: Requirements 2.2, 2.3**

---

### Property 5: Error Rate Accuracy

*For any* `ERROR_RATE` value r ∈ [0.0, 1.0], after 1000 independent `POST /execute` requests to a non-saturated MockQPUServer, the fraction of 503 `simulated_fault` responses must lie within the interval [r − 0.05, r + 0.05].

**Validates: Requirements 1.6**

---

### Property 6: Circuit Breaker Exclusion

*For any* set of QPU nodes where one or more nodes have `cb.state == OPEN` in `qpu:node:{id}:cb`, the Dispatcher's routing function must not select any OPEN node as a dispatch target. No job should be assigned to a node with an open circuit breaker.

**Validates: Requirements 6.5**

---

### Property 7: Latency Simulation Bounds

*For any* `LATENCY_MS` value L > 0, the wall-clock response time of a MockQPU `/execute` request (excluding probabilistic 503s) must fall within the interval [L × 0.9, L × 1.1] milliseconds.

**Validates: Requirements 1.4**

---

### Property 8: Job Mix Qubit Distribution

*For any* n ≥ 10, `generate_job_mix(n)` must return exactly n `JobSpec` objects, with at least ⌈n × 0.20⌉ jobs in each of the three qubit-tier buckets (≤8q, 9–16q, 17–32q).

**Validates: Requirements 4.1, 4.3**

---

### Property 9: Retry Histogram Completeness

*For any* list of `JobRecord` objects, the sum of all values in `MetricsReport.retry_histogram` must equal the total number of job records.

**Validates: Requirements 5.6**

---

### Property 10: Seed Script Idempotency

*For any* number of sequential executions k ≥ 1 of the `qpu_nodes` seed script against the same PostgreSQL instance, the `qpu_nodes` table must contain exactly 3 rows and no errors must be raised on any execution after the first.

**Validates: Requirements 3.5**

---

## Error Handling

### MockQPUServer

| Condition | Behaviour |
|---|---|
| Missing required env var at startup | Log descriptive error naming each missing variable; `sys.exit(1)` |
| `MAX_CONCURRENCY` concurrent requests already active | Return 503 `concurrency_limit_exceeded` immediately |
| Probabilistic fault fires | Return 503 `simulated_fault` immediately |
| Malformed request body | Return 422 (FastAPI default validation) |

### BenchmarkHarness

| Condition | Behaviour |
|---|---|
| Job not terminal within `POLL_TIMEOUT_S` (default 300s) | Mark as `timed_out=True`; include in `dropped_jobs` count; log job ID and last status |
| HTTP error from API during submission | Log and mark that job as dropped; do not abort other concurrent submissions |
| PostgreSQL connection failure during `seed_users` | Raise immediately with a descriptive error; harness does not start |
| Redis unavailable when fetching `cb_trip_count` | Log warning; set `cb_trip_count = -1` to indicate unknown |

### Dispatcher (existing, referenced)

| Condition | Behaviour |
|---|---|
| Transient failure (5xx / timeout) | Requeue with `backoff_ms = 2^retry_count × 1000 + jitter_ms`; increment `retry_count` |
| Permanent failure (4xx) | Set `status = FAILED` immediately; no retry |
| All retries exhausted (`retry_count == 3`) | Set `status = FAILED`; remove from all Redis ZSETs |
| Node CB transitions to OPEN | Exclude from capability filter for 15 seconds; allow single HALF_OPEN probe |
| Lease expires in `qpu:processing` | Dispatcher reclaims job; requeues for re-dispatch (counted against `retry_count`) |
| Ready-queue member references a job id that is missing from `jobs` | Remove that member from `qpu:queue:ready`. Do not take a processing lease and do not hold an inflight or ratelimit count for it. If a dequeue already incremented those counters, decrement them and drop the lease. |

---

## Testing Strategy

### Unit Tests

Unit tests cover deterministic logic with concrete examples:

- `MockConfig` validation rejects each missing env var individually and in combination.
- `generate_job_mix(200)` produces exactly 200 jobs with the correct bucket proportions and tail guarantees.
- `collect_metrics` computes correct p50/p95 from a hand-constructed list of wait times.
- `assert_invariants` raises on each violation (dropped > 0, mismatched sum, p50 > p95) with correct failure messages.
- OpenAPI schema fields are present and correctly typed.
- docker-compose.yml declares all seven services with the specified dependency conditions.

### Property-Based Tests

Property tests use [**Hypothesis**](https://hypothesis.readthedocs.io/) with a minimum of 100 iterations per property. Each test is tagged with a comment identifying the design property it validates.

```python
# Feature: mock-cluster-benchmark, Property 3: Percentile Ordering Invariant
@given(st.lists(st.floats(min_value=0, allow_nan=False, allow_infinity=False), min_size=1))
@settings(max_examples=100)
def test_p50_le_p95(wait_times):
    report = collect_metrics_from_waits(wait_times)
    assert report.p50_wait_ms <= report.p95_wait_ms
```

| Property | Hypothesis strategy | Min iterations |
|---|---|---|
| Property 1: Zero Job Loss | Mock Gateway + Dispatcher with injected job IDs | 100 |
| Property 2: Node Distribution Sum | `st.lists(st.builds(JobRecord, ...))` | 100 |
| Property 3: Percentile Ordering | `st.lists(st.floats(min_value=0), min_size=1)` | 100 |
| Property 4: Concurrency Enforcement | `st.integers(min_value=1, max_value=10)` for MAX_CONCURRENCY | 100 |
| Property 5: Error Rate Accuracy | `st.floats(min_value=0.0, max_value=1.0)` for ERROR_RATE | 100 |
| Property 6: CB Exclusion | `st.lists(st.builds(NodeState, ...))` with open/closed mix | 100 |
| Property 7: Latency Bounds | `st.integers(min_value=1, max_value=5000)` for LATENCY_MS | 100 |
| Property 8: Job Mix Distribution | `st.integers(min_value=10, max_value=500)` for n | 100 |
| Property 9: Retry Histogram Sum | `st.lists(st.builds(JobRecord, ...))` | 100 |
| Property 10: Seed Idempotency | `st.integers(min_value=1, max_value=5)` for execution count | 100 |

### Integration Tests

Integration tests run against the live docker-compose stack:

- `docker-compose up` completes with all services healthy within 60 seconds.
- `qpu_nodes` table contains exactly 3 rows after startup; a second startup does not error.
- Full benchmark run completes with `dropped_jobs == 0` (zero-dropped-jobs verdict = PASS).
- qpu-flaky's high error rate triggers at least one CB OPEN transition during the 200-job run.
- Each qubit-routing bucket routes to the correct set of eligible nodes (jobs requiring >16 qubits go only to qpu-large).

Integration tests are run separately from unit/property tests and require Docker to be available:

```
pytest tests/integration/ -m integration
```
