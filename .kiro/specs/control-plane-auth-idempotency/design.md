# Design Document: Control Plane — Authentication & Idempotency

## Overview

The Control Plane is the synchronous, client-facing layer of the Quantum Hardware Access Gateway. It exposes two REST endpoints:

- `POST /v1/jobs` — accepts circuit/optimization payloads, validates them, persists a job row, and enqueues the job ID into Redis for the asynchronous Execution Plane.
- `GET /v1/jobs/{job_id}` — returns the current status and result of a previously submitted job.

Every request travels through a layered middleware chain before reaching business logic: authentication (JWT or API Key), RBAC role enforcement, then per-endpoint guards (quota check, idempotency guard). The API Gateway returns `202 Accepted` immediately after persisting the job and writing the queue entry — it never waits for QPU execution.

**Key design goals:**

- Stateless authentication via JWTs; long-lived API Keys verified by prefix lookup + hash comparison.
- Idempotency via Redis `SETNX` so network retries on scarce QPU hardware cannot cause duplicate circuit executions.
- Per-user daily shot quota enforced atomically before job persistence.
- Composite priority score computed at enqueue time using the stored `tier_weight`, not derived at runtime from the role string.
- Consistent structured error responses across all failure modes.

---

## Architecture

### Component Diagram

```mermaid
flowchart TD
    Client([API Client])

    subgraph ControlPlane["Control Plane (API Gateway)"]
        direction TB
        AuthMW["Auth Middleware\n(JWT / API Key)"]
        RBAC["RBAC Enforcer"]
        IdempGuard["Idempotency Guard"]
        QuotaGuard["Quota Guard"]
        JobPersister["Job Persister"]
        QueueIngester["Queue Ingester"]
        StatusHandler["Status Handler"]
    end

    Redis[("Redis\nqpu:queue:ready\nqpu:queue:delayed\nidempotency:{key}\nratelimit:{user_id}")]
    PG[("PostgreSQL\nusers / api_keys / jobs")]

    Client -->|"POST /v1/jobs\nGET /v1/jobs/{id}"| AuthMW
    AuthMW --> RBAC
    RBAC -->|POST /v1/jobs| IdempGuard
    RBAC -->|GET /v1/jobs/{id}| StatusHandler
    IdempGuard -->|Cache hit| Client
    IdempGuard -->|Cache miss| QuotaGuard
    QuotaGuard --> JobPersister
    JobPersister --> PG
    JobPersister --> QueueIngester
    QueueIngester --> Redis
    QueueIngester -->|202 Accepted| Client
    StatusHandler --> PG
    StatusHandler -->|200 / 403 / 404| Client

    AuthMW <-->|JWT sub lookup\nAPI Key hash compare| PG
    AuthMW <-->|Idempotency SETNX| Redis
```

### POST /v1/jobs Request Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Auth Middleware
    participant R as RBAC Enforcer
    participant I as Idempotency Guard
    participant Q as Quota Guard
    participant JP as Job Persister
    participant QI as Queue Ingester
    participant PG as PostgreSQL
    participant RD as Redis

    C->>A: POST /v1/jobs (Authorization, Idempotency-Key, body)
    A->>PG: Validate JWT sub / API Key hash
    PG-->>A: users row (id, role, tier_weight, daily_shot_quota)
    A-->>R: user identity + role
    R->>R: Check role permits POST /v1/jobs (ADMIN/RESEARCHER/STANDARD: allow)
    R-->>I: pass user context
    I->>RD: SETNX idempotency:{key}
    alt key already exists (SETNX = 0)
        RD-->>I: cached 202 response body
        I-->>C: 202 Accepted (replayed)
    else key is new (SETNX = 1)
        I-->>Q: proceed
        Q->>PG: SUM(shots) WHERE user_id=? AND queued_at >= UTC day start
        PG-->>Q: existing_shots
        alt existing_shots + new_shots > daily_shot_quota
            Q-->>C: 429 Too Many Requests + X-Quota-Reset
        else within quota
            Q-->>JP: proceed
            JP->>PG: INSERT INTO jobs (status='QUEUED', ...)
            PG-->>JP: job_id (UUID)
            JP->>QI: job_id + user context
            QI->>RD: ZADD qpu:queue:ready composite_score job_id
            RD-->>QI: OK
            QI->>RD: SETEX idempotency:{key} 86400 <202 response body>
            QI-->>C: 202 Accepted {job_id, status}
        end
    end
```

### GET /v1/jobs/{job_id} Request Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Auth Middleware
    participant R as RBAC Enforcer
    participant SH as Status Handler
    participant PG as PostgreSQL

    C->>A: GET /v1/jobs/{job_id} (Authorization)
    A->>PG: Validate JWT sub / API Key hash
    PG-->>A: users row
    A-->>R: user identity + role
    R->>R: Check role permits GET /v1/jobs (all roles: allow)
    R-->>SH: pass user context
    SH->>PG: SELECT * FROM jobs WHERE id = job_id
    alt job not found
        PG-->>SH: 0 rows
        SH-->>C: 404 Not Found
    else job found
        PG-->>SH: jobs row
        alt user_id mismatch AND role != ADMIN
            SH-->>C: 403 Forbidden
        else authorised
            SH-->>C: 200 OK {job_id, status, queued_at, started_at, completed_at, assigned_node_id, result, error_message, retry_count}
        end
    end
```

---

## Components and Interfaces

### Auth Middleware

The Auth Middleware runs first on every request and short-circuits with `401` on any failure before downstream components execute.

**JWT path:**

1. Extract the `Authorization: Bearer <token>` header.
2. Verify the signature against the configured public key / JWKS endpoint.
3. Validate standard claims: `exp` (not expired), `iss` (expected issuer), `aud` (expected audience).
4. Extract `sub` claim and query `SELECT id, role, tier_weight, daily_shot_quota, max_concurrent_jobs FROM users WHERE id = $sub`.
5. If no matching user row exists, return `401`.
6. Attach the users row to the request context and pass downstream.

**API Key path:**

1. Extract the `Authorization: ApiKey <token>` header.
2. Split the token to isolate the key prefix (defined convention: first N characters before a separator, e.g., `qpu_<prefix>_<secret>`).
3. Query `SELECT ak.id, ak.key_hash, ak.is_active, ak.expires_at, u.id, u.role, u.tier_weight, u.daily_shot_quota, u.max_concurrent_jobs FROM api_keys ak JOIN users u ON ak.user_id = u.id WHERE ak.key_prefix = $prefix`.
4. If no row found, return `401`.
5. Hash the full provided token with the same algorithm used at key creation and compare against `api_keys.key_hash`; return `401` on mismatch.
6. If `is_active = FALSE`, return `401` with reason `KEY_REVOKED`.
7. If `expires_at IS NOT NULL AND expires_at < NOW()`, return `401` with reason `KEY_EXPIRED`.
8. Attach the users row to the request context.

**Error short-circuit rule:** On any `401` from the Auth Middleware, the request is terminated immediately — no RBAC, quota, or idempotency logic runs.

### RBAC Enforcer

Runs immediately after the Auth Middleware. Reads `users.role` and `users.tier_weight` from the request context (never re-queries or recomputes from the role string).

**Endpoint access matrix:**

| Endpoint | ADMIN | RESEARCHER | STANDARD |
|---|---|---|---|
| `POST /v1/jobs` | ✓ | ✓ | ✓ |
| `GET /v1/jobs/{job_id}` | ✓ | ✓ | ✓ |
| `POST /v1/admin/nodes` | ✓ | ✗ | ✗ |
| `DELETE /v1/admin/nodes/{id}` | ✓ | ✗ | ✗ |
| `GET /v1/admin/users` | ✓ | ✗ | ✗ |

On a denied access attempt, return `403 Forbidden` with `{"error": "Insufficient role", "code": "FORBIDDEN", "required_role": "ADMIN"}`.

The enforcer passes `tier_weight` as part of the user context to the Job Persister for composite score calculation.

### Idempotency Guard

Runs on `POST /v1/jobs` after RBAC and before Quota Guard.

1. Check that the `Idempotency-Key` header is present; return `400` if absent.
2. Construct the Redis key: `idempotency:{user_id}:{idempotency_key_value}` — scoped to the authenticated user so two different users with identical header values are treated as independent operations.
3. Execute `SETNX idempotency:{user_id}:{idempotency_key_value} ""` with a `EXPIRE` of 86400 seconds.
   - If Redis is unavailable, return `503` immediately without proceeding.
4. If `SETNX` returns `0` (key exists), fetch the stored value and return the cached response body with `202 Accepted` without touching PostgreSQL or Redis queues.
5. If `SETNX` returns `1`, proceed to Quota Guard. After the job is successfully persisted and enqueued, overwrite the idempotency key value with the serialised `202` response body (the initial `SETNX` with empty value reserves the slot; the final `SET` populates the replay payload).

> **Design decision:** The two-step write (SETNX empty → SET response after success) prevents a window where a concurrent identical request could bypass the guard between the quota check and the final response serialisation. The key is reserved immediately; the replay payload is written atomically after success.

### Quota Guard

Runs after the Idempotency Guard confirms this is a new request.

```sql
SELECT COALESCE(SUM(shots), 0) AS used_shots
FROM jobs
WHERE user_id = $user_id
  AND queued_at >= DATE_TRUNC('day', NOW() AT TIME ZONE 'UTC')
  AND status NOT IN ('CANCELLED', 'FAILED');
```

If `used_shots + request.shots > users.daily_shot_quota`, return:

```http
HTTP/1.1 429 Too Many Requests
X-Quota-Reset: <ISO-8601 UTC start of next calendar day>

{
  "error": "Daily shot quota exceeded",
  "code": "QUOTA_EXCEEDED",
  "current_usage": 9800,
  "quota_limit": 10000,
  "quota_resets_at": "2025-07-11T00:00:00Z"
}
```

The quota check and job insertion run within the same PostgreSQL transaction to prevent TOCTOU races under concurrent submissions.

### Job Persister

Executes inside a database transaction that also covers the quota sum query.

**INSERT statement fields:**

| Column | Source |
|---|---|
| `id` | `gen_random_uuid()` |
| `user_id` | Authenticated user context |
| `status` | `'QUEUED'` (or `'DELAYED'` if `scheduled_for` is in the future) |
| `base_priority` | Request body, default 10, clamped `[1, 100]` |
| `required_qubits` | Request body, default 4 |
| `shots` | Request body, range `[1, 1_000_000]` |
| `estimated_duration_ms` | Request body, default 500 |
| `payload` | Request body JSONB, stored verbatim |
| `scheduled_for` | Request body (nullable) |
| `queued_at` | `NOW()` |

If the INSERT fails, roll back and return `500`. Do not write to Redis.

### Queue Ingester

Runs after a successful job INSERT commit.

**Composite score formula:**

```
sjf_bonus       = 5 if shots <= SJF_SHOT_THRESHOLD or payload.type == 'calibration' else 0
effective_priority = users.tier_weight + jobs.base_priority + sjf_bonus
composite_score = (1000 - effective_priority) × 10^13 + queued_at_unix_ms
```

Configuration constants (not hardcoded):
- `SJF_SHOT_THRESHOLD` (default: 1000)
- `SJF_BONUS_VALUE` (default: 5)

**Routing logic:**

- If `scheduled_for IS NULL`: `ZADD qpu:queue:ready composite_score job_id`
- If `scheduled_for IS NOT NULL AND scheduled_for > NOW()`: `ZADD qpu:queue:delayed scheduled_for_unix_ms job_id`

If the Redis write fails after a successful PostgreSQL commit, the ingester logs the failure with the `job_id` and retries once. The `202 Accepted` response is returned to the client regardless — the job row exists in PostgreSQL and the Execution Plane's delayed-job promoter or a reconciliation process can re-enqueue it.

### Status Handler

Handles `GET /v1/jobs/{job_id}`.

1. Query `SELECT * FROM jobs WHERE id = $job_id`.
2. If not found, return `404`.
3. If `jobs.user_id != authenticated_user.id` and `role != 'ADMIN'`, return `403`.
4. Build response object from the jobs row; include `result` only when `status = 'COMPLETED'`; include `error_message` and `retry_count` only when `status = 'FAILED'`.

---

## Data Models

### PostgreSQL Tables (authoritative)

The exact DDL is defined in the `data-schema` steering document. The tables used by the Control Plane are:

**`users`** — primary identity and configuration store.

Columns read per request: `id`, `email`, `role`, `tier_weight`, `max_concurrent_jobs`, `daily_shot_quota`.

**`api_keys`** — long-lived credential store.

Columns read per auth: `id`, `user_id`, `key_prefix`, `key_hash`, `is_active`, `expires_at`.

**`jobs`** — durable job state.

Columns written at submission: `id`, `user_id`, `status`, `base_priority`, `required_qubits`, `shots`, `estimated_duration_ms`, `payload`, `scheduled_for`, `queued_at`.

Columns read at status retrieval: all columns.

### Redis Key Patterns (transient operational state)

| Key | Type | Written by | Read by |
|---|---|---|---|
| `idempotency:{user_id}:{idempotency_key}` | String | Idempotency Guard | Idempotency Guard |
| `qpu:queue:ready` | ZSET | Queue Ingester | Execution Plane dispatcher |
| `qpu:queue:delayed` | ZSET | Queue Ingester (delayed jobs) | Execution Plane delayed-job promoter |
| `ratelimit:{user_id}` | Hash / ZSET | Execution Plane dispatcher | Dispatcher concurrency check |

> The Control Plane writes to `idempotency:{...}` and both queue ZSETs. It reads from `idempotency:{...}` for replay. It does not write to `ratelimit:{user_id}` — that is owned by the Execution Plane's atomic Lua dequeue script.

### Composite Priority Score

```
sjf_bonus          = SJF_BONUS_VALUE  if  shots ≤ SJF_SHOT_THRESHOLD  or  payload.type == 'calibration'
                   = 0                otherwise

effective_priority = users.tier_weight   (read from DB row, never computed from role string)
                   + jobs.base_priority  (1–100, stored in jobs table)
                   + sjf_bonus

composite_score    = (1000 − effective_priority) × 10^13  +  queued_at_unix_ms
```

Lower score → popped first by `ZPOPMIN`. Within the same effective priority, earlier `queued_at` wins (strict FIFO).

### Error Response Envelope

All error responses are JSON objects conforming to this schema:

```json
{
  "error":   "Human-readable description",
  "code":    "MACHINE_READABLE_CODE",
  "details": [ { "field": "shots", "message": "must be between 1 and 1000000" } ]
}
```

The `details` array is present only on `422 Unprocessable Entity` responses. All `4xx` and `5xx` responses include an `X-User-Id` header with the authenticated user's UUID (omitted on `401` where identity is unknown).

**Error code registry:**

| HTTP Status | `code` value | Scenario |
|---|---|---|
| 400 | `INVALID_REQUEST` | Malformed JSON or missing `Idempotency-Key` header |
| 401 | `UNAUTHENTICATED` | Missing, invalid, expired, or revoked credentials |
| 403 | `FORBIDDEN` | Authenticated but insufficient role, or accessing another user's job |
| 404 | `NOT_FOUND` | `job_id` does not exist |
| 422 | `VALIDATION_ERROR` | Field-level validation failure (includes `details` array) |
| 429 | `QUOTA_EXCEEDED` | Daily shot quota would be exceeded |
| 500 | `INTERNAL_ERROR` | Unhandled server-side failure |
| 503 | `SERVICE_UNAVAILABLE` | Redis connectivity failure during idempotency check |

---

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Payload round-trip fidelity

*For any* valid JSONB payload submitted via `POST /v1/jobs`, reading the job back via `GET /v1/jobs/{job_id}` and re-submitting that payload SHALL produce a new job row whose stored `payload` column is semantically equivalent to the original.

**Validates: Requirements 9.1, 9.2, 9.3**

---

### Property 2: Idempotency replay consistency

*For any* valid job submission request and `Idempotency-Key`, submitting the same request two or more times with the same key SHALL return the identical `job_id` and `202` status each time, and exactly one row SHALL exist in `jobs` after all submissions.

**Validates: Requirements 5.3, 5.4**

---

### Property 3: Quota monotonicity

*For any* user and any sequence of valid job submissions within a UTC calendar day, the system SHALL accept a job if and only if the cumulative shots of all accepted jobs (excluding CANCELLED and FAILED) for that day do not exceed `users.daily_shot_quota`.

**Validates: Requirements 4.1, 4.2, 4.3, 4.4**

---

### Property 4: Auth failure short-circuits all downstream logic

*For any* request with invalid, expired, or revoked credentials, the system SHALL return `401` and SHALL NOT create any job row in PostgreSQL, write any entry to Redis queues, or decrement any quota counter.

**Validates: Requirements 1.2, 1.3, 1.4, 2.3, 2.4, 2.5**

---

### Property 5: Composite score ordering preserves priority and FIFO

*For any* two jobs A and B submitted by users with potentially different `tier_weight` values and `base_priority` values, if A has a strictly higher `effective_priority` than B, then `composite_score(A) < composite_score(B)`, meaning A is dequeued before B. If A and B have equal `effective_priority`, the job with an earlier `queued_at` timestamp has the lower composite score and is dequeued first.

**Validates: Requirements 6.4**

---

### Property 6: RBAC whitespace — forbidden roles produce no side effects

*For any* request from a user whose role does not permit the target endpoint, the system SHALL return `403` and SHALL NOT create any job row, modify any quota counter, or write any Redis key.

**Validates: Requirements 3.3, 3.5**

---

### Property 7: API Key hash comparison correctness

*For any* valid API Key token, the system SHALL accept the request if and only if `hash(token) == api_keys.key_hash` AND `is_active = TRUE` AND (`expires_at IS NULL` OR `expires_at >= NOW()`). Any other combination SHALL produce a `401`.

**Validates: Requirements 2.2, 2.3, 2.4**

---

## Error Handling

### Auth Middleware Failures

| Failure | Response | Notes |
|---|---|---|
| Missing `Authorization` header | `401 UNAUTHENTICATED` | Terminate immediately |
| JWT signature invalid | `401 UNAUTHENTICATED` | Do not leak key details |
| JWT expired (`exp < now`) | `401 UNAUTHENTICATED` | Include `reason: TOKEN_EXPIRED` |
| JWT `sub` not found in `users` | `401 UNAUTHENTICATED` | Treat as invalid credential |
| API Key prefix not found | `401 UNAUTHENTICATED` | Do not distinguish prefix-miss vs hash-miss (timing-safe) |
| API Key hash mismatch | `401 UNAUTHENTICATED` | Constant-time comparison required |
| API Key revoked (`is_active=FALSE`) | `401 UNAUTHENTICATED` | Include `reason: KEY_REVOKED` |
| API Key expired | `401 UNAUTHENTICATED` | Include `reason: KEY_EXPIRED` |
| DB unreachable during key lookup | `503 SERVICE_UNAVAILABLE` | Log with correlation ID |

### Idempotency Guard Failures

| Failure | Response | Notes |
|---|---|---|
| Missing `Idempotency-Key` header | `400 INVALID_REQUEST` | Before Redis is touched |
| Redis `SETNX` connectivity failure | `503 SERVICE_UNAVAILABLE` | Never proceed on Redis error |
| Partial write (key set, response not stored) | Key stores empty string; next replay returns `202` with empty body, triggering client retry | Acceptable; client re-submits with same key and gets replay |

### Quota Guard Failures

| Failure | Response | Notes |
|---|---|---|
| Quota exceeded | `429 QUOTA_EXCEEDED` | Include `X-Quota-Reset` header |
| PostgreSQL unreachable during SUM query | `503 SERVICE_UNAVAILABLE` | Roll back transaction |

### Job Persister Failures

| Failure | Response | Notes |
|---|---|---|
| PostgreSQL INSERT fails | `500 INTERNAL_ERROR` | Do not write to Redis |
| Constraint violation (FK, CHECK) | `422 VALIDATION_ERROR` or `500` | Distinguish client error vs schema bug |

### Queue Ingester Failures

| Failure | Response | Notes |
|---|---|---|
| Redis `ZADD` fails after PG commit | Log warning with `job_id`; retry once | Return `202` to client — job is durable in PG |

### Unhandled Errors

All unhandled panics or exceptions are caught by a top-level middleware that logs the full stack trace internally and returns `{"error": "Internal server error", "code": "INTERNAL_ERROR"}` with no internal details exposed to the client.

---

## Testing Strategy

### Unit Tests

Unit tests cover deterministic logic with concrete examples:

- Auth Middleware: JWT with valid/invalid/expired tokens; API Key with active/revoked/expired/hash-mismatch keys.
- RBAC Enforcer: each role against each endpoint in the access matrix.
- Quota Guard: boundary conditions (sum = quota − 1, sum = quota, sum = quota + 1); ADMIN user subject to same quota check.
- Composite score calculator: given specific `tier_weight`, `base_priority`, `sjf_bonus`, and `queued_at`, the computed score matches the formula exactly; two jobs with identical priority produce scores ordered by timestamp.
- Error response serializer: each `code` value produces the correct HTTP status; `422` includes `details` array; `401` omits `X-User-Id` header.
- Idempotency key scoping: two users with the same header value produce different Redis keys.

### Property-Based Tests

Each property test runs a minimum of 100 iterations using generated inputs.

Tag format: **Feature: control-plane-auth-idempotency, Property {N}: {property_text}**

Recommended library: **Hypothesis** (Python/FastAPI stack) or **gopter** (Go stack).

**Property 1 — Payload round-trip fidelity**
Generate arbitrary valid JSONB payload objects (varying depth, key names, numeric types, arrays). Submit via `POST /v1/jobs` (mocked DB and Redis), read back the stored row, re-submit the returned payload, and assert the two stored `payload` columns are deeply equal.
Tag: `Feature: control-plane-auth-idempotency, Property 1: payload round-trip fidelity`

**Property 2 — Idempotency replay consistency**
Generate arbitrary valid job requests paired with an `Idempotency-Key` string. Submit the same request 2–5 times. Assert exactly one `jobs` row is created and every response returns the same `job_id` and `202` status.
Tag: `Feature: control-plane-auth-idempotency, Property 2: idempotency replay consistency`

**Property 3 — Quota monotonicity**
Generate a random `daily_shot_quota` and a sequence of job submissions with random `shots` values. Assert the system accepts submissions only while the running total stays within quota, and rejects the first request that would exceed it.
Tag: `Feature: control-plane-auth-idempotency, Property 3: quota monotonicity`

**Property 4 — Auth failure produces no side effects**
Generate requests with invalid/expired credentials. After each request, assert zero rows were inserted into `jobs`, no Redis keys were written, and the response status is `401`.
Tag: `Feature: control-plane-auth-idempotency, Property 4: auth failure short-circuits all downstream logic`

**Property 5 — Composite score ordering**
Generate pairs of (user_tier_weight, base_priority, queued_at_ms) for two jobs. Assert that the job with higher effective priority has a strictly lower composite score, and that ties in effective priority are broken by earlier `queued_at_ms`.
Tag: `Feature: control-plane-auth-idempotency, Property 5: composite score ordering preserves priority and FIFO`

**Property 6 — RBAC forbidden produces no side effects**
Generate requests from users with roles that do not permit the target endpoint. Assert no job row is created, no Redis key is written, and the response status is `403`.
Tag: `Feature: control-plane-auth-idempotency, Property 6: forbidden roles produce no side effects`

**Property 7 — API Key hash comparison correctness**
Generate random API Key tokens and stored hash values. Assert the system accepts the request if and only if the computed hash matches the stored hash and both `is_active` and expiry conditions are satisfied.
Tag: `Feature: control-plane-auth-idempotency, Property 7: API key hash comparison correctness`

### Integration Tests

Integration tests run against a real PostgreSQL instance and a real Redis instance (Docker Compose in CI):

- Full `POST /v1/jobs` happy path: JWT auth → quota pass → idempotency miss → job row created → `qpu:queue:ready` entry present with correct score.
- Idempotency replay: submit twice with same key → second call returns cached 202 with same `job_id` → one row in `jobs`.
- Quota enforcement: submit jobs until quota is reached → next submission returns `429` with correct `X-Quota-Reset` header.
- Delayed job routing: `scheduled_for` in the future → row has `status = 'DELAYED'` → entry in `qpu:queue:delayed`, not `qpu:queue:ready`.
- `GET /v1/jobs/{job_id}` ownership: user A cannot read user B's job (expects `403`); ADMIN can read any job.
- Redis failure simulation: bring Redis down during idempotency check → expect `503`, no PG row created.
