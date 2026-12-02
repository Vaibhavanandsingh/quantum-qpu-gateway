# Implementation Plan: Control Plane — Authentication & Idempotency

## Overview

Implement the synchronous, client-facing Control Plane in Python/FastAPI. The plan proceeds in eight phases: database migrations, auth middleware, RBAC, idempotency guard, quota guard, job submission endpoint, job status endpoint, and error envelope — with property-based tests woven in after each logical component. All code targets the FastAPI + asyncpg + redis-py stack. Property tests use Hypothesis.

## Tasks

- [x] 1. Set up project structure, dependencies, and configuration
  - Create the package layout: `app/`, `app/middleware/`, `app/routes/`, `app/models/`, `app/db/`, `app/redis_client/`, `app/config.py`, `tests/`, `tests/property/`, `tests/unit/`.
  - Add `pyproject.toml` (or `requirements.txt`) with FastAPI, uvicorn, asyncpg, redis-py (`redis[asyncio]`), python-jose[cryptography] for JWT, passlib[bcrypt] for key hashing, hypothesis, pytest, pytest-asyncio.
  - Define configuration constants in `app/config.py` using Pydantic `BaseSettings`: `JWT_SECRET`, `JWT_ISSUER`, `JWT_AUDIENCE`, `SJF_SHOT_THRESHOLD` (default 1000), `SJF_BONUS_VALUE` (default 5), `REDIS_URL`, `DATABASE_URL`, `IDEMPOTENCY_TTL_SECONDS` (default 86400), `CB_RESET_MS` (default 15000), `LEASE_DURATION_MS` (default 30000).
  - _Requirements: 6.3, 6.4_

- [x] 2. Write PostgreSQL migration files
  - [x] 2.1 Create `migrations/001_create_users.sql`
    - DDL matching the `users` table in the data-schema steering document: `id UUID PRIMARY KEY DEFAULT gen_random_uuid()`, `email TEXT UNIQUE NOT NULL`, `password_hash TEXT NOT NULL`, `role TEXT NOT NULL CHECK (role IN ('ADMIN','RESEARCHER','STANDARD'))`, `tier_weight INT NOT NULL DEFAULT 1`, `max_concurrent_jobs INT NOT NULL DEFAULT 3`, `daily_shot_quota INT NOT NULL DEFAULT 10000`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`.
    - Add index: `CREATE INDEX idx_users_email ON users(email)`.
    - _Requirements: 3.1, 3.2_

  - [x] 2.2 Create `migrations/002_create_api_keys.sql`
    - DDL for `api_keys`: `id UUID PRIMARY KEY DEFAULT gen_random_uuid()`, `user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE`, `key_prefix TEXT NOT NULL`, `key_hash TEXT UNIQUE NOT NULL`, `is_active BOOLEAN NOT NULL DEFAULT TRUE`, `expires_at TIMESTAMPTZ`, `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`.
    - Add index: `CREATE INDEX idx_api_keys_prefix ON api_keys(key_prefix)` to support O(1) prefix lookup in Requirement 2.1.
    - _Requirements: 2.1, 2.2_

  - [x] 2.3 Create `migrations/003_create_qpu_nodes.sql`
    - DDL for `qpu_nodes`: `id TEXT PRIMARY KEY`, `endpoint_url TEXT NOT NULL`, `max_qubits INT NOT NULL`, `max_concurrency INT NOT NULL DEFAULT 1`, `weight INT NOT NULL DEFAULT 1`, `status TEXT NOT NULL DEFAULT 'HEALTHY' CHECK (status IN ('HEALTHY','DEGRADED','OFFLINE','CALIBRATING'))`, `last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT NOW()`.
    - _Requirements: 6.3_

  - [x] 2.4 Create `migrations/004_create_jobs.sql`
    - DDL for `jobs`: `id UUID PRIMARY KEY DEFAULT gen_random_uuid()`, `user_id UUID NOT NULL REFERENCES users(id)`, `assigned_node_id TEXT REFERENCES qpu_nodes(id)`, `status TEXT NOT NULL CHECK (status IN ('QUEUED','DELAYED','RUNNING','COMPLETED','FAILED','CANCELLED'))`, `base_priority INT NOT NULL DEFAULT 10`, `required_qubits INT NOT NULL DEFAULT 4`, `shots INT NOT NULL DEFAULT 1000`, `estimated_duration_ms INT NOT NULL DEFAULT 500`, `payload JSONB NOT NULL`, `result JSONB`, `error_message TEXT`, `retry_count INT NOT NULL DEFAULT 0`, `scheduled_for TIMESTAMPTZ`, `queued_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`, `started_at TIMESTAMPTZ`, `completed_at TIMESTAMPTZ`.
    - Add indexes: `CREATE INDEX idx_jobs_user_queued ON jobs(user_id, queued_at)` to accelerate the daily quota SUM query; `CREATE INDEX idx_jobs_status ON jobs(status)`.
    - _Requirements: 4.1, 6.3_

- [x] 3. Checkpoint — Verify migrations apply cleanly
  - Ensure all tests pass, ask the user if questions arise.

- [x] 4. Implement database connection layer
  - [x] 4.1 Create `app/db/pool.py` — asyncpg connection pool
    - Initialise an `asyncpg` connection pool on application startup using `DATABASE_URL` from config; expose `get_conn()` async context manager.
    - _Requirements: 6.3, 7.1_

  - [x] 4.2 Create `app/redis_client/client.py` — async Redis client
    - Initialise a `redis.asyncio.Redis` client from `REDIS_URL`; expose the client as an application-level singleton.
    - _Requirements: 5.2, 5.6_

- [x] 5. Implement JWT authentication path
  - [x] 5.1 Create `app/middleware/auth.py` — JWT validator
    - Parse `Authorization: Bearer <token>` header; return `401 UNAUTHENTICATED` if header is missing or scheme is wrong.
    - Use `python-jose` to verify signature, `iss`, `aud`, and `exp` claims against `JWT_SECRET`, `JWT_ISSUER`, `JWT_AUDIENCE` from config.
    - On successful decode, extract `sub` claim and run: `SELECT id, role, tier_weight, max_concurrent_jobs, daily_shot_quota FROM users WHERE id = $1` via asyncpg.
    - If no row found, return `401`. Attach the row as `request.state.user`.
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 1.5_

  - [x]* 5.2 Write unit tests for JWT validator
    - Test: valid token → user row attached to request state.
    - Test: invalid signature → `401`.
    - Test: expired token (`exp < now`) → `401` with `reason: TOKEN_EXPIRED`.
    - Test: valid token but `sub` not in `users` → `401`.
    - _Requirements: 1.1, 1.2, 1.3, 1.4_

- [x] 6. Implement API Key authentication path
  - [x] 6.1 Add API Key branch to `app/middleware/auth.py`
    - Parse `Authorization: ApiKey <token>` header.
    - Split the token to isolate the prefix (convention: `qpu_<prefix>_<secret>`; extract everything before the second `_` as the prefix).
    - Run: `SELECT ak.key_hash, ak.is_active, ak.expires_at, u.id, u.role, u.tier_weight, u.max_concurrent_jobs, u.daily_shot_quota FROM api_keys ak JOIN users u ON ak.user_id = u.id WHERE ak.key_prefix = $1` using asyncpg.
    - If no row, return `401 UNAUTHENTICATED` (do not distinguish prefix-miss vs hash-miss for timing safety).
    - Hash the full token with `hashlib.sha256` (same algorithm used at key creation) and compare against `ak.key_hash` using `hmac.compare_digest` for constant-time comparison; return `401` on mismatch.
    - If `is_active = FALSE`, return `401` with `reason: KEY_REVOKED`.
    - If `expires_at IS NOT NULL AND expires_at < NOW()`, return `401` with `reason: KEY_EXPIRED`.
    - Attach the users row to `request.state.user`.
    - _Requirements: 2.1, 2.2, 2.3, 2.4, 2.5, 2.6_

  - [x]* 6.2 Write property test for API Key hash comparison (Property 7)
    - **Property 7: API Key hash comparison correctness**
    - **Validates: Requirements 2.2, 2.3, 2.4**
    - Use Hypothesis to generate random `(token: str, stored_hash: str, is_active: bool, expires_at: Optional[datetime])` tuples.
    - Assert: system accepts if and only if `sha256(token) == stored_hash AND is_active == True AND (expires_at is None OR expires_at >= now)`.
    - Tag: `Feature: control-plane-auth-idempotency, Property 7: API key hash comparison correctness`

  - [x]* 6.3 Write unit tests for API Key validator
    - Test: active, unexpired key with correct hash → user attached.
    - Test: revoked key (`is_active=False`) → `401 KEY_REVOKED`.
    - Test: expired key → `401 KEY_EXPIRED`.
    - Test: hash mismatch → `401`.
    - Test: prefix not found → `401`.
    - _Requirements: 2.2, 2.3, 2.4, 2.5_

- [x] 7. Implement RBAC enforcer
  - [x] 7.1 Create `app/middleware/rbac.py`
    - Read `request.state.user.role` and `request.state.user.tier_weight` from request context — do NOT recompute `tier_weight` from the role string.
    - Implement the endpoint access matrix as a dict: `{("POST", "/v1/jobs"): {"ADMIN","RESEARCHER","STANDARD"}, ("GET", "/v1/jobs/{job_id}"): {"ADMIN","RESEARCHER","STANDARD"}, ("POST", "/v1/admin/nodes"): {"ADMIN"}, ("DELETE", "/v1/admin/nodes/{id}"): {"ADMIN"}, ("GET", "/v1/admin/users"): {"ADMIN"}}`.
    - On denied access, return `403 FORBIDDEN` with `{"error": "Insufficient role", "code": "FORBIDDEN", "required_role": "ADMIN"}`.
    - Pass `tier_weight` forward in request state for use by the Queue Ingester.
    - _Requirements: 3.1, 3.2, 3.3, 3.4, 3.5, 3.6_

  - [x]* 7.2 Write property test for RBAC forbidden — no side effects (Property 6)
    - **Property 6: RBAC whitespace — forbidden roles produce no side effects**
    - **Validates: Requirements 3.3, 3.5**
    - Use Hypothesis to generate requests from `RESEARCHER` or `STANDARD` users targeting admin-only endpoints.
    - Assert: response is `403`, zero rows inserted into `jobs`, no Redis keys written.
    - Tag: `Feature: control-plane-auth-idempotency, Property 6: forbidden roles produce no side effects`

  - [x]* 7.3 Write unit tests for RBAC enforcer
    - Test: each of `ADMIN`, `RESEARCHER`, `STANDARD` against `POST /v1/jobs` → all allowed.
    - Test: `RESEARCHER` against `POST /v1/admin/nodes` → `403`.
    - Test: `STANDARD` against `GET /v1/admin/users` → `403`.
    - Test: `ADMIN` against all endpoints → all allowed.
    - Test: `tier_weight` is read from DB row, not derived from role string.
    - _Requirements: 3.1, 3.3, 3.4, 3.5_

- [x] 8. Checkpoint — Auth and RBAC layer complete
  - Ensure all tests pass, ask the user if questions arise.

- [x] 9. Implement Idempotency Guard
  - [x] 9.1 Create `app/middleware/idempotency.py`
    - Check for `Idempotency-Key` header; return `400 INVALID_REQUEST` with `{"error": "Missing Idempotency-Key header", "code": "INVALID_REQUEST"}` if absent.
    - Construct the Redis key as `idempotency:{user_id}:{idempotency_key_value}` using `request.state.user.id` — this scopes the key per user so that two different users with identical header values are independent.
    - Use `SET NX EX 86400` (atomic set-if-not-exists with 86400s TTL) on the constructed key with an empty-string placeholder value.
    - If Redis is unreachable, return `503 SERVICE_UNAVAILABLE` with `{"error": "Cache unavailable", "code": "SERVICE_UNAVAILABLE"}` — do NOT proceed.
    - If `SET NX` returns `None` (key exists), `GET` the stored value and return the cached `202 Accepted` response body immediately without touching PostgreSQL or the queue ZSETs.
    - If `SET NX` returns `OK` (new key), store the key name in `request.state.idempotency_key` for the Queue Ingester to overwrite with the final response body after a successful job insert.
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.5, 5.6_

  - [x]* 9.2 Write property test for idempotency replay consistency (Property 2)
    - **Property 2: Idempotency replay consistency**
    - **Validates: Requirements 5.3, 5.4**
    - Use Hypothesis to generate a valid job request body and an `Idempotency-Key` string; submit the same request 2–5 times.
    - Assert: exactly one row in `jobs`, every response returns the same `job_id` and `202` status code.
    - Tag: `Feature: control-plane-auth-idempotency, Property 2: idempotency replay consistency`

  - [x]* 9.3 Write unit tests for Idempotency Guard
    - Test: missing header → `400`.
    - Test: Redis unavailable → `503`, no PG write.
    - Test: first submission (key new) → proceeds, placeholder set.
    - Test: second submission (key exists, response stored) → cached `202` returned.
    - Test: two users with the same header value → different Redis keys, treated independently.
    - _Requirements: 5.1, 5.2, 5.5, 5.6_

- [x] 10. Implement Quota Guard
  - [x] 10.1 Create `app/middleware/quota.py`
    - Open a PostgreSQL transaction (passed forward for the Job Persister to reuse).
    - Within the transaction, run:
      ```sql
      SELECT COALESCE(SUM(shots), 0) AS used_shots
      FROM jobs
      WHERE user_id = $1
        AND queued_at >= DATE_TRUNC('day', NOW() AT TIME ZONE 'UTC')
        AND status NOT IN ('CANCELLED', 'FAILED')
      ```
    - If `used_shots + request.shots > request.state.user.daily_shot_quota`, return `429 QUOTA_EXCEEDED`:
      - Response body: `{"error": "Daily shot quota exceeded", "code": "QUOTA_EXCEEDED", "current_usage": <used_shots>, "quota_limit": <daily_shot_quota>, "quota_resets_at": "<ISO-8601 UTC start of next calendar day>"}`.
      - Header: `X-Quota-Reset: <ISO-8601 UTC start of next calendar day>`.
      - Roll back the open transaction before returning.
    - If within quota, store the open transaction in `request.state.db_txn` for the Job Persister.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5_

  - [x]* 10.2 Write property test for quota monotonicity (Property 3)
    - **Property 3: Quota monotonicity**
    - **Validates: Requirements 4.1, 4.2, 4.3, 4.4**
    - Use Hypothesis to generate a `daily_shot_quota` integer and a list of `shots` values.
    - Drive the system through sequential submissions; assert the system accepts jobs while running total ≤ quota and rejects the first request that would push total > quota with `429`.
    - Tag: `Feature: control-plane-auth-idempotency, Property 3: quota monotonicity`

  - [x]* 10.3 Write unit tests for Quota Guard
    - Test: `used_shots + new_shots == daily_shot_quota` → accepted (boundary).
    - Test: `used_shots + new_shots == daily_shot_quota + 1` → `429`.
    - Test: ADMIN user → quota check still applies.
    - Test: `X-Quota-Reset` header value is UTC midnight of the following calendar day.
    - _Requirements: 4.1, 4.2, 4.5_

- [x] 11. Implement composite priority score calculator
  - [x] 11.1 Create `app/scoring.py`
    - Implement `compute_sjf_bonus(shots: int, payload_type: Optional[str]) -> int`:
      - Returns `SJF_BONUS_VALUE` (from config) if `shots <= SJF_SHOT_THRESHOLD` (from config) or `payload_type == 'calibration'`; otherwise `0`.
    - Implement `compute_composite_score(tier_weight: int, base_priority: int, sjf_bonus: int, queued_at_unix_ms: int) -> float`:
      - `effective_priority = tier_weight + base_priority + sjf_bonus`
      - `composite_score = (1000 - effective_priority) * 10**13 + queued_at_unix_ms`
      - Return `composite_score`.
    - `SJF_SHOT_THRESHOLD` and `SJF_BONUS_VALUE` must be read from config — no hardcoded magic numbers.
    - _Requirements: 6.4_

  - [x]* 11.2 Write property test for composite score ordering (Property 5)
    - **Property 5: Composite score ordering preserves priority and FIFO**
    - **Validates: Requirements 6.4**
    - Use Hypothesis `@given(st.tuples(st.integers(10,100), st.integers(1,100), st.integers(0,10), st.integers(0, 2**53)))` for two jobs A and B.
    - Assert: if `effective_priority(A) > effective_priority(B)` → `composite_score(A) < composite_score(B)`.
    - Assert: if `effective_priority(A) == effective_priority(B)` and `queued_at_ms(A) < queued_at_ms(B)` → `composite_score(A) < composite_score(B)`.
    - Tag: `Feature: control-plane-auth-idempotency, Property 5: composite score ordering preserves priority and FIFO`

- [x] 12. Implement POST /v1/jobs endpoint — Job Persister and Queue Ingester
  - [x] 12.1 Create `app/routes/jobs.py` — POST /v1/jobs route
    - Define Pydantic request model `JobSubmitRequest`: `payload: dict` (required), `shots: int = Field(1, ge=1, le=1_000_000)`, `base_priority: int = Field(10, ge=1, le=100)`, `required_qubits: int = Field(4, ge=1)`, `estimated_duration_ms: int = Field(500, ge=1)`, `scheduled_for: Optional[datetime] = None`.
    - Apply middleware chain in order: Auth Middleware → RBAC Enforcer → Idempotency Guard → Quota Guard.
    - Within the open transaction from Quota Guard, INSERT into `jobs`:
      - `id = gen_random_uuid()` (via asyncpg or `uuid.uuid4()`)
      - `user_id` from `request.state.user.id`
      - `status = 'QUEUED'` if `scheduled_for` is null or in the past; `status = 'DELAYED'` if `scheduled_for` is a future timestamp
      - `base_priority` clamped to `[1, 100]`
      - `required_qubits`, `shots`, `estimated_duration_ms`, `payload` (JSONB), `scheduled_for`, `queued_at = NOW()`
    - Commit the transaction.
    - If INSERT fails (any exception), roll back and return `500 INTERNAL_ERROR`; do NOT write to Redis.
    - _Requirements: 6.1, 6.2, 6.3, 6.5, 6.7_

  - [x] 12.2 Add Queue Ingester logic to POST /v1/jobs route
    - After the transaction commits, call `compute_composite_score` from `app/scoring.py` using `request.state.user.tier_weight`, `job.base_priority`, `sjf_bonus`, and `queued_at` converted to Unix milliseconds.
    - If `scheduled_for IS NULL`: `ZADD qpu:queue:ready composite_score job_id` via Redis client.
    - If `scheduled_for IS NOT NULL AND scheduled_for > NOW()`: `ZADD qpu:queue:delayed scheduled_for_unix_ms job_id`.
    - On Redis failure: log a warning with `job_id` and retry once; do not block the response — return `202 Accepted` regardless because the job row is durable in PostgreSQL.
    - Serialise the `202 Accepted` response body `{"job_id": str(job.id), "status": job.status}` as JSON and overwrite the idempotency Redis key with this value using `SET idempotency:{user_id}:{idempotency_key} <body> EX 86400`.
    - Return `202 Accepted` with body `{"job_id": str(job.id), "status": job.status}`.
    - _Requirements: 6.4, 6.5, 6.6, 6.8_

  - [x]* 12.3 Write property test for auth failure — no side effects (Property 4)
    - **Property 4: Auth failure short-circuits all downstream logic**
    - **Validates: Requirements 1.2, 1.3, 1.4, 2.3, 2.4, 2.5**
    - Use Hypothesis to generate requests with invalid/expired/revoked credentials targeting `POST /v1/jobs`.
    - After each request, assert: `jobs` table row count is unchanged, no Redis key was written, response status is `401`.
    - Tag: `Feature: control-plane-auth-idempotency, Property 4: auth failure short-circuits all downstream logic`

  - [x]* 12.4 Write property test for payload round-trip fidelity (Property 1)
    - **Property 1: Payload round-trip fidelity**
    - **Validates: Requirements 9.1, 9.2, 9.3**
    - Use `hypothesis.strategies.recursive` to generate arbitrary valid JSONB payloads (varying depth, key names, numeric types, arrays).
    - Submit via `POST /v1/jobs` (mocked PostgreSQL and Redis), read back the stored `payload` column via `GET /v1/jobs/{job_id}`, re-submit the returned payload, and assert the two stored `payload` columns are deeply equal.
    - Tag: `Feature: control-plane-auth-idempotency, Property 1: payload round-trip fidelity`

  - [x]* 12.5 Write unit tests for POST /v1/jobs
    - Test: valid request → `202`, row in `jobs` with `status='QUEUED'`, entry in `qpu:queue:ready` with correct composite score.
    - Test: `scheduled_for` in the future → `status='DELAYED'`, entry in `qpu:queue:delayed` scored by `scheduled_for_unix_ms`.
    - Test: missing `payload` field → `422 VALIDATION_ERROR` with `details` array.
    - Test: `shots` out of range → `422`.
    - Test: PostgreSQL INSERT fails → `500`, no Redis write.
    - Test: Redis `ZADD` fails after PG commit → `202` still returned.
    - _Requirements: 6.1, 6.2, 6.3, 6.5, 6.6, 6.7, 6.8_

- [x] 13. Implement GET /v1/jobs/{job_id} endpoint
  - [x] 13.1 Add GET /v1/jobs/{job_id} route to `app/routes/jobs.py`
    - Apply Auth Middleware and RBAC Enforcer (all roles allowed).
    - Run: `SELECT * FROM jobs WHERE id = $1` via asyncpg using the path parameter `job_id` as a UUID.
    - If not found, return `404 NOT_FOUND` with `{"error": "Job not found", "code": "NOT_FOUND"}`.
    - If `jobs.user_id != request.state.user.id` and `request.state.user.role != 'ADMIN'`, return `403 FORBIDDEN` with `{"error": "Access denied", "code": "FORBIDDEN"}`.
    - Build response dict from the jobs row; always include: `job_id`, `status`, `queued_at`, `started_at`, `completed_at`, `assigned_node_id`.
    - Include `result` only when `status == 'COMPLETED'`.
    - Include `error_message` and `retry_count` only when `status == 'FAILED'`.
    - Return `200 OK` with the response dict.
    - _Requirements: 7.1, 7.2, 7.3, 7.4, 7.5, 7.6, 7.7_

  - [x]* 13.2 Write unit tests for GET /v1/jobs/{job_id}
    - Test: owner fetches own job → `200` with correct fields.
    - Test: `ADMIN` fetches another user's job → `200`.
    - Test: `RESEARCHER` fetches another user's job → `403`.
    - Test: non-existent `job_id` → `404`.
    - Test: `status=COMPLETED` → `result` field present.
    - Test: `status=FAILED` → `error_message` and `retry_count` present.
    - Test: `status=QUEUED` → `result` absent, `error_message` absent.
    - _Requirements: 7.2, 7.3, 7.4, 7.5, 7.6, 7.7_

- [x] 14. Implement structured error response envelope and global exception handler
  - [x] 14.1 Create `app/errors.py` — error envelope and exception classes
    - Define `ErrorEnvelope(BaseModel)` with fields: `error: str`, `code: str`, `details: Optional[List[FieldError]] = None` where `FieldError` has `field: str` and `message: str`.
    - Define custom exception classes: `UnauthenticatedException`, `ForbiddenException`, `QuotaExceededException`, `NotFoundError`, `IdempotencyConflict`, `ServiceUnavailableError`.
    - Register a global FastAPI exception handler that catches all custom exceptions and maps them to the HTTP status code and `code` string in the error code registry (design.md error code registry table).
    - Register a handler for `RequestValidationError` that returns `422 VALIDATION_ERROR` with `details` list populated from Pydantic validation errors, mapping field paths to violation messages.
    - Register a catch-all handler for unhandled exceptions returning `500 INTERNAL_ERROR` without exposing stack traces or internal details.
    - _Requirements: 8.1, 8.2, 8.3, 8.5_

  - [x] 14.2 Add `X-User-Id` header injection middleware
    - Create a middleware that injects `X-User-Id: <users.id>` into all `4xx` and `5xx` responses when `request.state.user` is populated (i.e., authentication succeeded — omit on `401` where identity is unknown).
    - _Requirements: 8.4_

  - [x]* 14.3 Write unit tests for error response envelope
    - Test: each error code value maps to the correct HTTP status code.
    - Test: `422` response includes non-empty `details` array with `field` and `message` per violation.
    - Test: `401` response does NOT include `X-User-Id` header.
    - Test: `403` response DOES include `X-User-Id` header.
    - Test: unhandled exception → `500 INTERNAL_ERROR`, no stack trace in body.
    - _Requirements: 8.1, 8.2, 8.3, 8.4, 8.5_

- [x] 15. Checkpoint — Full middleware chain wired; all core tests passing
  - Ensure all tests pass, ask the user if questions arise.

- [x] 16. Wire FastAPI application and register routes
  - [x] 16.1 Create `app/main.py` — application entry point
    - Create the `FastAPI` app instance; include the `jobs` router from `app/routes/jobs.py`.
    - Register startup/shutdown event handlers that initialise and close the asyncpg pool and the Redis client.
    - Register the global exception handlers from `app/errors.py`.
    - Register the `X-User-Id` injection middleware from `app/middleware/`.
    - _Requirements: 6.6, 7.2_

  - [x] 16.2 Write integration test: full POST /v1/jobs happy path
    - Spin up real PostgreSQL and Redis via pytest fixtures (or Docker Compose).
    - Submit a valid JWT-authenticated `POST /v1/jobs` request.
    - Assert: `202` response with `job_id`; `jobs` row exists with `status='QUEUED'`; entry present in `qpu:queue:ready` with composite score = `(1000 - (tier_weight + base_priority + sjf_bonus)) * 10**13 + queued_at_unix_ms`.
    - Assert: second identical request with the same `Idempotency-Key` returns `202` with the same `job_id` and no second row in `jobs`.
    - _Requirements: 6.3, 6.4, 6.6, 5.3, 5.4_

  - [x]* 16.3 Write integration test: Redis failure during idempotency check → 503
    - Bring the Redis connection down before the `POST /v1/jobs` request.
    - Assert: `503 SERVICE_UNAVAILABLE` returned, zero rows in `jobs`.
    - _Requirements: 5.6_

  - [x]* 16.4 Write integration test: delayed job routing
    - Submit `POST /v1/jobs` with `scheduled_for` set 1 hour in the future.
    - Assert: row has `status='DELAYED'`; entry in `qpu:queue:delayed` scored by `scheduled_for_unix_ms`; `qpu:queue:ready` has no entry for the job.
    - _Requirements: 6.5_

  - [x]* 16.5 Write integration test: quota enforcement end-to-end
    - Set `users.daily_shot_quota = 100`; submit jobs summing to 90 shots → all accepted.
    - Submit a job requesting 20 shots → `429 QUOTA_EXCEEDED` with `X-Quota-Reset` header.
    - Assert: total accepted shots in `jobs` table ≤ 100.
    - _Requirements: 4.1, 4.2, 4.3_

- [x] 17. Final checkpoint — All tests passing
  - Ensure all tests pass, ask the user if questions arise.

---

## Optional Tasks

- [ ] 18. WebSocket/SSE status subscription endpoint
  - [ ]* 18.1 Add `GET /v1/jobs/{job_id}/stream` SSE endpoint to `app/routes/jobs.py`
    - Authenticate and ownership-check using the same auth/RBAC middleware.
    - Poll `jobs.status` every 2 seconds via asyncpg and push `text/event-stream` events until `status` reaches a terminal state (`COMPLETED`, `FAILED`, or `CANCELLED`).
    - _Requirements: 7.2 (observable transitions)_

- [ ] 19. Admin-only job cancellation endpoint
  - [ ]* 19.1 Add `PATCH /v1/jobs/{job_id}/cancel` to `app/routes/jobs.py`
    - Restrict to users where `role = 'ADMIN'` or `jobs.user_id == request.state.user.id` (owner can cancel own jobs).
    - Only cancel jobs with `status IN ('QUEUED', 'DELAYED')`; return `409 Conflict` for jobs in `RUNNING` or terminal states.
    - Run `UPDATE jobs SET status='CANCELLED' WHERE id = $1`; remove the entry from `qpu:queue:ready` or `qpu:queue:delayed` using `ZREM`.
    - _Requirements: 7.7 (CANCELLED status)_

- [ ] 20. OpenAPI schema generation
  - [ ]* 20.1 Add `response_model` and `responses` declarations to all route handlers for FastAPI's automatic OpenAPI export.
    - Export schema via `GET /openapi.json` (FastAPI default).
    - Add `tags`, `summary`, and `description` to each operation for readability.

---

## Notes

- Tasks marked with `*` are optional and can be skipped for a faster MVP.
- Each task references specific requirements for traceability.
- Property-based tests use Hypothesis; run with `pytest tests/property/ --hypothesis-seed=0`.
- Configuration constants (`SJF_SHOT_THRESHOLD`, `SJF_BONUS_VALUE`, `IDEMPOTENCY_TTL_SECONDS`) must come from `app/config.py` — never hardcoded in business logic.
- The quota SUM query and job INSERT share a single PostgreSQL transaction to prevent TOCTOU races.
- The idempotency key is scoped as `idempotency:{user_id}:{idempotency_key_value}` — not the bare key — so two users with the same header value cannot collide.
- `tier_weight` is always read from `users.tier_weight` (set at account creation); it is never derived from the role string at request time.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1"] },
    { "id": 1, "tasks": ["2.1", "2.2", "2.3", "2.4"] },
    { "id": 2, "tasks": ["3"] },
    { "id": 3, "tasks": ["4.1", "4.2"] },
    { "id": 4, "tasks": ["5.1"] },
    { "id": 5, "tasks": ["5.2", "6.1"] },
    { "id": 6, "tasks": ["6.2", "6.3", "7.1"] },
    { "id": 7, "tasks": ["7.2", "7.3", "8"] },
    { "id": 8, "tasks": ["9.1"] },
    { "id": 9, "tasks": ["9.2", "9.3", "10.1"] },
    { "id": 10, "tasks": ["10.2", "10.3", "11.1"] },
    { "id": 11, "tasks": ["11.2", "12.1"] },
    { "id": 12, "tasks": ["12.2"] },
    { "id": 13, "tasks": ["12.3", "12.4", "12.5", "13.1"] },
    { "id": 14, "tasks": ["13.2", "14.1"] },
    { "id": 15, "tasks": ["14.2"] },
    { "id": 16, "tasks": ["14.3", "15"] },
    { "id": 17, "tasks": ["16.1"] },
    { "id": 18, "tasks": ["16.2", "16.3", "16.4", "16.5"] },
    { "id": 19, "tasks": ["17"] },
    { "id": 20, "tasks": ["18.1", "19.1", "20.1"] }
  ]
}
```
