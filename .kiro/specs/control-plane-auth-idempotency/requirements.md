# Requirements Document

## Introduction

The Control Plane API is the synchronous, client-facing layer of the Quantum Hardware Access Gateway. It exposes two REST endpoints — `POST /v1/jobs` for circuit/optimization submission and `GET /v1/jobs/{job_id}` for status polling. The Control Plane authenticates every request (JWT or API Key), enforces RBAC role permissions, checks per-user daily shot quotas, persists durable job state in PostgreSQL, enqueues job IDs into Redis for the asynchronous Execution Plane, and returns immediately with `202 Accepted`. Idempotency is guaranteed via a client-supplied `Idempotency-Key` header backed by a Redis `SETNX` guard so that network retries cannot cause duplicate circuit submissions on scarce QPU hardware.

## Glossary

- **API_Gateway**: The Control Plane process (FastAPI or Go service) that handles all synchronous, client-facing HTTP requests.
- **Authenticator**: The component within the API_Gateway responsible for validating JWT bearer tokens and API Keys.
- **RBAC_Enforcer**: The component that maps authenticated identities to roles (`ADMIN`, `RESEARCHER`, `STANDARD`) and enforces access rules.
- **Quota_Guard**: The component that reads `users.daily_shot_quota` and sums today's submitted `jobs.shots` to gate new submissions.
- **Idempotency_Guard**: The component that performs `SETNX idempotency:{key}` in Redis before processing any mutating request.
- **Job_Persister**: The component that writes a new row to the `jobs` table in PostgreSQL and transitions its status.
- **Queue_Ingester**: The component that pushes a job ID into `qpu:queue:ready` (or `qpu:queue:delayed`) in Redis after the job row is committed.
- **Job**: A unit of quantum work described by a circuit, Ising Hamiltonian, or QUBO matrix payload submitted by a user.
- **JWT**: JSON Web Token bearer credential presented in the `Authorization: Bearer <token>` header.
- **API_Key**: A long-lived credential stored as a hashed value in `api_keys.key_hash`; presented by the client as a plain-text token and verified by prefix lookup then hash comparison.
- **tier_weight**: An integer stored on `users.tier_weight` reflecting the RBAC role's scheduling priority: `ADMIN`=100, `RESEARCHER`=50, `STANDARD`=10.
- **daily_shot_quota**: The maximum total number of shots a user may submit within a calendar day, stored in `users.daily_shot_quota`.
- **Idempotency-Key**: A client-supplied request header whose value is a unique string scoped to one logical operation; used to deduplicate retried requests.
- **composite_score**: The Redis ZSET score encoding effective priority and enqueue timestamp so that `ZPOPMIN` selects the highest-priority job first.
- **DLQ**: Dead Letter Queue — the destination for jobs that exhaust all retry attempts.

---

## Requirements

### Requirement 1: JWT Authentication

**User Story:** As an API client, I want to authenticate using a JWT bearer token, so that the gateway can verify my identity without requiring a database lookup on every request.

#### Acceptance Criteria

1. WHEN a request arrives with an `Authorization: Bearer <token>` header, THE Authenticator SHALL validate the JWT signature, issuer, audience, and expiry claims before allowing the request to proceed.
2. IF the JWT signature is invalid, THEN THE Authenticator SHALL return an HTTP 401 response with an error body describing the failure reason.
3. IF the JWT has expired, THEN THE Authenticator SHALL return an HTTP 401 response with an error body indicating token expiry.
4. IF the JWT claims do not include a valid `sub` (subject) that maps to an existing `users.id`, THEN THE Authenticator SHALL return an HTTP 401 response.
5. WHEN JWT validation succeeds, THE Authenticator SHALL extract the user identity and role from the token claims and make them available to downstream components within the same request context.

---

### Requirement 2: API Key Authentication

**User Story:** As an API client using long-lived credentials, I want to authenticate with an API Key, so that I can access the gateway from automated pipelines without managing short-lived tokens.

#### Acceptance Criteria

1. WHEN a request arrives with an `Authorization: ApiKey <token>` header, THE Authenticator SHALL extract the key prefix from the token and query `api_keys` where `key_prefix` matches.
2. WHEN a matching `api_keys` row is found, THE Authenticator SHALL hash the provided token and compare it against `api_keys.key_hash`; the request SHALL proceed only when the hashes match.
3. IF `api_keys.is_active` is `FALSE` for the matched row, THEN THE Authenticator SHALL return an HTTP 401 response indicating the key has been revoked.
4. IF `api_keys.expires_at` is non-null and `expires_at < NOW()`, THEN THE Authenticator SHALL return an HTTP 401 response indicating the key has expired.
5. IF no `api_keys` row matches the provided prefix, THEN THE Authenticator SHALL return an HTTP 401 response.
6. WHEN API Key validation succeeds, THE Authenticator SHALL load the associated `users` row via `api_keys.user_id` and make the user identity and role available to downstream components within the same request context.

---

### Requirement 3: RBAC Role Enforcement

**User Story:** As a system operator, I want role-based access control applied to every request, so that STANDARD users cannot perform administrative operations and scheduling priority reflects user tier.

#### Acceptance Criteria

1. THE RBAC_Enforcer SHALL recognise exactly three roles: `ADMIN`, `RESEARCHER`, and `STANDARD`, as defined in `users.role`.
2. WHEN a user is authenticated, THE RBAC_Enforcer SHALL read `users.tier_weight` from the database row; it SHALL NOT compute tier_weight dynamically from the role string at request time.
3. THE RBAC_Enforcer SHALL enforce that only users with role `ADMIN` may call administrative endpoints (e.g., node management, user management).
4. THE RBAC_Enforcer SHALL permit users with roles `ADMIN`, `RESEARCHER`, and `STANDARD` to submit jobs via `POST /v1/jobs` and query job status via `GET /v1/jobs/{job_id}`.
5. WHEN an authenticated user attempts an operation their role does not permit, THE RBAC_Enforcer SHALL return an HTTP 403 response with a message identifying the required role.
6. THE RBAC_Enforcer SHALL pass the authenticated user's `tier_weight` to the Job_Persister so it is available for composite score calculation at enqueue time.

---

### Requirement 4: Daily Shot Quota Enforcement

**User Story:** As a system operator, I want per-user daily shot quotas enforced at submission time, so that no single user can monopolise QPU shot capacity within a calendar day.

#### Acceptance Criteria

1. WHEN a `POST /v1/jobs` request is received, THE Quota_Guard SHALL sum `jobs.shots` for all jobs submitted by the authenticated user where `queued_at >= start of current UTC calendar day` before accepting the new job.
2. WHEN the sum of existing shots plus the new job's `shots` field exceeds `users.daily_shot_quota`, THE Quota_Guard SHALL return an HTTP 429 response with a body stating the current usage, the quota limit, and the UTC timestamp when the quota resets (start of the next calendar day).
3. WHEN the sum of existing shots plus the new job's `shots` field is within `users.daily_shot_quota`, THE Quota_Guard SHALL allow the request to proceed to job persistence.
4. THE Quota_Guard SHALL enforce the quota check atomically with the job submission: a job whose shots would exceed the quota SHALL NOT be persisted to the `jobs` table.
5. WHEN a user's role is `ADMIN`, THE Quota_Guard SHALL still apply the quota check using `users.daily_shot_quota` for that admin user's row.

---

### Requirement 5: Idempotent Job Submission

**User Story:** As an API client, I want duplicate job submissions with the same `Idempotency-Key` to return the original response, so that network retries cannot trigger multiple circuit executions on scarce QPU hardware.

#### Acceptance Criteria

1. THE API_Gateway SHALL require an `Idempotency-Key` header on every `POST /v1/jobs` request; if the header is absent, THE API_Gateway SHALL return an HTTP 400 response indicating the missing header.
2. WHEN a `POST /v1/jobs` request arrives with an `Idempotency-Key` value, THE Idempotency_Guard SHALL execute `SETNX idempotency:{key}` in Redis before performing any quota check, persistence, or enqueue operation.
3. WHEN `SETNX` returns 1 (key did not exist), THE Idempotency_Guard SHALL allow the request to proceed and SHALL store the serialised `202 Accepted` response as the value of `idempotency:{key}` with a TTL of 86400 seconds (24 hours).
4. WHEN `SETNX` returns 0 (key already exists), THE Idempotency_Guard SHALL return the stored original response body and status code immediately without re-running quota checks, re-persisting to PostgreSQL, or re-enqueuing into Redis.
5. THE Idempotency-Key value SHALL be scoped to the authenticated user: two different users submitting requests with identical `Idempotency-Key` header values SHALL be treated as independent operations.
6. IF the Redis operation for idempotency check fails due to a connectivity error, THEN THE API_Gateway SHALL return an HTTP 503 response rather than proceeding with a potentially duplicate submission.

---

### Requirement 6: Job Submission — POST /v1/jobs

**User Story:** As a quantum researcher, I want to submit a circuit or optimization payload and receive an immediate acknowledgement, so that I can queue work asynchronously without blocking my pipeline on QPU execution time.

#### Acceptance Criteria

1. WHEN an authenticated, quota-passing `POST /v1/jobs` request is received with a valid JSON body, THE API_Gateway SHALL validate that the body contains a `payload` field (JSONB-serialisable circuit, Ising Hamiltonian, or QUBO matrix) and a `shots` integer in the range 1–1,000,000.
2. WHEN the request body is invalid or missing required fields, THE API_Gateway SHALL return an HTTP 422 response with a structured error listing each invalid field and the reason.
3. WHEN all validations pass, THE Job_Persister SHALL insert a row into the `jobs` table with `status = 'QUEUED'`, `base_priority` from the request (defaulting to 10 if omitted, clamped to the range 1–100), `required_qubits` from the request (defaulting to 4 if omitted), `shots` from the request, `estimated_duration_ms` from the request (defaulting to 500 if omitted), `payload` from the request body, `user_id` from the authenticated identity, and `queued_at = NOW()`.
4. WHEN the `jobs` row is committed, THE Queue_Ingester SHALL push the job ID into `qpu:queue:ready` as a Redis ZSET entry scored by the composite score formula: `(1000 − effective_priority) × 10¹³ + enqueue_timestamp_ms`, where `effective_priority = users.tier_weight + jobs.base_priority + sjf_bonus`.
5. WHEN the request includes a non-null `scheduled_for` timestamp in the future, THE Job_Persister SHALL set `jobs.status = 'DELAYED'` and THE Queue_Ingester SHALL push the job ID into `qpu:queue:delayed` scored by the Unix epoch milliseconds of `scheduled_for` instead of `qpu:queue:ready`.
6. WHEN the job row is persisted and the queue entry is written, THE API_Gateway SHALL return an HTTP 202 Accepted response containing at minimum the `job_id` (UUID) and `status` fields; it SHALL NOT wait for QPU execution before responding.
7. IF the PostgreSQL write fails, THEN THE Job_Persister SHALL return an HTTP 500 response and SHALL NOT push any entry to Redis.
8. IF the Redis enqueue fails after a successful PostgreSQL commit, THEN THE Queue_Ingester SHALL log the failure and attempt a retry of the Redis write; the HTTP 202 response SHALL still be returned to the client with the persisted `job_id`.

---

### Requirement 7: Job Status Retrieval — GET /v1/jobs/{job_id}

**User Story:** As a quantum researcher, I want to poll the status and result of a submitted job, so that I can retrieve QPU output once execution completes.

#### Acceptance Criteria

1. WHEN an authenticated `GET /v1/jobs/{job_id}` request is received, THE API_Gateway SHALL query the `jobs` table for the row matching the provided `job_id` UUID.
2. WHEN the `jobs` row is found and the authenticated user's `users.id` matches `jobs.user_id`, THE API_Gateway SHALL return an HTTP 200 response containing `job_id`, `status`, `queued_at`, `started_at`, `completed_at`, `assigned_node_id`, and `result` (null when not yet completed).
3. IF no `jobs` row exists for the given `job_id`, THEN THE API_Gateway SHALL return an HTTP 404 response.
4. IF the authenticated user's `users.id` does not match `jobs.user_id` and the user's role is not `ADMIN`, THEN THE API_Gateway SHALL return an HTTP 403 response.
5. WHEN the job's `status` is `COMPLETED`, THE API_Gateway SHALL include the `jobs.result` JSONB field in the response body.
6. WHEN the job's `status` is `FAILED`, THE API_Gateway SHALL include the `jobs.error_message` field and `jobs.retry_count` in the response body.
7. THE API_Gateway SHALL reflect the canonical `status` values exactly as stored in `jobs.status`: one of `QUEUED`, `DELAYED`, `RUNNING`, `COMPLETED`, `FAILED`, or `CANCELLED`.

---

### Requirement 8: Request Validation and Error Responses

**User Story:** As an API client, I want consistent, structured error responses, so that my application can programmatically handle failures without parsing free-form error strings.

#### Acceptance Criteria

1. THE API_Gateway SHALL return all error responses as JSON objects with at minimum an `error` string field and a `code` string field that identifies the error class (e.g., `UNAUTHENTICATED`, `FORBIDDEN`, `QUOTA_EXCEEDED`, `INVALID_REQUEST`, `NOT_FOUND`, `IDEMPOTENCY_CONFLICT`).
2. WHEN request body parsing fails due to malformed JSON, THE API_Gateway SHALL return an HTTP 400 response with `code = 'INVALID_REQUEST'`.
3. WHEN field-level validation fails (missing required fields, out-of-range values), THE API_Gateway SHALL return an HTTP 422 response with a `details` array listing each field name and violation message.
4. THE API_Gateway SHALL propagate the authenticated user's `users.id` as a `X-User-Id` field in all 4xx and 5xx response headers to facilitate server-side log correlation.
5. IF an unhandled internal error occurs, THEN THE API_Gateway SHALL return an HTTP 500 response with `code = 'INTERNAL_ERROR'` and SHALL NOT expose stack traces or internal implementation details in the response body.

---

### Requirement 9: Payload Serialisation Round-Trip Integrity

**User Story:** As a system operator, I want circuit payloads serialised to PostgreSQL and deserialised back to produce equivalent structures, so that job result retrieval never corrupts the original submission data.

#### Acceptance Criteria

1. WHEN a `payload` JSONB value is written to `jobs.payload` during job submission, THE Job_Persister SHALL store it without modification.
2. WHEN `jobs.payload` is read back via `GET /v1/jobs/{job_id}`, THE API_Gateway SHALL return a JSON structure semantically equivalent to the originally submitted payload.
3. FOR ALL valid payload objects submitted via `POST /v1/jobs`, parsing the returned payload from `GET /v1/jobs/{job_id}` and re-submitting it SHALL produce a job with an equivalent payload stored in PostgreSQL (round-trip property).
4. WHEN a `result` JSONB value is written to `jobs.result` by the Execution Plane and subsequently read via `GET /v1/jobs/{job_id}`, THE API_Gateway SHALL return the result without modification or truncation.
