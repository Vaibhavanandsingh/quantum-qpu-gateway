# System Architecture: Control Plane vs. Execution Plane

## Control Plane

The Control Plane handles all synchronous, client-facing concerns. It runs in the API Gateway (FastAPI or Go) and is responsible for:

- **Authentication & RBAC** — validates JWT or API Key credentials and enforces role-based access.
- **Rate limiting & quota checks** — uses Redis token-bucket counters to enforce per-user request rates and daily shot quotas before any work is accepted.
- **Durable state persistence** — writes job metadata to PostgreSQL as the authoritative system of record.
- **Queue ingestion** — after persisting the job as `QUEUED`, pushes the job ID into Redis for the Execution Plane to consume.
- **Response** — immediately returns `202 Accepted` with a `job_id`; never waits for QPU execution.

## Execution & Dispatch Plane

The Execution Plane is fully asynchronous. It runs as background worker processes and handles:

- **Scheduler / Dispatcher worker** — dequeues jobs from Redis using the atomic Lua script, selects the optimal QPU node, and dispatches the HTTP/HTTPS POST payload to the node.
- **Priority aging sweeper** — runs every 5 seconds, promoting long-waiting jobs to prevent starvation.
- **Delayed-job promoter** — ticks `qpu:queue:delayed` and moves due jobs into `qpu:queue:ready`.
- **Health monitor** — tracks circuit breaker state, EWMA latency, and inflight counts per QPU node.
- **Retry / DLQ handler** — requeues transiently failed jobs with exponential backoff; moves exhausted jobs to `FAILED`.

## Job Lifecycle & Status Enums

A job progresses through the following states, stored in `jobs.status` (PostgreSQL) and reflected in Redis:

| Status | Meaning |
|---|---|
| `QUEUED` | Job accepted, persisted, enqueued in `qpu:queue:ready`. |
| `DELAYED` | Job has a future `scheduled_for` timestamp; sitting in `qpu:queue:delayed`. |
| `RUNNING` | Dispatcher has dequeued the job, incremented inflight counter, and sent the payload to a QPU node. |
| `COMPLETED` | QPU returned a successful JSON result; result stored in `jobs.result`. |
| `FAILED` | Job exhausted all retry attempts or encountered a non-retriable error. |
| `CANCELLED` | Job was explicitly cancelled by the user or admin before execution. |

State transitions flow: `QUEUED` → `RUNNING` → `COMPLETED | FAILED | CANCELLED`, or `DELAYED` → `QUEUED` → `RUNNING` → …

Clients can observe transitions by polling `GET /v1/jobs/{job_id}` or subscribing via WebSocket/SSE.

## Idempotency

Every mutating request must carry an `Idempotency-Key` header. The API Gateway performs a Redis `SETNX` on `idempotency:{key}` with a **24-hour TTL** before processing. If the key already exists, the original response is returned immediately without re-submitting to the queue. This prevents duplicate circuit executions on scarce hardware from client network retries.
