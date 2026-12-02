# Job Scheduling, Prioritisation & Load Balancing

## RBAC Tier Weights

User roles map to fixed integer weights used in priority scoring:

| Role | `tier_weight` |
|---|---|
| `ADMIN` | 100 |
| `RESEARCHER` | 50 |
| `STANDARD` | 10 |

Store `tier_weight` on the `users` row at account creation. Never compute it dynamically from the role string at dispatch time.

---

## Composite Priority Score

All ready jobs live in `qpu:queue:ready` as a ZSET. The score encodes priority and enqueue time into a single `float64` so `ZPOPMIN` correctly selects the highest-priority job while preserving strict FIFO order within the same priority tier:

```
score = (1000 − effective_priority) × 10¹³ + enqueue_timestamp_ms

effective_priority = user.tier_weight + job.base_priority + sjf_bonus
```

- `user.tier_weight` — from the RBAC table above.
- `job.base_priority` — user-requested value, 1–100, stored in `jobs.base_priority`.
- `sjf_bonus` — Shortest-Job-First bonus (see below).

Lower score = higher queue priority (ZSET ascending order, `ZPOPMIN`).

### Shortest-Job-First (SJF) Bonus

Award a fixed `+5` bonus to jobs with low shot counts or calibration-class payloads. This prevents rapid diagnostic circuits from stalling behind long optimization batches. The threshold and bonus value are configuration constants, not hardcoded magic numbers.

---

## Starvation Prevention — Priority Aging

A background sweeper runs every **5 seconds**. For every job in `qpu:queue:ready` that has been waiting longer than **30 seconds**, the sweeper decrements the ZSET score by a fixed aging factor multiplied by elapsed seconds since the threshold was crossed. This causes low-priority `STANDARD` jobs to climb the queue steadily, bounding their worst-case wait time.

Implementation notes:
- The sweeper reads the full ZSET with `ZRANGE … WITHSCORES`, recomputes adjusted scores, and applies `ZADD … XX` updates in a pipeline.
- Do not use a Lua script for the sweeper; it is not an atomic hot path and may touch many keys.

---

## Delayed Execution

Jobs submitted with a non-null `scheduled_for` timestamp are written to `qpu:queue:delayed` (scored by Unix epoch ms of `scheduled_for`) instead of `qpu:queue:ready`.

A ticker process runs continuously and promotes due jobs:

```
ZRANGEBYSCORE qpu:queue:delayed -inf <now_ms>
```

For each returned job ID, the ticker moves the entry atomically from `qpu:queue:delayed` into `qpu:queue:ready` (computing a fresh composite score) and updates `jobs.status` from `DELAYED` → `QUEUED` in PostgreSQL.

---

## Per-User Concurrency Cap

Before dispatching a job, the dispatcher checks the user's active job count in `ratelimit:{user_id}`. If the count equals `users.max_concurrent_jobs`, the dispatcher **skips** that job and moves to the next eligible entry in the queue — it does not block or requeue the job. The skipped job remains in `qpu:queue:ready` and will be reconsidered on the next dispatch loop iteration.

---

## Load Balancing — Capability-Aware Weighted Least-Connections + EWMA

### Step 1 — Capability Filtering

Exclude any QPU node where:
- `node.max_qubits < job.required_qubits`
- `node.status != 'HEALTHY'`
- `cb.state == 'OPEN'` (circuit breaker tripped)

### Step 2 — Node Cost Scoring

Among eligible nodes that have spare capacity (`inflight_i < max_concurrency_i`), select the node minimising:

```
cost_i = ((inflight_i + 1) / weight_i) × ewma_latency_ms_i
```

- `inflight_i` — from `qpu:node:{id}:inflight` (atomic Redis integer counter).
- `weight_i` — from `qpu_nodes.weight` (static provisioning weight).
- `ewma_latency_ms_i` — exponentially weighted moving average of observed round-trip latency for the node. Update after every completed dispatch: `ewma = α × sample + (1 − α) × ewma`, with α = 0.2 as the default smoothing factor.

Store the EWMA value in `qpu:node:{id}:cb` as an additional hash field (`ewma_latency_ms`) so it is co-located with other node health data.

### Step 3 — Atomic Dequeue & Lease (Lua Script)

A single Redis Lua script executed with `EVAL` performs all of the following atomically:

1. `ZPOPMIN qpu:queue:ready` — pop the highest-priority job.
2. `INCR qpu:node:{id}:inflight` — increment the selected node's inflight counter.
3. `INCR` the user's active job counter in `ratelimit:{user_id}`.
4. `ZADD qpu:processing <lease_expires_at_ms> <job_id>` — record a **30-second** visibility lease.

If any step fails, the script must roll back via compensating commands before returning an error. Never partially apply these side effects.

---

## Circuit Breaker & Retry Rules

### Circuit Breaker

State is stored in `qpu:node:{id}:cb` (Redis Hash):

| Field | Values |
|---|---|
| `state` | `CLOSED` / `OPEN` / `HALF_OPEN` |
| `failure_count` | integer |
| `reset_at` | Unix ms timestamp |

Transitions:

- **CLOSED → OPEN**: 3 consecutive HTTP 503 responses or timeout errors from the node. Set `reset_at = now + 15 000 ms`.
- **OPEN → HALF_OPEN**: When `now >= reset_at`, allow a single probe request.
- **HALF_OPEN → CLOSED**: Probe succeeds. Reset `failure_count = 0`.
- **HALF_OPEN → OPEN**: Probe fails. Set a new `reset_at`.

While a node's circuit breaker is `OPEN`, the capability filter (Step 1 above) excludes it from routing.

### Exponential Backoff Retries

On a transient failure (non-permanent HTTP error or timeout), requeue the job with:

```
backoff_ms = 2^retry_count seconds (in ms) + random_jitter_ms
```

Increment `jobs.retry_count`. Maximum **3 attempts** total. After the third failure, set `jobs.status = 'FAILED'` and move the job to the Dead Letter Queue (DLQ) for manual inspection.

Non-retriable errors (e.g., malformed payload rejected by QPU with 4xx) must go directly to `FAILED` without retrying.
