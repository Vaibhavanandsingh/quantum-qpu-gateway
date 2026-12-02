# Design Document: Redis Priority Scheduler

## Overview

The Redis Priority Scheduler is the job-ordering and dispatch-readiness subsystem of the Quantum Hardware Access Gateway (QHAG). It governs how jobs move from submission through two Redis queues (`qpu:queue:ready` and `qpu:queue:delayed`) into active dispatch, enforcing composite priority ordering, Shortest-Job-First (SJF) preferences, starvation prevention through priority aging, delayed execution, and per-user concurrency limits.

The subsystem is decomposed into five collaborating units:

- **Scorer** — computes `composite_score` and places job IDs into the appropriate Redis queue at submission time.
- **Aging Sweeper** — a background process running every `AGING_INTERVAL_SECONDS` that decrements scores for long-waiting jobs to prevent indefinite starvation.
- **Delayed-Job Ticker** — a background process that promotes past-due jobs from `qpu:queue:delayed` into `qpu:queue:ready` with freshly computed scores.
- **Dispatcher Loop** — dequeues the highest-priority job, enforces per-user concurrency caps, and executes an atomic Redis Lua script to acquire a dispatch lease.
- **Concurrency Guard** — a check inside the Dispatcher Loop that reads `ratelimit:{user_id}` and skips jobs whose user is at their concurrency ceiling.

All scheduling decisions are encoded as a single `float64` ZSET score so that `ZPOPMIN` on `qpu:queue:ready` always returns the globally highest-priority job without additional application-level sorting.

---

## Architecture

### Component Diagram

```mermaid
graph TD
    subgraph Control Plane
        API[API Gateway]
        PG[(PostgreSQL\njobs · users)]
        SCR[Scorer Module]
    end

    subgraph Redis
        RDY["qpu:queue:ready\n(ZSET — composite score)"]
        DLY["qpu:queue:delayed\n(ZSET — scheduled_for ms)"]
        PROC["qpu:processing\n(ZSET — lease_expires_at ms)"]
        INF["qpu:node:{id}:inflight\n(String counter)"]
        RL["ratelimit:{user_id}\n(Hash — active_count)"]
    end

    subgraph Execution Plane
        DISP[Dispatcher Loop]
        SWP[Aging Sweeper]
        TICK[Delayed-Job Ticker]
        LUA[Lua Dequeue+Lease Script]
    end

    API -->|persist job| PG
    API -->|enqueue job| SCR
    SCR -->|ZADD composite_score| RDY
    SCR -->|ZADD scheduled_for_ms| DLY

    TICK -->|ZRANGEBYSCORE -inf now| DLY
    TICK -->|ZREM + ZADD fresh_score| RDY
    TICK -->|UPDATE status=QUEUED| PG

    SWP -->|ZRANGE WITHSCORES| RDY
    SWP -->|ZADD XX pipeline| RDY

    DISP -->|HGET active_count| RL
    DISP -->|EVAL Lua| LUA
    LUA -->|ZPOPMIN| RDY
    LUA -->|INCR| INF
    LUA -->|INCR active_count| RL
    LUA -->|ZADD lease| PROC
    DISP -->|UPDATE status=RUNNING| PG
```

### Key Architectural Decisions

**Single-score encoding.** Encoding both priority and FIFO position into one `float64` avoids a secondary sort pass in the Dispatcher and lets Redis handle ordering natively. The scale factor of `10¹³` provides enough headroom for millisecond timestamps (current Unix ms ≈ 1.7 × 10¹²) without overflowing `float64` precision for the full range of `effective_priority` (1–210).

**Job IDs only in Redis.** Circuit payloads are stored exclusively in `jobs.payload` (PostgreSQL). Redis members contain only UUID strings, keeping queue memory bounded and avoiding serialization complexity in the Lua script.

**Lua atomicity for dequeue+lease.** The dispatcher's dequeue, inflight increment, rate-limit increment, and lease write must be atomic to prevent double-dispatch under concurrent workers. A Redis Lua script executed via `EVAL` satisfies this; the aging sweeper, which is not a hot path and may touch many keys, explicitly uses a pipeline instead.

**Aging via pipeline, not Lua.** The sweeper touches every waiting job in `qpu:queue:ready`. Running that inside a Lua script would block Redis for its entire duration. A pipelined `ZADD … XX` batch avoids that contention at the cost of non-atomicity, which is acceptable because aging is a best-effort starvation-prevention mechanism.

---

## Components and Interfaces

### Scorer Module

The Scorer is called synchronously from the API Gateway after a job row has been persisted to PostgreSQL.

```python
def enqueue_job(job: Job, user: User, config: SchedulerConfig) -> None:
    """
    Compute composite_score and push job_id into the appropriate Redis ZSET.
    Raises ValueError if job.base_priority is outside [1, 100].
    """
```

Internal helpers:

```python
def compute_sjf_bonus(job: Job, config: SchedulerConfig) -> int:
    """
    Returns config.SJF_BONUS_VALUE if:
      - job.shots <= config.SJF_SHOT_THRESHOLD, OR
      - job.payload indicates a calibration-class circuit.
    Returns 0 otherwise.
    The bonus is applied at most once regardless of how many criteria match.
    """

def compute_effective_priority(user: User, job: Job, config: SchedulerConfig) -> int:
    """
    effective_priority = user.tier_weight + job.base_priority + compute_sjf_bonus(job, config)
    """

def compute_composite_score(user: User, job: Job, enqueue_ts_ms: int,
                             config: SchedulerConfig) -> float:
    """
    composite_score = (1000 - effective_priority) * 10**13 + enqueue_ts_ms
    """
```

### Aging Sweeper

Runs as a long-lived background coroutine or thread on `AGING_INTERVAL_SECONDS`.

```python
def aging_sweep(redis_client, config: SchedulerConfig, clock: Callable[[], int]) -> int:
    """
    Reads qpu:queue:ready, decrements scores for over-threshold jobs, and
    writes updates back via ZADD XX pipeline.
    Returns the number of jobs whose score was updated.
    """
```

The sweeper extracts `enqueue_timestamp_ms` from each score by reversing the encoding: `enqueue_ts_ms = score % 10**13`. This works because the timestamp component occupies the low-order digits and cannot exceed `10**13` for any foreseeable Unix timestamp.

### Delayed-Job Ticker

Runs as a continuous loop with a configurable tick interval.

```python
def delayed_tick(redis_client, pg_conn, config: SchedulerConfig,
                 clock: Callable[[], int]) -> int:
    """
    Promotes all due jobs from qpu:queue:delayed to qpu:queue:ready.
    Returns the number of jobs promoted.
    """
```

Each promotion is an atomic Redis transaction (`MULTI/EXEC` or a small Lua script) followed by a PostgreSQL status update. If the Redis move succeeds but the PostgreSQL update fails, a retry on the next tick is safe: the job is already in `qpu:queue:ready` and will be dispatched; the PostgreSQL row will show `DELAYED` briefly but converges to `QUEUED` on retry.

### Dispatcher Loop

```python
def dispatch_loop(redis_client, pg_conn, node_selector, config: SchedulerConfig) -> None:
    """
    Continuous loop:
      1. Peek at the top-N jobs in qpu:queue:ready (non-destructive ZRANGE).
      2. For each candidate, check per-user concurrency cap.
      3. For the first non-capped job, run the atomic Lua dequeue+lease script.
      4. Dispatch job payload to the selected QPU node.
      5. On success: update jobs.status = RUNNING.
      6. On failure: apply retry/DLQ logic.
    """
```

### Atomic Lua Dequeue+Lease Script

```lua
-- Keys: KEYS[1]=qpu:queue:ready, KEYS[2]=qpu:node:{id}:inflight,
--       KEYS[3]=ratelimit:{user_id}, KEYS[4]=qpu:processing
-- Args: ARGV[1]=lease_expires_at_ms, ARGV[2]=node_id (for rollback context)

local result = redis.call('ZPOPMIN', KEYS[1])
if #result == 0 then return {err='EMPTY_QUEUE'} end

local job_id = result[1]

local ok1, ok2, ok3
ok1 = redis.call('INCR', KEYS[2])
ok2 = redis.call('HINCRBY', KEYS[3], 'active_count', 1)
ok3 = redis.call('ZADD', KEYS[4], ARGV[1], job_id)

-- Rollback on any failure (Redis commands inside Lua do not raise by default;
-- compensating commands are issued explicitly)
if not ok1 or not ok2 or not ok3 then
    redis.call('ZADD', KEYS[1], result[2], job_id)   -- re-insert with original score
    redis.call('DECR', KEYS[2])
    redis.call('HINCRBY', KEYS[3], 'active_count', -1)
    redis.call('ZREM', KEYS[4], job_id)
    return {err='DEQUEUE_FAILED'}
end

return job_id
```

---

## Data Models

### Configuration Constants

All scheduling tunables are loaded from environment variables or a configuration file at process startup. They are never hardcoded.

| Constant | Type | Default | Description |
|---|---|---|---|
| `SJF_SHOT_THRESHOLD` | `int` | `100` | Jobs with `shots <= threshold` receive the SJF bonus. |
| `SJF_BONUS_VALUE` | `int` | `5` | Priority bonus added to `effective_priority` for qualifying jobs. |
| `AGING_INTERVAL_SECONDS` | `float` | `5.0` | How frequently the Aging Sweeper runs. |
| `AGING_THRESHOLD_SECONDS` | `float` | `30.0` | Minimum wait time before a job becomes eligible for score aging. |
| `AGING_FACTOR` | `float` | `1.0` | Score decrement per elapsed second beyond the aging threshold. |
| `DISPATCH_LEASE_MS` | `int` | `30000` | Visibility lease duration for in-flight jobs (ms). |
| `EWMA_ALPHA` | `float` | `0.2` | Smoothing factor for node latency EWMA. |

### In-Memory Structures (passed between functions)

```python
@dataclass
class SchedulerConfig:
    sjf_shot_threshold: int
    sjf_bonus_value: int
    aging_interval_seconds: float
    aging_threshold_seconds: float
    aging_factor: float
    dispatch_lease_ms: int
    ewma_alpha: float

@dataclass
class JobQueueEntry:
    job_id: str           # UUID string
    score: float          # composite_score in qpu:queue:ready
    enqueue_ts_ms: int    # extracted from score for aging / FIFO checks
```

### Redis Key Reference (Scheduler-Relevant Subset)

| Key | Type | Written by | Read by |
|---|---|---|---|
| `qpu:queue:ready` | ZSET | Scorer, Delayed Ticker, Aging Sweeper | Dispatcher (ZRANGE peek + Lua ZPOPMIN) |
| `qpu:queue:delayed` | ZSET | Scorer | Delayed Ticker |
| `qpu:processing` | ZSET | Lua dequeue script | Dispatcher (lease expiry reclaim) |
| `qpu:node:{id}:inflight` | String (int) | Lua dequeue script | Node selector (cost scoring) |
| `ratelimit:{user_id}` | Hash | Lua dequeue script, completion handler | Dispatcher (concurrency cap check) |

### PostgreSQL Interaction Points

| Operation | Table | Fields touched |
|---|---|---|
| Read user tier & concurrency limit | `users` | `tier_weight`, `max_concurrent_jobs` |
| Read original enqueue time for retry | `jobs` | `queued_at` |
| Update delayed → queued on promotion | `jobs` | `status` |
| Update queued → running on dispatch | `jobs` | `status`, `assigned_node_id`, `started_at` |

---

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

### Property 1: Score strictly encodes priority order

*For any* two jobs A and B, if `effective_priority(A) > effective_priority(B)` then `composite_score(A) < composite_score(B)`, regardless of their enqueue timestamps.

**Validates: Requirements 1.1, 1.2, 2.4**

### Property 2: FIFO ordering within equal priority tier

*For any* two jobs A and B where `effective_priority(A) == effective_priority(B)`, if `enqueue_timestamp_ms(A) < enqueue_timestamp_ms(B)` then `composite_score(A) < composite_score(B)`.

**Validates: Requirements 1.5**

### Property 3: ADMIN always scores lower than STANDARD at equal base priority

*For any* `base_priority` in [1, 100] and any `sjf_bonus` value, the composite score computed for an ADMIN user is strictly less than the composite score computed for a STANDARD user with the same `base_priority` and `sjf_bonus`.

**Validates: Requirements 2.1, 2.4**

### Property 4: SJF bonus is applied at most once

*For any* job that qualifies for the SJF bonus on both the shot-count criterion and the calibration-class criterion simultaneously, `compute_sjf_bonus` returns exactly `SJF_BONUS_VALUE`, not `2 × SJF_BONUS_VALUE`.

**Validates: Requirements 3.1, 3.2, 3.5**

### Property 5: Ineligible jobs receive zero SJF bonus

*For any* job where `shots > SJF_SHOT_THRESHOLD` and the payload is not calibration-class, `compute_sjf_bonus` returns `0`.

**Validates: Requirements 3.4**

### Property 6: Aging strictly decrements scores, never increments

*For any* job entry in `qpu:queue:ready` whose elapsed wait time exceeds `AGING_THRESHOLD_SECONDS`, the score after one sweep pass is strictly less than or equal to the score before the sweep. No job's score is increased by the sweeper.

**Validates: Requirements 4.2**

### Property 7: Aging sweep preserves queue membership

*For any* set of N entries in `qpu:queue:ready` before a sweep, the set has exactly N entries after the sweep — the sweeper never inserts or removes members.

**Validates: Requirements 4.6**

### Property 8: Delayed jobs are absent from the ready queue at enqueue time

*For any* job submitted with a non-null `scheduled_for` timestamp, the job ID is not present in `qpu:queue:ready` immediately after enqueueing.

**Validates: Requirements 5.1, 5.2**

### Property 9: Promoted delayed jobs carry a score anchored to promotion time

*For any* delayed job promoted by the Delayed Ticker, the `composite_score` written to `qpu:queue:ready` equals `compute_composite_score` evaluated with `enqueue_ts_ms` set to the promotion wall-clock time, not to `scheduled_for`.

**Validates: Requirements 5.4, 7.3**

### Property 10: Concurrency cap keeps active count bounded

*For any* user with `max_concurrent_jobs = N`, the value of `ratelimit:{user_id}.active_count` never exceeds N under any sequence of dispatch and completion events.

**Validates: Requirements 6.2, 6.3, 6.6**

### Property 11: Retried jobs preserve original FIFO position

*For any* job that is requeued after a transient failure, the `composite_score` assigned at retry time uses `jobs.queued_at` as `enqueue_timestamp_ms`, producing the same FIFO position the job had before the failure.

**Validates: Requirements 7.1, 7.2**

---

## Error Handling

### Score Computation Errors

| Error condition | Handling |
|---|---|
| `job.base_priority` outside [1, 100] | Raise `ValueError` before any Redis write; the API Gateway returns `400 Bad Request`. |
| `user.tier_weight` missing or zero | Log and default to the STANDARD weight (10); alert the on-call operator. Never block enqueue. |
| Redis `ZADD` failure during enqueue | Propagate exception to the API Gateway; PostgreSQL row is already written as `QUEUED`. A reconciliation job periodically scans for `QUEUED` jobs not present in Redis and re-enqueues them. |

### Aging Sweeper Errors

| Error condition | Handling |
|---|---|
| Redis connection failure during sweep | Log error, skip the sweep cycle, retry on next interval. No job state is corrupted because the pipeline was not sent. |
| Unexpected score format (score < `10¹³`) | Skip that entry and log a warning; indicates a foreign entry or score corruption. |
| Pipeline partial failure | Idempotent: on the next sweep cycle, affected jobs will receive another aging decrement. Slight over-aging is acceptable; under-aging is bounded by the sweep interval. |

### Delayed Ticker Errors

| Error condition | Handling |
|---|---|
| Redis move succeeds but PostgreSQL update fails | Ticker retries the PostgreSQL update on the next tick; the job is already runnable in `qpu:queue:ready`. The status shows `DELAYED` briefly. |
| PostgreSQL update succeeds but Redis `ZADD` fails | The ticker retries on the next tick. `ZRANGEBYSCORE` will return the job again (it is still in `qpu:queue:delayed`). The PostgreSQL update is idempotent if status is already `QUEUED`. |
| `ZRANGEBYSCORE` returns a job ID no longer in PostgreSQL | Log warning, remove from `qpu:queue:delayed` as a dangling reference. |

### Dispatcher Errors

| Error condition | Handling |
|---|---|
| Lua script returns `EMPTY_QUEUE` | Dispatcher sleeps for a configurable backoff interval before retrying. |
| Lua script returns `DEQUEUE_FAILED` | Dispatcher logs the error and retries the full dispatch loop. The job remains in `qpu:queue:ready`. |
| All nodes filtered out (capability or circuit breaker) | Dispatcher backs off; the job remains in `qpu:queue:ready` until a node becomes eligible. |
| QPU node returns transient error (503, timeout) | Requeue job with exponential backoff (`2^retry_count` seconds + jitter); increment `jobs.retry_count`. After 3 attempts, set `jobs.status = 'FAILED'` and move to the DLQ. |
| QPU node returns non-retriable error (4xx) | Set `jobs.status = 'FAILED'` immediately. No retry. |

### Lease Expiry Reclaim

A separate reclaim process periodically scans `qpu:processing` for entries where `lease_expires_at_ms < now_ms`. For each expired lease, it re-inserts the job into `qpu:queue:ready` with its original priority score and decrements `qpu:node:{id}:inflight`. This handles crashed dispatcher workers without data loss.

---

## Sequence Diagrams

### Enqueue Path

```mermaid
sequenceDiagram
    participant API as API Gateway
    participant PG as PostgreSQL
    participant SCR as Scorer
    participant RDY as qpu:queue:ready
    participant DLY as qpu:queue:delayed

    API->>PG: INSERT INTO jobs (status='QUEUED'/'DELAYED', queued_at=now)
    API->>SCR: enqueue_job(job, user, config)
    SCR->>SCR: compute_sjf_bonus(job)
    SCR->>SCR: compute_effective_priority(user, job)
    alt scheduled_for IS NULL
        SCR->>SCR: composite_score = (1000 - ep) × 10¹³ + now_ms
        SCR->>RDY: ZADD composite_score job_id
    else scheduled_for IS NOT NULL
        SCR->>DLY: ZADD scheduled_for_ms job_id
        SCR->>PG: UPDATE jobs SET status='DELAYED'
    end
    SCR-->>API: enqueue complete
    API-->>Client: 202 Accepted { job_id }
```

### Dispatch Loop

```mermaid
sequenceDiagram
    participant DISP as Dispatcher Loop
    participant RL as ratelimit:{user_id}
    participant LUA as Lua Script
    participant RDY as qpu:queue:ready
    participant INF as inflight counter
    participant PROC as qpu:processing
    participant QPU as QPU Node
    participant PG as PostgreSQL

    loop Every dispatch iteration
        DISP->>RDY: ZRANGE 0 N-1 WITHSCORES (peek)
        loop For each candidate job
            DISP->>PG: SELECT max_concurrent_jobs FROM users WHERE id=user_id
            DISP->>RL: HGET ratelimit:{user_id} active_count
            alt active_count == max_concurrent_jobs
                DISP->>DISP: skip — move to next candidate
            else under cap
                DISP->>LUA: EVAL dequeue_lease_script
                LUA->>RDY: ZPOPMIN
                LUA->>INF: INCR qpu:node:{id}:inflight
                LUA->>RL: HINCRBY active_count +1
                LUA->>PROC: ZADD lease_expires_at job_id
                LUA-->>DISP: job_id
                DISP->>PG: UPDATE jobs SET status='RUNNING', assigned_node_id, started_at
                DISP->>QPU: POST /execute { payload }
                break
            end
        end
    end
```

### Aging Sweeper

```mermaid
sequenceDiagram
    participant SWP as Aging Sweeper
    participant RDY as qpu:queue:ready

    loop Every AGING_INTERVAL_SECONDS
        SWP->>RDY: ZRANGE 0 -1 WITHSCORES
        RDY-->>SWP: [(job_id, score), ...]
        loop For each (job_id, score)
            SWP->>SWP: enqueue_ts_ms = score % 10¹³
            SWP->>SWP: elapsed = now_ms - enqueue_ts_ms (in seconds)
            alt elapsed > AGING_THRESHOLD_SECONDS
                SWP->>SWP: new_score = score - AGING_FACTOR × (elapsed - threshold)
                SWP->>SWP: add (job_id, new_score) to pipeline batch
            end
        end
        SWP->>RDY: Pipeline: ZADD XX new_score job_id (for each updated entry)
    end
```

### Delayed-Job Ticker

```mermaid
sequenceDiagram
    participant TICK as Delayed Ticker
    participant DLY as qpu:queue:delayed
    participant RDY as qpu:queue:ready
    participant PG as PostgreSQL

    loop Continuous
        TICK->>DLY: ZRANGEBYSCORE -inf now_ms
        DLY-->>TICK: [job_id, ...]
        loop For each due job_id
            TICK->>PG: SELECT queued_at, user_id, base_priority, shots, payload FROM jobs
            TICK->>TICK: promotion_ts_ms = now_ms
            TICK->>TICK: fresh_score = compute_composite_score(user, job, promotion_ts_ms)
            TICK->>DLY: ZREM job_id  (atomic MULTI/EXEC block)
            TICK->>RDY: ZADD fresh_score job_id
            TICK->>PG: UPDATE jobs SET status='QUEUED' WHERE id=job_id AND status='DELAYED'
        end
    end
```

---

## Testing Strategy

### Unit Tests

Unit tests cover deterministic, example-based behavior for each module:

- **Scorer**: Verify `compute_composite_score` for known (user, job) inputs. Verify `compute_sjf_bonus` returns `0` for ineligible jobs and `SJF_BONUS_VALUE` for eligible ones, including the double-qualification case. Verify `enqueue_job` calls `ZADD` with the job ID only (not the payload).
- **Aging Sweeper**: Verify score adjustment arithmetic for specific elapsed values above and below `AGING_THRESHOLD_SECONDS`. Verify the sweeper emits `ZADD XX` and not `ZADD` without the flag.
- **Delayed Ticker**: Verify promotion uses promotion timestamp, not `scheduled_for`. Verify status update uses `AND status='DELAYED'` guard.
- **Dispatcher**: Verify that a user at their concurrency cap causes the dispatcher to advance to the next candidate. Verify the Lua script is called with the correct key list.

### Property-Based Tests

Property tests are written using **Hypothesis** (Python). Each test runs a minimum of 100 iterations. Tests are tagged with the design property they validate.

**Feature: redis-priority-scheduler**

```
Property 1: Score strictly encodes priority order
  Tag: Feature: redis-priority-scheduler, Property 1: score strictly encodes priority order
  Generate: two (user, job) pairs with distinct effective_priority values
  Assert: higher effective_priority → lower composite_score

Property 2: FIFO ordering within equal priority tier
  Tag: Feature: redis-priority-scheduler, Property 2: FIFO ordering within equal priority tier
  Generate: two (user, job) pairs with identical effective_priority, distinct enqueue_ts_ms
  Assert: earlier timestamp → lower score

Property 3: ADMIN always scores lower than STANDARD at equal base priority
  Tag: Feature: redis-priority-scheduler, Property 3: ADMIN always scores lower than STANDARD
  Generate: base_priority in [1,100], sjf_bonus in {0, SJF_BONUS_VALUE}
  Assert: score(ADMIN, bp, bonus) < score(STANDARD, bp, bonus)

Property 4: SJF bonus is applied at most once
  Tag: Feature: redis-priority-scheduler, Property 4: SJF bonus applied at most once
  Generate: jobs qualifying on both shot-count and calibration criteria
  Assert: compute_sjf_bonus(job) == SJF_BONUS_VALUE (not 2×)

Property 5: Ineligible jobs receive zero SJF bonus
  Tag: Feature: redis-priority-scheduler, Property 5: ineligible jobs receive zero SJF bonus
  Generate: jobs with shots > SJF_SHOT_THRESHOLD and non-calibration payload
  Assert: compute_sjf_bonus(job) == 0

Property 6: Aging strictly decrements scores
  Tag: Feature: redis-priority-scheduler, Property 6: aging strictly decrements scores
  Generate: (score, enqueue_ts_ms, current_time_ms) where elapsed > threshold
  Assert: adjusted_score <= original_score

Property 7: Aging sweep preserves queue membership
  Tag: Feature: redis-priority-scheduler, Property 7: aging preserves queue membership
  Generate: N-entry ZSET state; run sweep with mocked Redis
  Assert: post-sweep member count == N

Property 8: Delayed jobs absent from ready queue at enqueue
  Tag: Feature: redis-priority-scheduler, Property 8: delayed jobs absent from ready queue
  Generate: jobs with arbitrary scheduled_for timestamps
  Assert: job_id not in qpu:queue:ready after enqueue_job

Property 9: Promoted delayed jobs use promotion timestamp
  Tag: Feature: redis-priority-scheduler, Property 9: promoted delayed jobs use promotion timestamp
  Generate: delayed jobs with arbitrary scheduled_for and promotion_time values
  Assert: score in qpu:queue:ready encodes promotion_time, not scheduled_for

Property 10: Concurrency cap keeps active count bounded
  Tag: Feature: redis-priority-scheduler, Property 10: concurrency cap keeps active count bounded
  Generate: sequences of dispatch and completion events for a user with max_concurrent_jobs=N
  Assert: active_count never exceeds N

Property 11: Retried jobs preserve original FIFO position
  Tag: Feature: redis-priority-scheduler, Property 11: retried jobs preserve original FIFO position
  Generate: jobs with retry_count > 0 and an original queued_at timestamp
  Assert: requeued score uses queued_at, not current time
```

### Integration Tests

Integration tests use a local Redis instance (via `testcontainers`) and a test PostgreSQL database:

- **Enqueue → ZPOPMIN ordering**: Submit three jobs with known priorities (ADMIN, RESEARCHER, STANDARD, same base priority). Assert `ZPOPMIN` returns them in tier order.
- **FIFO within tier**: Submit two STANDARD jobs 100 ms apart. Assert the earlier job dequeues first.
- **Delayed promotion end-to-end**: Submit a job with `scheduled_for = now + 200ms`. Assert it is absent from `qpu:queue:ready` immediately, then present after the ticker runs past the due time. Assert `jobs.status = 'QUEUED'` in PostgreSQL.
- **Aging sweeper integration**: Submit a STANDARD job, mock `now` to be 60 seconds later, run one sweep. Assert the job's score decreased.
- **Concurrency cap enforcement**: Set a user's `max_concurrent_jobs = 1`. Dispatch one job (holds the cap). Assert the second job from the same user is skipped and remains in `qpu:queue:ready`.
- **Lease expiry reclaim**: Submit a job, run Lua dequeue, do not complete the job. Advance time past `lease_expires_at`. Assert reclaim re-inserts the job into `qpu:queue:ready`.
- **Atomic dequeue+lease rollback**: Inject a Redis error on the `ZADD qpu:processing` step. Assert the job is still present in `qpu:queue:ready` and `inflight` and `active_count` are unchanged.
