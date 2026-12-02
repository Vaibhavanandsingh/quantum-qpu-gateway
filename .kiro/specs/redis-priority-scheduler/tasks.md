# Implementation Plan: Redis Priority Scheduler

## Overview

Implement the Redis Priority Scheduler subsystem for the Quantum Hardware Access Gateway (QHAG). The implementation is decomposed into ten incremental steps that build from configuration loading through score computation, queue management, background workers, the atomic Lua dispatch script, the dispatcher loop, and the lease reclaim watchdog. Each step is independently testable and wires into the next.

All code is Python 3.11+. Background processes use `asyncio`. Redis interaction uses `redis.asyncio`. PostgreSQL interaction uses `asyncpg`. Property-based tests use `Hypothesis`.

## Tasks

- [x] 1. SchedulerConfig dataclass and environment loading
  - Create `scheduler/config.py` defining a `SchedulerConfig` dataclass with all seven constants.
  - Fields and defaults:
    - `sjf_shot_threshold: int = 100`
    - `sjf_bonus_value: int = 5`
    - `aging_interval_seconds: float = 5.0`
    - `aging_threshold_seconds: float = 30.0`
    - `aging_factor: float = 1.0`
    - `dispatch_lease_ms: int = 30000`
    - `delayed_tick_interval_seconds: float = 1.0`
  - Implement `SchedulerConfig.from_env() -> SchedulerConfig` that reads each field from an identically named environment variable (uppercased), casting to the declared type, and falls back to the default when the variable is absent.
  - Raise `ValueError` with a descriptive message if an env var is present but cannot be cast.
  - _Requirements: 3.3, 4.5, 5.3 (implicit — all config constants are configurable)_

- [x] 2. Scorer module — score computation functions
  - [x] 2.1 Implement `compute_sjf_bonus`, `compute_effective_priority`, and `compute_composite_score`
    - Create `scheduler/scorer.py`.
    - `compute_sjf_bonus(job: Job, config: SchedulerConfig) -> int`: returns `config.sjf_bonus_value` if `job.shots <= config.sjf_shot_threshold` **or** `job.payload` contains `{"type": "calibration"}` (or a `calibration` key set to `True`); returns `0` otherwise. The bonus is applied at most once regardless of how many criteria match (a single `bool` OR, not summation).
    - `compute_effective_priority(user: User, job: Job, config: SchedulerConfig) -> int`: returns `user.tier_weight + job.base_priority + compute_sjf_bonus(job, config)`.
    - `compute_composite_score(user: User, job: Job, enqueue_ts_ms: int, config: SchedulerConfig) -> float`: returns `(1000 - compute_effective_priority(user, job, config)) * 10**13 + enqueue_ts_ms`.
    - Raise `ValueError` if `job.base_priority` is outside `[1, 100]`.
    - _Requirements: 1.1, 1.2, 1.4, 2.4, 3.1, 3.2, 3.4, 3.5_

  - [x]* 2.2 Write property test: score strictly encodes priority order (Property 1)
    - **Property 1: Score strictly encodes priority order**
    - **Validates: Requirements 1.1, 1.2, 2.4**
    - Using `@given`, generate two `(User, Job)` pairs with distinct `effective_priority` values (vary `tier_weight` and `base_priority` within valid ranges, hold `sjf_bonus` constant).
    - Assert `compute_composite_score(A) < compute_composite_score(B)` whenever `effective_priority(A) > effective_priority(B)`.

  - [x]* 2.3 Write property test: FIFO ordering within equal priority (Property 2)
    - **Property 2: FIFO ordering within equal priority tier**
    - **Validates: Requirements 1.5**
    - Generate two `(User, Job)` pairs with identical `effective_priority` and distinct `enqueue_ts_ms` values.
    - Assert earlier `enqueue_ts_ms` produces a strictly lower `composite_score`.

  - [x]* 2.4 Write property test: ADMIN always scores lower than STANDARD (Property 3)
    - **Property 3: ADMIN always scores lower than STANDARD at equal base priority**
    - **Validates: Requirements 2.1, 2.4**
    - Generate `base_priority` in `[1, 100]` and `sjf_bonus` in `{0, SJF_BONUS_VALUE}`.
    - Assert `compute_composite_score(admin_user, job, ts) < compute_composite_score(standard_user, job, ts)`.

  - [x]* 2.5 Write property test: SJF bonus applied at most once (Property 4)
    - **Property 4: SJF bonus is applied at most once**
    - **Validates: Requirements 3.1, 3.2, 3.5**
    - Generate jobs qualifying on both shot-count and calibration criteria simultaneously.
    - Assert `compute_sjf_bonus(job, config) == config.sjf_bonus_value` (not `2 × sjf_bonus_value`).

  - [x]* 2.6 Write property test: ineligible jobs receive zero SJF bonus (Property 5)
    - **Property 5: Ineligible jobs receive zero SJF bonus**
    - **Validates: Requirements 3.4**
    - Generate jobs with `shots > config.sjf_shot_threshold` and a non-calibration payload.
    - Assert `compute_sjf_bonus(job, config) == 0`.

- [x] 3. Enqueue function — route job into correct Redis queue
  - [x] 3.1 Implement `enqueue_job`
    - Add `async def enqueue_job(job: Job, user: User, redis: Redis, config: SchedulerConfig) -> None` to `scheduler/scorer.py`.
    - If `job.scheduled_for is None`: compute `enqueue_ts_ms = int(time.time() * 1000)`, then `ZADD qpu:queue:ready composite_score job_id`.
    - If `job.scheduled_for is not None`: `ZADD qpu:queue:delayed scheduled_for_ms job_id` where `scheduled_for_ms = int(job.scheduled_for.timestamp() * 1000)`. Do **not** touch `qpu:queue:ready`.
    - Store only the UUID string as the ZSET member; never the payload.
    - Propagate any `redis.ResponseError` to the caller; PostgreSQL row was already written before this call.
    - _Requirements: 1.1, 1.7, 5.1, 5.2_

  - [x]* 3.2 Write property test: delayed jobs absent from ready queue (Property 8)
    - **Property 8: Delayed jobs absent from ready queue at enqueue time**
    - **Validates: Requirements 5.1, 5.2**
    - Generate jobs with arbitrary `scheduled_for` timestamps.
    - Using a `fakeredis.aioredis` instance, call `enqueue_job` and assert the job ID is not a member of `qpu:queue:ready`.

- [x] 4. Aging sweeper background worker
  - [x] 4.1 Implement `aging_sweep` and the `run_aging_sweeper` loop
    - Create `scheduler/aging_sweeper.py`.
    - `async def aging_sweep(redis: Redis, config: SchedulerConfig, now_ms: int | None = None) -> int`: reads `qpu:queue:ready` with `ZRANGE 0 -1 WITHSCORES`; for each `(job_id, score)` extracts `enqueue_ts_ms = int(score) % 10**13`; computes `elapsed_s = (now_ms - enqueue_ts_ms) / 1000`; if `elapsed_s > config.aging_threshold_seconds`, computes `new_score = score - config.aging_factor * (elapsed_s - config.aging_threshold_seconds)` and adds the update to a pipeline batch; flushes the pipeline with `ZADD qpu:queue:ready XX new_score job_id` per entry; returns the count of updated entries. Never call `ZADD` without the `XX` flag. Never use a Lua script.
    - `async def run_aging_sweeper(redis: Redis, config: SchedulerConfig) -> None`: infinite loop — `await aging_sweep(...)`, then `await asyncio.sleep(config.aging_interval_seconds)`.
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6_

  - [x]* 4.2 Write property test: aging strictly decrements scores (Property 6)
    - **Property 6: Aging strictly decrements scores, never increments**
    - **Validates: Requirements 4.2**
    - Generate `(score, enqueue_ts_ms, now_ms)` triples where `elapsed_s > config.aging_threshold_seconds`.
    - Assert `new_score <= score`.

  - [x]* 4.3 Write property test: aging sweep preserves queue membership (Property 7)
    - **Property 7: Aging sweep preserves queue membership**
    - **Validates: Requirements 4.6**
    - Generate an N-entry ZSET state; run `aging_sweep` with a `fakeredis` instance; assert post-sweep member count equals N.

- [x] 5. Delayed-job ticker background worker
  - [x] 5.1 Implement `delayed_tick` and the `run_delayed_ticker` loop
    - Create `scheduler/delayed_ticker.py`.
    - `async def delayed_tick(redis: Redis, pg: asyncpg.Connection, config: SchedulerConfig, clock: Callable[[], int] | None = None) -> int`: computes `now_ms = clock() if clock else int(time.time() * 1000)`; executes `ZRANGEBYSCORE qpu:queue:delayed -inf now_ms`; for each returned `job_id`, fetches `(user_id, base_priority, shots, payload, tier_weight)` from PostgreSQL; computes `promotion_ts_ms = now_ms` and `fresh_score = compute_composite_score(user, job, promotion_ts_ms, config)`; runs an atomic `MULTI/EXEC` block: `ZREM qpu:queue:delayed job_id` then `ZADD qpu:queue:ready fresh_score job_id`; then executes `UPDATE jobs SET status='QUEUED' WHERE id=$1 AND status='DELAYED'` in PostgreSQL. If the Redis transaction succeeds but the PostgreSQL update fails, logs the error and continues — the job is already runnable and the status will converge on the next tick. Returns count of promoted jobs.
    - `async def run_delayed_ticker(redis: Redis, pg: asyncpg.Connection, config: SchedulerConfig) -> None`: infinite loop — `await delayed_tick(...)`, then `await asyncio.sleep(config.delayed_tick_interval_seconds)`.
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 7.3_

  - [x]* 5.2 Write property test: promoted delayed jobs use promotion timestamp (Property 9)
    - **Property 9: Promoted delayed jobs carry a score anchored to promotion time**
    - **Validates: Requirements 5.4, 7.3**
    - Generate delayed jobs with arbitrary `scheduled_for` and distinct `promotion_time` values.
    - Assert the `composite_score` written to `qpu:queue:ready` encodes `promotion_time`, not `scheduled_for`: verify `int(score) % 10**13 == promotion_ts_ms`.

- [x] 6. Concurrency guard
  - [x] 6.1 Implement `check_concurrency_cap`
    - Create `scheduler/concurrency_guard.py`.
    - `async def check_concurrency_cap(user_id: str, redis: Redis, pg: asyncpg.Connection) -> bool`: fetches `max_concurrent_jobs` from `SELECT max_concurrent_jobs FROM users WHERE id=$1`; fetches `active_count` from `HGET ratelimit:{user_id} active_count` (treat missing key as 0); returns `True` (skip = at cap) if `active_count >= max_concurrent_jobs`, `False` otherwise.
    - The function must not block, not requeue, and not modify the job or any Redis key. It is read-only.
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5_

  - [x]* 6.2 Write property test: concurrency cap keeps active count bounded (Property 10)
    - **Property 10: Concurrency cap keeps active count bounded**
    - **Validates: Requirements 6.2, 6.3, 6.6**
    - Generate sequences of dispatch and completion events for a user with `max_concurrent_jobs = N` (N drawn from 1–5).
    - Simulate: each dispatch increments a counter if `check_concurrency_cap` returns `False`; each completion decrements it.
    - Assert the simulated `active_count` never exceeds N.

- [x] 7. Checkpoint — unit tests and scorer wiring
  - Ensure all scorer unit tests pass: `compute_sjf_bonus` returns 0 for ineligible jobs and `SJF_BONUS_VALUE` for eligible ones (including both-criteria case); `compute_composite_score` raises `ValueError` for `base_priority` outside `[1, 100]`; `enqueue_job` calls `ZADD` with job ID only (not the payload).
  - Ensure all property tests in tasks 2.2–2.6 and 3.2 pass.
  - Ask the user if any questions arise before proceeding.

- [x] 8. Atomic Lua dequeue+lease script
  - [x] 8.1 Write the Lua script `scheduler/lua/dequeue_lease.lua`
    - Script signature: `KEYS[1]=qpu:queue:ready`, `KEYS[2]=qpu:node:{id}:inflight`, `KEYS[3]=ratelimit:{user_id}`, `KEYS[4]=qpu:processing`; `ARGV[1]=lease_expires_at_ms`.
    - Step 1: `local result = redis.call('ZPOPMIN', KEYS[1])`. If empty, `return {err='EMPTY_QUEUE'}`.
    - Step 2: `local job_id = result[1]`, `local original_score = result[2]`.
    - Step 3: `local ok1 = redis.call('INCR', KEYS[2])`.
    - Step 4: `local ok2 = redis.call('HINCRBY', KEYS[3], 'active_count', 1)`.
    - Step 5: `local ok3 = redis.call('ZADD', KEYS[4], ARGV[1], job_id)`.
    - If any step returns a Redis error (guard with `pcall` wrappers or error-type checks): roll back — `ZADD KEYS[1] original_score job_id`, `DECR KEYS[2]`, `HINCRBY KEYS[3] active_count -1`, `ZREM KEYS[4] job_id`; then `return {err='DEQUEUE_FAILED'}`.
    - On success: `return job_id`.
    - _Requirements: 1.6, 6.1, 6.3_

  - [x] 8.2 Implement `load_dequeue_lease_script` and `run_dequeue_lease`
    - Add `scheduler/lua_scripts.py`.
    - `def load_dequeue_lease_script() -> str`: reads `scheduler/lua/dequeue_lease.lua` from disk.
    - `async def run_dequeue_lease(redis: Redis, node_id: str, user_id: str, lease_expires_at_ms: int) -> str`: calls `redis.eval(script, 4, "qpu:queue:ready", f"qpu:node:{node_id}:inflight", f"ratelimit:{user_id}", "qpu:processing", str(lease_expires_at_ms))`; returns the job ID string on success; raises `EmptyQueueError` on `EMPTY_QUEUE`; raises `DequeueFailedError` on `DEQUEUE_FAILED`.
    - _Requirements: 1.6_

- [x] 9. Dispatcher loop
  - [x] 9.1 Implement the main `dispatch_loop`
    - Create `scheduler/dispatcher.py`.
    - `async def dispatch_loop(redis: Redis, pg: asyncpg.Connection, node_selector: NodeSelector, config: SchedulerConfig) -> None`: infinite loop executing the following steps each iteration:
      1. `ZRANGE qpu:queue:ready 0 9 WITHSCORES` — peek top 10 candidates non-destructively.
      2. For each `(job_id, score)`: fetch `user_id` from `SELECT user_id FROM jobs WHERE id=$1`; call `check_concurrency_cap(user_id, redis, pg)`; if `True`, continue to next candidate.
      3. For the first non-capped candidate: select an eligible QPU node via `node_selector.select(job)`; compute `lease_expires_at_ms = int(time.time() * 1000) + config.dispatch_lease_ms`; call `run_dequeue_lease(redis, node_id, user_id, lease_expires_at_ms)`.
      4. On success: `UPDATE jobs SET status='RUNNING', assigned_node_id=$2, started_at=NOW() WHERE id=$1`; POST the circuit payload to the QPU node's `endpoint_url`.
      5. On QPU success: `UPDATE jobs SET status='COMPLETED', completed_at=NOW(), result=$2 WHERE id=$1`; `DECR qpu:node:{node_id}:inflight`; `HINCRBY ratelimit:{user_id} active_count -1`; `ZREM qpu:processing job_id`.
      6. On transient QPU failure (503 / timeout): if `jobs.retry_count < 3`, requeue via `enqueue_job` using `jobs.queued_at` as `enqueue_ts_ms` (read from PostgreSQL); `UPDATE jobs SET retry_count=retry_count+1`; `DECR inflight`; `HINCRBY active_count -1`. If `retry_count >= 3`, set `jobs.status='FAILED'` and move to DLQ (insert into a `dlq_jobs` table or publish to a dead-letter channel).
      7. On non-retriable QPU failure (4xx): `UPDATE jobs SET status='FAILED', error_message=$2`; `DECR inflight`; `HINCRBY active_count -1`.
      8. If `EmptyQueueError`: `await asyncio.sleep(0.1)` before next iteration.
    - _Requirements: 1.6, 6.1, 6.2, 6.3, 6.4, 6.5, 6.6, 7.1, 7.2_

  - [x]* 9.2 Write property test: retried jobs preserve original FIFO position (Property 11)
    - **Property 11: Retried jobs preserve original FIFO position**
    - **Validates: Requirements 7.1, 7.2**
    - Generate jobs with `retry_count > 0` and an original `queued_at` timestamp older than the current time.
    - Assert the requeued `composite_score`'s timestamp component (`int(score) % 10**13`) equals `int(queued_at.timestamp() * 1000)`, not `int(time.time() * 1000)`.

- [x] 10. Lease reclaim watchdog
  - [x] 10.1 Implement `reclaim_expired_leases` and the `run_lease_reclaim_watchdog` loop
    - Create `scheduler/lease_watchdog.py`.
    - `async def reclaim_expired_leases(redis: Redis, pg: asyncpg.Connection, config: SchedulerConfig, now_ms: int | None = None) -> int`: computes `now_ms`; executes `ZRANGEBYSCORE qpu:processing -inf (now_ms - 1)` to find expired leases; for each `job_id`: fetches `(user_id, assigned_node_id, queued_at, status)` from PostgreSQL; if `status != 'RUNNING'`, removes from `qpu:processing` with `ZREM` and skips; otherwise, re-enqueues with `enqueue_job` using `int(queued_at.timestamp() * 1000)` as `enqueue_ts_ms`; executes `DECR qpu:node:{assigned_node_id}:inflight`; executes `HINCRBY ratelimit:{user_id} active_count -1`; executes `ZREM qpu:processing job_id`; updates `UPDATE jobs SET status='QUEUED', assigned_node_id=NULL WHERE id=$1 AND status='RUNNING'`; returns count of reclaimed jobs.
    - `async def run_lease_reclaim_watchdog(redis: Redis, pg: asyncpg.Connection, config: SchedulerConfig) -> None`: infinite loop — `await reclaim_expired_leases(...)`, then `await asyncio.sleep(config.dispatch_lease_ms / 1000 / 2)`.
    - _Requirements: 1.6, 6.6, 7.1_

- [x] 11. Integration tests
  - [x] 11.1 Set up test infrastructure
    - Create `tests/integration/conftest.py` with `pytest-asyncio` fixtures: `redis_client` using `fakeredis.aioredis.FakeRedis()` and `pg_conn` using `testcontainers`' PostgreSQL container with the schema from `data-schema.md`.
    - Provide helpers `seed_user(role, max_concurrent_jobs)` and `seed_job(user_id, base_priority, shots, scheduled_for, status)`.
    - _Requirements: all_

  - [x] 11.2 Write integration test: priority ordering (ADMIN beats STANDARD, SJF bonus, FIFO within tier)
    - Submit three jobs: ADMIN user `base_priority=10`, STANDARD user `base_priority=10`, STANDARD user `base_priority=10` with `shots <= SJF_SHOT_THRESHOLD`.
    - Assert `ZPOPMIN qpu:queue:ready` returns ADMIN job first; then the STANDARD+SJF job; then the plain STANDARD job.
    - Submit two STANDARD jobs 100 ms apart (same `base_priority`, no SJF). Assert the earlier-enqueued job dequeues first.
    - _Requirements: 1.1, 1.5, 2.4, 3.1_

  - [x] 11.3 Write integration test: aging sweeper reduces scores for stale jobs
    - Seed a STANDARD job. Mock `now_ms` to `enqueue_ts_ms + (AGING_THRESHOLD_SECONDS + 10) * 1000`. Run one `aging_sweep`. Assert the job's score in `qpu:queue:ready` is strictly less than its original score.
    - Seed a fresh job (elapsed = 0). Assert its score is unchanged.
    - _Requirements: 4.2, 4.6_

  - [x] 11.4 Write integration test: delayed promotion end-to-end
    - Seed a job with `scheduled_for = now + 200ms`. Assert it is absent from `qpu:queue:ready` immediately. Advance mock clock past due time; run `delayed_tick`. Assert job ID is in `qpu:queue:ready` and `jobs.status = 'QUEUED'` in PostgreSQL. Assert the ZSET score encodes `promotion_ts_ms`, not `scheduled_for_ms`.
    - _Requirements: 5.1, 5.2, 5.4, 5.5, 7.3_

  - [x] 11.5 Write integration test: concurrency cap enforcement
    - Set a user's `max_concurrent_jobs = 1`. Dispatch one job; `active_count` becomes 1. Assert the second job from the same user is skipped by the dispatcher and remains in `qpu:queue:ready`. Complete the first job; assert `active_count` decrements to 0; assert the second job is now dispatchable.
    - _Requirements: 6.1, 6.2, 6.3, 6.4, 6.5, 6.6_

  - [x] 11.6 Write integration test: atomic Lua rollback on failure
    - Use `fakeredis` to simulate a failure on the `ZADD qpu:processing` step (patch the Lua call to inject an error after `INCR inflight` and `HINCRBY active_count`). Assert the job is still present in `qpu:queue:ready`, `qpu:node:{id}:inflight` is unchanged, and `ratelimit:{user_id}.active_count` is unchanged.
    - _Requirements: 1.6_

  - [x] 11.7 Write integration test: lease expiry reclaim
    - Seed a job, run the Lua dequeue script (job moves to `qpu:processing`). Do not complete the job. Advance `now_ms` past `lease_expires_at_ms`. Run `reclaim_expired_leases`. Assert job is back in `qpu:queue:ready`, `inflight` decremented, `active_count` decremented, and `jobs.status = 'QUEUED'`.
    - _Requirements: 7.1_

- [x] 12. Final checkpoint — all tests pass
  - Run `pytest tests/ --run` and ensure all unit tests, property tests, and integration tests pass.
  - Verify no hardcoded magic numbers remain — all thresholds and bonuses reference `SchedulerConfig` attributes.
  - Ask the user if questions arise.

- [ ] 13. Optional — Prometheus metrics instrumentation
  - [ ]* 13.1 Add Prometheus metrics to scheduler components
    - Add `scheduler/metrics.py` using `prometheus_client`.
    - Expose:
      - `qpu_queue_ready_depth` (Gauge): updated after each `enqueue_job` and each Lua dequeue via `ZCARD qpu:queue:ready`.
      - `aging_adjustments_total` (Counter): incremented by the return value of `aging_sweep` each cycle.
      - `delayed_promotions_total` (Counter): incremented by the return value of `delayed_tick` each cycle.
      - `dispatch_latency_seconds` (Histogram): records the wall-clock time from `ZPOPMIN` to QPU HTTP response.
    - Instrument `aging_sweeper.py`, `delayed_ticker.py`, and `dispatcher.py` with the relevant metric updates.
    - _Requirements: operational observability (non-functional)_

- [ ] 14. Optional — Admin queue inspection endpoint
  - [ ]* 14.1 Add `GET /v1/admin/queue` endpoint
    - Add a FastAPI route in `api/admin_queue.py` gated by ADMIN RBAC.
    - Query `ZRANGE qpu:queue:ready 0 -1 WITHSCORES` and `ZRANGE qpu:queue:delayed 0 -1 WITHSCORES`.
    - Return a JSON response `{ "ready": [{"job_id": "...", "score": 1.23e17}], "delayed": [...] }`.
    - Paginate with `offset` and `limit` query params.
    - _Requirements: operational visibility (non-functional)_

## Notes

- Tasks marked with `*` are optional and can be skipped for a faster MVP.
- Each task references the specific requirements it satisfies.
- Property tests use `Hypothesis`; each property maps one-to-one to a design document property (Properties 1–11).
- The Lua script in task 8.1 must be loaded from disk at process startup, not inlined as a Python string, to keep it independently testable.
- Checkpoints (tasks 7 and 12) must pass before proceeding — they gate the two halves of the implementation.
- `fakeredis.aioredis` is used for unit and property tests; `testcontainers` with real Redis and PostgreSQL is used for integration tests.
- Inflight counter (`qpu:node:{id}:inflight`) must only be decremented after a final outcome (success, permanent failure, or lease reclaim) — never on retry.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1"] },
    { "id": 1, "tasks": ["2.1"] },
    { "id": 2, "tasks": ["2.2", "2.3", "2.4", "2.5", "2.6"] },
    { "id": 3, "tasks": ["3.1"] },
    { "id": 4, "tasks": ["3.2"] },
    { "id": 5, "tasks": ["4.1", "5.1", "6.1"] },
    { "id": 6, "tasks": ["4.2", "4.3", "5.2", "6.2"] },
    { "id": 7, "tasks": ["7"] },
    { "id": 8, "tasks": ["8.1"] },
    { "id": 9, "tasks": ["8.2"] },
    { "id": 10, "tasks": ["9.1"] },
    { "id": 11, "tasks": ["9.2"] },
    { "id": 12, "tasks": ["10.1"] },
    { "id": 13, "tasks": ["11.1"] },
    { "id": 14, "tasks": ["11.2", "11.3", "11.4", "11.5", "11.6", "11.7"] },
    { "id": 15, "tasks": ["12"] },
    { "id": 16, "tasks": ["13.1", "14.1"] }
  ]
}
```
