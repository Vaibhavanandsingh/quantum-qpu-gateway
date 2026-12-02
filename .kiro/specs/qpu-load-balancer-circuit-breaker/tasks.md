# Implementation Plan: QPU Load Balancer and Circuit Breaker

## Overview

Implement the Execution Plane dispatch engine as a set of cooperative Python workers. The build
order follows strict dependency layering: configuration and value objects first, then pure routing
logic (filter, scorer, EWMA, circuit breaker), then the atomic Lua script, then retry/backoff
helpers, then the dispatcher loop and watchdog, and finally the mock QPU server and integration
test suite. Property-based tests are placed immediately after the component they verify so errors
surface before the next layer is built.

## Tasks

- [x] 1. Set up project structure, configuration dataclass, and core value objects
  - Create the top-level package layout: `src/dispatcher/`, `src/mock_qpu/`, `lua/`, `tests/unit/`, `tests/integration/`
  - Create `src/dispatcher/config.py` and define the `LoadBalancerConfig` dataclass with all eight constants; each field reads its value from an environment variable (via `os.getenv`) and falls back to the documented default:
    - `EWMA_ALPHA: float = 0.2`
    - `CB_FAILURE_THRESHOLD: int = 3`
    - `CB_OPEN_DURATION_MS: int = 15_000`
    - `LEASE_DURATION_MS: int = 30_000`
    - `MAX_RETRY_ATTEMPTS: int = 3`
    - `JITTER_MAX_MS: int = 1_000`
    - `DISPATCH_TIMEOUT_MS: int = 10_000`
    - `EWMA_BOOTSTRAP_MS: int = 500`
    - `SJF_SHOT_THRESHOLD: int = 500`
    - `SJF_BONUS: int = 5`
  - Create `src/dispatcher/models.py` and define the `NodeSnapshot` frozen dataclass:
    - Fields: `node_id: str`, `endpoint_url: str`, `max_qubits: int`, `max_concurrency: int`, `weight: int`, `status: str`, `cb_state: str`, `inflight: int`, `ewma_latency_ms: float`, `failure_count: int`, `reset_at: int`
  - Define `DispatchError` dataclass: `http_status: int | None`, `message: str`, `is_timeout: bool = False`
  - Define the `Job` dataclass (or Pydantic model) mirroring the `jobs` PostgreSQL row: `id`, `user_id`, `assigned_node_id`, `status`, `base_priority`, `required_qubits`, `shots`, `estimated_duration_ms`, `retry_count`, `queued_at`, `scheduled_for`, `payload`
  - Create `pyproject.toml` with dependencies: `fastapi`, `uvicorn`, `redis[hiredis]`, `asyncpg`, `httpx`, `hypothesis`, `pytest`, `pytest-asyncio`, `python-dotenv`
  - _Requirements: 1.1, 2.1, 3.1, 4.1, 5.1_

- [x] 2. Implement capability filter
  - [x] 2.1 Implement `filter_eligible_nodes` in `src/dispatcher/routing.py`
    - Signature: `def filter_eligible_nodes(job: Job, nodes: list[NodeSnapshot]) -> list[NodeSnapshot]`
    - Evaluate all four exclusion conditions independently (a single failing condition excludes the node):
      1. `node.max_qubits < job.required_qubits`
      2. `node.status != 'HEALTHY'`
      3. `node.cb_state == 'OPEN'`
      4. `node.inflight >= node.max_concurrency`
    - Return empty list when no node passes; never raise
    - Function is pure — takes no Redis or database parameters
    - _Requirements: 1.1, 1.2, 1.3, 1.5, 2.2_

  - [x]* 2.2 Write property test for filter soundness (Property 1)
    - File: `tests/unit/test_routing_properties.py`
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 1: Filter Soundness`
    - Use `hypothesis` with `@given(st.lists(node_snapshot_strategy()), job_strategy())`
    - Assert every returned node satisfies all four conditions; assert every node failing any condition is absent
    - Run at minimum 100 examples via `settings(max_examples=100)`
    - **Property 1: Filter Soundness**
    - **Validates: Requirements 1.1, 1.2, 1.3, 1.5, 2.2**

- [x] 3. Implement node cost scorer
  - [x] 3.1 Implement `compute_node_cost` and `select_best_node` in `src/dispatcher/routing.py`
    - `compute_node_cost(node: NodeSnapshot) -> float`: returns `((node.inflight + 1) / node.weight) * node.ewma_latency_ms`
    - `select_best_node(eligible_nodes: list[NodeSnapshot]) -> NodeSnapshot`: returns the node minimising `compute_node_cost`; raises `ValueError` if `eligible_nodes` is empty
    - Both functions are pure
    - _Requirements: 2.1, 2.3_

  - [x]* 3.2 Write property test for cost monotonicity (Property 2)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 2: Cost Monotonicity`
    - Use `@given(node_snapshot_strategy(), st.integers(min_value=0, max_value=10))`
    - Assert `compute_node_cost(node_with_inflight_n_plus_1) > compute_node_cost(node_with_inflight_n)` for all valid `inflight` values
    - **Property 2: Cost Monotonicity**
    - **Validates: Requirements 2.1**

  - [x]* 3.3 Write property test for minimum cost selection (Property 3)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 3: Minimum Cost Selection`
    - Use `@given(st.lists(node_snapshot_strategy(), min_size=1))`
    - Assert no node in the input list has a strictly lower cost than the node returned by `select_best_node`
    - **Property 3: Minimum Cost Selection**
    - **Validates: Requirements 2.3**

- [x] 4. Implement EWMA updater
  - [x] 4.1 Implement `update_ewma` in `src/dispatcher/ewma.py`
    - Signature: `async def update_ewma(node_id: str, sample_latency_ms: float, redis_client: Redis, config: LoadBalancerConfig) -> float`
    - Read current value via `HGET qpu:node:{node_id}:cb ewma_latency_ms`
    - If the field is absent (new node), seed with `config.EWMA_BOOTSTRAP_MS` as the prior, then compute: `new_ewma = config.EWMA_ALPHA * sample_latency_ms + (1 - config.EWMA_ALPHA) * prior`
    - Write back via `HSET qpu:node:{node_id}:cb ewma_latency_ms <new_ewma>`
    - Return `new_ewma`
    - _Requirements: 2.4, 2.6_

  - [x]* 4.2 Write property test for EWMA convergence (Property 4)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 4: EWMA Convergence`
    - Use `@given(st.floats(1.0, 10000.0), st.floats(1.0, 10000.0), st.integers(10, 200))`
    - Apply the EWMA formula `N` times with the same target sample `s`; assert `|ewma_N - s| < |ewma_0 - s|` for all `N > 0` using an in-memory mock (no Redis needed for the pure formula test)
    - **Property 4: EWMA Convergence**
    - **Validates: Requirements 2.4, 2.6**

- [x] 5. Implement CircuitBreakerManager
  - [x] 5.1 Implement `CircuitBreakerManager` class in `src/dispatcher/circuit_breaker.py`
    - `get_state(node_id: str, redis_client: Redis) -> str`:
      - `HGETALL qpu:node:{node_id}:cb`
      - If hash is absent or `state` field missing: initialise hash with `state=CLOSED`, `failure_count=0`, `reset_at=0`; return `'CLOSED'`
      - If `state == 'OPEN'` and `now_ms >= int(reset_at)`: use `WATCH qpu:node:{node_id}:cb` + `MULTI/EXEC` to atomically set `state=HALF_OPEN`; return `'HALF_OPEN'`
      - Otherwise return stored state
    - `record_failure(node_id: str, redis_client: Redis, config: LoadBalancerConfig) -> str`:
      - `HINCRBY qpu:node:{node_id}:cb failure_count 1` to get `new_count`
      - If `new_count >= config.CB_FAILURE_THRESHOLD` OR current `state == 'HALF_OPEN'`:
        - Pipeline: `HSET qpu:node:{node_id}:cb state OPEN reset_at <now_ms + CB_OPEN_DURATION_MS>`
        - Return `'OPEN'`
      - Return `'CLOSED'`
    - `record_success(node_id: str, redis_client: Redis) -> None`:
      - Read current state via `HGET qpu:node:{node_id}:cb state`
      - If `HALF_OPEN`: pipeline `HSET qpu:node:{node_id}:cb state CLOSED failure_count 0`
      - If `CLOSED`: pipeline `HSET qpu:node:{node_id}:cb failure_count 0`
      - If `OPEN`: no-op
    - Malformed field handling: log error and overwrite with clean initial state
    - _Requirements: 4.1, 4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8_

  - [x]* 5.2 Write property test for circuit breaker transition determinism (Property 5)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 5: CB Transition Determinism`
    - Use `@given(st.lists(st.sampled_from(['failure', 'success']), min_size=1, max_size=20))`
    - Simulate state machine in-memory (no Redis); drive it with the event sequence; assert:
      - Exactly `CB_FAILURE_THRESHOLD` consecutive failures transitions `CLOSED → OPEN`
      - Any `success` in `CLOSED` resets `failure_count` to 0 without changing state
      - `OPEN → HALF_OPEN` when `now_ms >= reset_at`
      - `HALF_OPEN + success → CLOSED` with `failure_count = 0`
      - `HALF_OPEN + failure → OPEN` with new `reset_at`
    - **Property 5: Circuit Breaker Transition Determinism**
    - **Validates: Requirements 4.2, 4.3, 4.4, 4.5, 4.8**

- [x] 6. Checkpoint — routing layer complete
  - Run `pytest tests/unit/ -x` and confirm all unit and property tests for tasks 2–5 pass before continuing.
  - Ensure all tests pass, ask the user if questions arise.

- [x] 7. Implement atomic Lua dequeue + lease script
  - [x] 7.1 Write `lua/dequeue_lease.lua`
    - Script parameters:
      - `KEYS[1]` = `qpu:queue:ready`
      - `KEYS[2]` = `qpu:processing`
      - `KEYS[3]` = `qpu:node:{node_id}:inflight`
      - `KEYS[4]` = `ratelimit:{user_id}`
      - `ARGV[1]` = `lease_expires_at_ms` (string)
    - Steps in order:
      1. `ZPOPMIN KEYS[1]` → if empty return `redis.error_reply('ERR_QUEUE_EMPTY')`
      2. `INCR KEYS[3]` → inflight counter
      3. `INCR KEYS[4]` → user active count
      4. `ZADD KEYS[2] ARGV[1] job_id` → processing lease
    - On error after step 1, the calling Python code issues compensating `DECR`/`ZREM` before propagating
    - Return `job_id` on success
    - _Requirements: 3.1, 3.2_

  - [x] 7.2 Write Python loader and rollback wrapper in `src/dispatcher/lua_scripts.py`
    - Load the script text from `lua/dequeue_lease.lua` at module import time using `redis_client.register_script()`
    - `async def run_dequeue_lease(redis_client, keys: list[str], args: list[str]) -> str`: calls the registered script; on `ResponseError`, executes compensating `DECR KEYS[3]`, `DECR KEYS[4]`, `ZREM KEYS[2]` as a pipeline before re-raising
    - _Requirements: 3.1, 3.2_

  - [x]* 7.3 Write integration test for Lua script atomicity
    - File: `tests/unit/test_lua_script.py` (uses `fakeredis` or a real local Redis)
    - `test_lua_script_atomicity`: verify that after a successful `run_dequeue_lease` call, `qpu:queue:ready` has one fewer entry, `qpu:processing` has the job, `inflight` and `ratelimit` counters are each incremented by 1
    - `test_lua_script_rollback_on_bad_key_type`: inject a non-ZSET at `KEYS[1]`, call `run_dequeue_lease`, assert `ResponseError` is raised and no partial state remains (inflight still 0)
    - _Requirements: 3.2_

- [x] 8. Implement backoff, error classification, and retry handler
  - [x] 8.1 Implement `compute_backoff_ms` and `is_retriable_error` in `src/dispatcher/retry.py`
    - `compute_backoff_ms(retry_count: int, config: LoadBalancerConfig) -> int`: returns `(2 ** retry_count) * 1000 + random.randint(0, config.JITTER_MAX_MS)`; `retry_count` is 0-indexed (value before this attempt)
    - `is_retriable_error(http_status: int | None) -> bool`: returns `True` for `http_status in range(500, 600)` or `http_status is None` (timeout); returns `False` for `http_status in range(400, 500)`
    - _Requirements: 5.1, 5.6_

  - [x]* 8.2 Write property test for backoff growth (Property 8)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 8: Backoff Growth`
    - Use `@given(st.integers(0, MAX_RETRY_ATTEMPTS - 2))`
    - Assert `(2 ** (n+1)) * 1000 > (2 ** n) * 1000` (base component only, jitter excluded)
    - **Property 8: Backoff Growth**
    - **Validates: Requirements 5.1**

  - [x]* 8.3 Write property test for error classification completeness (Property 9)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 9: Error Classification Completeness`
    - Use `@given(st.integers(400, 499))` and `@given(st.integers(500, 599))`
    - Assert all 4xx return `False`; all 5xx return `True`; `None` (timeout) returns `True`
    - **Property 9: Error Classification Completeness**
    - **Validates: Requirements 5.5, 5.6**

  - [x] 8.4 Implement `RetryHandler` class in `src/dispatcher/retry.py`
    - `handle_failure(self, job: Job, error: DispatchError, redis_client: Redis, pg_conn: Connection, config: LoadBalancerConfig) -> None`:
      - If `is_retriable_error(error.http_status)`:
        - `UPDATE jobs SET retry_count = retry_count + 1 WHERE id = $1` via `pg_conn`; retrieve new `retry_count`
        - If `new_retry_count >= config.MAX_RETRY_ATTEMPTS`: call `_send_to_dlq`
        - Else: compute `backoff_ms`, compute composite score using `job.queued_at` as FIFO anchor, `ZADD qpu:queue:ready <score> <job_id>`, `ZREM qpu:processing <job_id>`, `UPDATE jobs SET status='QUEUED'`
      - If not retriable (4xx): call `_send_to_dlq` without touching `retry_count`
      - `_send_to_dlq`: `ZREM qpu:processing <job_id>`, `UPDATE jobs SET status='FAILED', error_message=$1`
    - DECR of `inflight` and `ratelimit` counter is the caller's (Dispatcher's) responsibility; `RetryHandler` does not touch these counters
    - _Requirements: 5.1, 5.2, 5.3, 5.4, 5.5, 5.6_

  - [x]* 8.5 Write property test for retry cap (Property 7)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 7: Retry Cap`
    - Use `@given(st.integers(0, MAX_RETRY_ATTEMPTS))`
    - Drive `RetryHandler` with mock PostgreSQL and Redis; assert `retry_count` never exceeds `MAX_RETRY_ATTEMPTS` before `status = 'FAILED'`
    - **Property 7: Retry Cap**
    - **Validates: Requirements 5.4**

  - [x]* 8.6 Write property test for FIFO anchor preservation (Property 10)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 10: FIFO Anchor Preservation`
    - Use `@given(st.builds(Job, queued_at=st.datetimes()), st.integers(0, 2))`
    - After re-enqueue, extract the ZSET score and verify the timestamp component encodes `job.queued_at`, not the retry time
    - For two jobs with equal effective priority, the earlier `queued_at` must yield the lower (higher-priority) score
    - **Property 10: FIFO Anchor Preservation**
    - **Validates: Requirements 5.3**

- [x] 9. Implement the Dispatcher loop
  - [x] 9.1 Implement the main dispatch loop in `src/dispatcher/dispatcher.py`
    - Async function `dispatch_loop(redis_client: Redis, pg_pool: Pool, config: LoadBalancerConfig) -> None` runs continuously
    - Each iteration:
      1. `SELECT * FROM qpu_nodes WHERE status = 'HEALTHY'` via `pg_pool`
      2. For each node: `HGETALL qpu:node:{id}:cb` and `GET qpu:node:{id}:inflight`; construct `NodeSnapshot`; call `cb_manager.get_state()` to trigger OPEN→HALF_OPEN auto-transition
      3. `ZRANGE qpu:queue:ready 0 0 WITHSCORES` (peek without popping) to get candidate job ID
      4. If queue empty: `asyncio.sleep(0.05)` and continue
      5. `SELECT * FROM jobs WHERE id = $1` to load job metadata
      6. Check `HGET ratelimit:{user_id}` against `users.max_concurrent_jobs`; if at cap: skip to next queue entry
      7. Call `filter_eligible_nodes(job, snapshots)` and `select_best_node(eligible)`
      8. If no eligible node: `asyncio.sleep(0.1)` and continue
      9. Call `run_dequeue_lease(keys=[..., node_id, user_id], args=[lease_expires_at_ms])`
      10. `UPDATE jobs SET status='RUNNING', assigned_node_id=$1, started_at=NOW()`
      11. `async with httpx.AsyncClient(timeout=config.DISPATCH_TIMEOUT_MS/1000) as client: response = await client.post(node.endpoint_url + '/execute', json=job.payload)`
      12. On 200: `UPDATE jobs SET status='COMPLETED', result=$1, completed_at=NOW()`; `ZREM qpu:processing`; `DECR inflight`; `DECR ratelimit`; call `update_ewma`; call `cb_manager.record_success`
      13. On 5xx / timeout: call `cb_manager.record_failure`; call `retry_handler.handle_failure`; `DECR inflight`; `DECR ratelimit`
      14. On 4xx: call `retry_handler.handle_failure`; `DECR inflight`; `DECR ratelimit`
    - _Requirements: 1.1, 1.2, 1.3, 1.4, 2.1, 2.2, 2.3, 2.4, 3.1, 3.3, 3.4, 4.2, 4.3, 4.4, 4.5, 5.1, 5.5, 5.6_

  - [x]* 9.2 Write unit tests for dispatcher edge cases
    - `test_no_eligible_nodes_defers_dispatch`: all nodes ineligible → job remains in `qpu:queue:ready` after one loop tick
    - `test_user_at_concurrency_cap_skips_job`: user active count equals `max_concurrent_jobs` → job skipped, queue unchanged
    - `test_4xx_no_retry_count_increment`: mock QPU returns 400 → `retry_count` unchanged, `status = 'FAILED'`
    - `test_ewma_alpha_config_respected`: call `update_ewma` twice with different `EWMA_ALPHA` values → different results
    - `test_cb_hash_fields_present`: after any CB transition, hash contains `state`, `failure_count`, `reset_at`
    - _Requirements: 1.4, 2.5, 3.4, 4.6, 5.5_

  - [x]* 9.3 Write property test for inflight invariant (Property 6)
    - Tag: `# Feature: qpu-load-balancer-circuit-breaker, Property 6: Inflight Invariant`
    - Use simulated job lifecycle over in-memory mock Redis; generate job sequences with varying retry counts and 4xx/5xx/timeout outcomes
    - Assert `qpu:node:{id}:inflight` is decremented exactly once across the full job lifecycle regardless of retry path taken
    - **Property 6: Inflight Invariant**
    - **Validates: Requirements 3.3, 3.5**

- [x] 10. Implement the Lease Reclaim Watchdog
  - [x] 10.1 Implement `lease_reclaim_watchdog` in `src/dispatcher/watchdog.py`
    - Async function `lease_reclaim_watchdog(redis_client: Redis, pg_pool: Pool, config: LoadBalancerConfig) -> None` runs in a loop, sleeping 30 seconds between iterations
    - Each iteration:
      1. `ZRANGEBYSCORE qpu:processing -inf <now_ms>` to get expired job IDs
      2. For each `expired_job_id`:
         - `SELECT id, assigned_node_id, user_id, user.tier_weight, base_priority, shots, queued_at FROM jobs WHERE id = $1`
         - `DECR qpu:node:{assigned_node_id}:inflight`
         - `DECR ratelimit:{user_id}`
         - `ZREM qpu:processing <expired_job_id>`
         - Compute composite score using `job.queued_at` as FIFO anchor
         - `ZADD qpu:queue:ready <score> <expired_job_id>`
         - `UPDATE jobs SET status='QUEUED', assigned_node_id=NULL`
    - _Requirements: 3.5_

  - [x]* 10.2 Write unit test for lease reclaim
    - `test_watchdog_reclaims_expired_lease`: populate `qpu:processing` with a job scored in the past; run one watchdog iteration; assert job appears in `qpu:queue:ready`, `inflight` and `ratelimit` counters are decremented, `jobs.status = 'QUEUED'`, `assigned_node_id = NULL`
    - _Requirements: 3.5_

- [x] 11. Checkpoint — dispatcher and watchdog complete
  - Run `pytest tests/unit/ -x` and confirm all unit and property tests for tasks 7–10 pass before continuing.
  - Ensure all tests pass, ask the user if questions arise.

- [x] 12. Build the Mock QPU node server
  - [x] 12.1 Implement `src/mock_qpu/server.py`
    - `MockQPUConfig` dataclass reads from environment: `NODE_ID`, `QUBIT_CAPACITY` (int), `MAX_CONCURRENCY` (int), `LATENCY_MS` (int), `ERROR_RATE` (float)
    - `POST /execute`:
      - If `random.random() < ERROR_RATE`: return HTTP 503 `{"detail": "QPU unavailable"}`
      - Else: `await asyncio.sleep(LATENCY_MS / 1000)`, return HTTP 200 `{"node_id": NODE_ID, "result": {"counts": {"0": 500, "1": 500}}}`
    - `GET /health`: always return HTTP 200 `{"status": "ok", "node_id": NODE_ID}`
    - _Requirements: 6.1, 6.2, 6.3_

  - [x] 12.2 Write `docker-compose.yml` with three mock QPU service profiles
    - `qpu-fast`: env `QUBIT_CAPACITY=8 MAX_CONCURRENCY=2 LATENCY_MS=150 ERROR_RATE=0.01 NODE_ID=qpu-fast`; port 8001
    - `qpu-large`: env `QUBIT_CAPACITY=32 MAX_CONCURRENCY=1 LATENCY_MS=800 ERROR_RATE=0.02 NODE_ID=qpu-large`; port 8002
    - `qpu-flaky`: env `QUBIT_CAPACITY=16 MAX_CONCURRENCY=2 LATENCY_MS=300 ERROR_RATE=0.30 NODE_ID=qpu-flaky`; port 8003
    - Also include `redis` (port 6379) and `postgres` (port 5432) services
    - SQL seed script in `scripts/seed_nodes.sql`: `INSERT INTO qpu_nodes` for all three profiles with the exact `id` values `'qpu-fast'`, `'qpu-large'`, `'qpu-flaky'`
    - _Requirements: 6.1, 6.2, 6.3, 6.6_

- [x] 13. Write integration tests
  - [x]* 13.1 Write routing correctness integration test
    - Submit 20 jobs requiring 10 qubits each; assert `assigned_node_id` is never `'qpu-fast'` (max 8 qubits); results split between `qpu-large` and `qpu-flaky` only
    - _Requirements: 1.1, 6.4_

  - [x]* 13.2 Write circuit breaker trip and recovery integration test
    - Temporarily override `qpu-flaky` `ERROR_RATE=1.0` via test fixture; submit 3 jobs routed to `qpu-flaky`; assert `qpu:node:qpu-flaky:cb state = 'OPEN'`; submit further jobs and assert none route to `qpu-flaky`; advance mock clock past `CB_OPEN_DURATION_MS`; assert next probe transitions to `HALF_OPEN → CLOSED` on success
    - _Requirements: 4.2, 4.3, 4.4, 6.5_

  - [x]* 13.3 Write lease reclaim integration test
    - Inject a job into `qpu:processing` with an already-expired lease score; run watchdog; assert job reappears in `qpu:queue:ready` with correct composite score and `jobs.status = 'QUEUED'`
    - _Requirements: 3.5_

  - [x]* 13.4 Write retry and DLQ integration test
    - Configure `qpu-flaky` with `ERROR_RATE=1.0` for the first two calls then `ERROR_RATE=0.0`; submit one job; assert `retry_count = 2` and `status = 'COMPLETED'`; configure 100% error rate for all calls; submit one job; assert `retry_count = 3` and `status = 'FAILED'`
    - _Requirements: 5.1, 5.2, 5.4_

  - [x]* 13.5 Write load and inflight correctness integration test
    - Submit 200 concurrent mixed-priority jobs (mix of ADMIN, RESEARCHER, STANDARD users; mix of qubit sizes) across all three nodes; after all jobs complete: assert zero jobs remain in `qpu:queue:ready` or `qpu:processing`; assert `qpu:node:qpu-fast:inflight = 0`, `qpu:node:qpu-large:inflight = 0`, `qpu:node:qpu-flaky:inflight = 0`; assert all 200 jobs have `status IN ('COMPLETED', 'FAILED')`
    - _Requirements: 3.3, 3.5_

- [ ] 14. Add optional observability, health endpoint, and graceful shutdown
  - [ ]* 14.1 Add Prometheus metrics in `src/dispatcher/metrics.py`
    - `dispatch_latency_histogram`: labels `node_id`, `status`; observe round-trip ms after each QPU response
    - `circuit_breaker_state_gauge`: labels `node_id`; set 0=CLOSED, 1=HALF_OPEN, 2=OPEN after each CB state change
    - `retry_count_histogram`: observe `job.retry_count` on job completion or failure
    - `inflight_gauge`: labels `node_id`; mirror `qpu:node:{id}:inflight` counter after each INCR/DECR
    - Expose metrics via `prometheus_client.start_http_server(port=9090)` in dispatcher entrypoint
    - _Requirements: (optional)_

  - [ ]* 14.2 Add `GET /v1/nodes` health endpoint in `src/api/nodes.py`
    - For each node in `qpu_nodes`: read `NodeSnapshot` from Redis + PostgreSQL; return JSON array
    - Mount on the FastAPI control-plane app
    - _Requirements: (optional)_

  - [ ]* 14.3 Implement graceful shutdown for the dispatcher
    - On `SIGTERM`: set a stop flag; wait for all currently in-flight jobs (those in `qpu:processing` for this worker) to receive a final response before exiting; maximum drain timeout of `2 × LEASE_DURATION_MS` ms
    - _Requirements: (optional)_

- [ ] 15. Final checkpoint — full suite green
  - Run `pytest tests/ -x` (unit + integration) and confirm all mandatory tests pass.
  - Verify `docker-compose up` starts Redis, PostgreSQL, and all three mock QPU nodes cleanly.
  - Write `README.md` with: architecture overview, `docker-compose up` quickstart, example `curl` to submit a job and poll its status, environment variable reference for `LoadBalancerConfig`.
  - Ensure all tests pass, ask the user if questions arise.

## Notes

- Tasks marked with `*` are optional and can be skipped for a faster MVP.
- Each task references specific requirements for traceability.
- Property tests use Hypothesis; run with `pytest --hypothesis-seed=0` for reproducible CI runs.
- The dispatcher loop (task 9) depends on all routing primitives (tasks 2–5), the Lua script (task 7), and the retry handler (task 8) being complete — the dependency graph enforces this.
- `DECR` of `inflight` and `ratelimit` counters must always happen exactly once per job, regardless of success, failure, or retry path; `RetryHandler` does not touch these counters.
- Integration tests in task 13 require a running docker-compose stack; run them with `pytest tests/integration/ --docker`.

## Task Dependency Graph

```json
{
  "waves": [
    { "id": 0, "tasks": ["1"] },
    { "id": 1, "tasks": ["2.1"] },
    { "id": 2, "tasks": ["2.2", "3.1"] },
    { "id": 3, "tasks": ["3.2", "3.3", "4.1"] },
    { "id": 4, "tasks": ["4.2", "5.1"] },
    { "id": 5, "tasks": ["5.2"] },
    { "id": 6, "tasks": ["6"] },
    { "id": 7, "tasks": ["7.1"] },
    { "id": 8, "tasks": ["7.2"] },
    { "id": 9, "tasks": ["7.3", "8.1"] },
    { "id": 10, "tasks": ["8.2", "8.3", "8.4"] },
    { "id": 11, "tasks": ["8.5", "8.6", "9.1"] },
    { "id": 12, "tasks": ["9.2", "9.3", "10.1"] },
    { "id": 13, "tasks": ["10.2"] },
    { "id": 14, "tasks": ["11"] },
    { "id": 15, "tasks": ["12.1"] },
    { "id": 16, "tasks": ["12.2"] },
    { "id": 17, "tasks": ["13.1", "13.2", "13.3", "13.4", "13.5", "14.1", "14.2", "14.3"] },
    { "id": 18, "tasks": ["15"] }
  ]
}
```
