# Requirements Document

## Introduction

This feature implements the QPU Load Balancer and Circuit Breaker subsystem for the Quantum Hardware Access Gateway. The subsystem sits in the Execution Plane and is responsible for selecting the optimal QPU node for each dispatched job, protecting nodes from cascading failures, enforcing fair per-user concurrency, and recovering failed jobs via bounded retries. It operates entirely on Redis-resident transient state (queue ZSETs, inflight counters, circuit breaker hashes) backed by PostgreSQL as the authoritative system of record for job metadata.

## Glossary

- **Dispatcher**: The Execution Plane worker that dequeues jobs from `qpu:queue:ready` and routes them to QPU nodes.
- **QPU_Node**: A physical or simulated quantum processing unit registered in the `qpu_nodes` PostgreSQL table with an HTTP endpoint.
- **Capability_Filter**: The pre-routing step that excludes QPU nodes that cannot satisfy a job's qubit and health requirements.
- **Cost_Scorer**: The component that assigns a numeric routing cost to each eligible QPU node using weighted least-connections combined with EWMA latency.
- **Circuit_Breaker**: Per-node fault detector stored in `qpu:node:{id}:cb` (Redis Hash) that transitions through CLOSED, OPEN, and HALF_OPEN states to prevent requests from reaching unhealthy nodes.
- **Dequeue_Script**: The Redis Lua script executed via `EVAL` that atomically pops a job, increments node inflight count, increments user active count, and writes a processing lease.
- **EWMA**: Exponentially Weighted Moving Average — a rolling latency estimate updated with smoothing factor `EWMA_ALPHA` (default 0.2) after each completed dispatch.
- **Lease**: A 30-second visibility timeout recorded in `qpu:processing` (ZSET scored by `lease_expires_at_ms`) that allows the Dispatcher to reclaim jobs from crashed workers.
- **DLQ**: Dead Letter Queue — the destination for jobs that have exhausted all retry attempts, requiring manual inspection.
- **SJF_Bonus**: Shortest-Job-First bonus applied to the composite priority score for low-shot or calibration-class jobs.
- **Inflight_Counter**: The atomic Redis integer at `qpu:node:{id}:inflight` tracking active jobs on a given QPU node.
- **Retry_Count**: The `jobs.retry_count` integer column in PostgreSQL tracking how many dispatch attempts a job has consumed.
- **Backoff**: Exponential delay between retry attempts, computed as `2^retry_count × 1000 ms + random_jitter_ms`.

---

## Requirements

### Requirement 1: Capability Filtering

**User Story:** As a Dispatcher, I want to exclude QPU nodes that cannot satisfy a job's qubit or health requirements, so that jobs are only routed to nodes capable of executing them.

#### Acceptance Criteria

1. WHEN the Dispatcher evaluates nodes for a job, THE Capability_Filter SHALL exclude any QPU_Node where `qpu_nodes.max_qubits` is less than `jobs.required_qubits`.
2. WHEN the Dispatcher evaluates nodes for a job, THE Capability_Filter SHALL exclude any QPU_Node where `qpu_nodes.status` is not `'HEALTHY'` (excluding nodes with status `'DEGRADED'`, `'OFFLINE'`, or `'CALIBRATING'`).
3. WHEN the Dispatcher evaluates nodes for a job, THE Capability_Filter SHALL exclude any QPU_Node where the `state` field in `qpu:node:{id}:cb` equals `'OPEN'`.
4. IF no QPU_Node remains eligible after capability filtering, THEN THE Dispatcher SHALL leave the job in `qpu:queue:ready` and defer dispatch until the next dispatch loop iteration.
5. THE Capability_Filter SHALL evaluate all three exclusion conditions independently such that a node is excluded when any single condition is true.

---

### Requirement 2: Node Cost Scoring

**User Story:** As a Dispatcher, I want to route each job to the least-loaded, fastest-responding eligible node, so that throughput is maximised and latency is minimised across the QPU fleet.

#### Acceptance Criteria

1. WHEN eligible nodes are identified after capability filtering, THE Cost_Scorer SHALL compute a cost for each node using the formula: `cost_i = ((inflight_i + 1) / weight_i) × ewma_latency_ms_i`, where `inflight_i` is read from `qpu:node:{id}:inflight`, `weight_i` is read from `qpu_nodes.weight`, and `ewma_latency_ms_i` is read from the `ewma_latency_ms` field of `qpu:node:{id}:cb`.
2. WHEN computing node costs, THE Cost_Scorer SHALL only include nodes where `inflight_i` is strictly less than `qpu_nodes.max_concurrency`.
3. WHEN costs are computed, THE Dispatcher SHALL select the eligible node with the minimum cost value.
4. WHEN a dispatch completes (success or permanent failure), THE Dispatcher SHALL update `ewma_latency_ms` in `qpu:node:{id}:cb` using the formula: `ewma = EWMA_ALPHA × sample_latency_ms + (1 − EWMA_ALPHA) × previous_ewma`, where `EWMA_ALPHA` is a configuration constant with default value `0.2`.
5. IF all eligible nodes have `inflight_i` equal to `qpu_nodes.max_concurrency`, THEN THE Dispatcher SHALL leave the job in `qpu:queue:ready` and defer dispatch until the next dispatch loop iteration.
6. THE Cost_Scorer SHALL read `EWMA_ALPHA` from configuration and SHALL NOT hardcode the smoothing factor value.

---

### Requirement 3: Atomic Dequeue and Visibility Lease

**User Story:** As a Dispatcher, I want job dequeue, inflight counter increment, user concurrency increment, and lease creation to execute atomically, so that no job is lost, double-dispatched, or left without a reclaim anchor if a worker crashes.

#### Acceptance Criteria

1. THE Dequeue_Script SHALL be a single Redis Lua script executed with `EVAL` that performs the following four operations in sequence: (a) `ZPOPMIN qpu:queue:ready` to pop the highest-priority job, (b) `INCR qpu:node:{id}:inflight` on the selected node, (c) `INCR` the active job counter in `ratelimit:{user_id}` for the job's owning user, and (d) `ZADD qpu:processing <lease_expires_at_ms> <job_id>` with a lease expiry 30 000 ms from the current time.
2. IF any step in the Dequeue_Script fails, THEN THE Dequeue_Script SHALL roll back all preceding side effects via compensating commands before returning an error, so that no partial state is applied.
3. THE Dispatcher SHALL decrement `qpu:node:{id}:inflight` only after receiving a final response from the QPU_Node — defined as a successful result, a permanent failure, or a lease expiry reclaim — and SHALL NOT decrement the counter on a transient failure that triggers a retry.
4. THE Dispatcher SHALL NOT use the Dequeue_Script to dispatch a job to a user whose active job count in `ratelimit:{user_id}` already equals `users.max_concurrent_jobs`; in that case, THE Dispatcher SHALL skip that job and evaluate the next eligible entry in `qpu:queue:ready`.
5. WHEN the Dispatcher reclaims a job due to lease expiry (worker crash recovery), THE Dispatcher SHALL decrement `qpu:node:{id}:inflight` for the node that held the expired lease before requeuing the job.

---

### Requirement 4: Circuit Breaker State Machine

**User Story:** As a system operator, I want per-node circuit breakers to automatically isolate failing QPU nodes and allow controlled recovery, so that transient node failures do not cascade across the job queue.

#### Acceptance Criteria

1. THE Circuit_Breaker SHALL store its state in the `qpu:node:{id}:cb` Redis Hash with fields: `state` (one of `'CLOSED'`, `'OPEN'`, `'HALF_OPEN'`), `failure_count` (integer), and `reset_at` (Unix epoch milliseconds).
2. WHEN a QPU_Node returns 3 consecutive HTTP 503 responses or timeout errors, THE Circuit_Breaker SHALL transition from `CLOSED` to `OPEN` and set `reset_at` to `current_time_ms + 15000`.
3. WHEN the Circuit_Breaker state is `OPEN` and `current_time_ms` is greater than or equal to `reset_at`, THE Circuit_Breaker SHALL transition to `HALF_OPEN` and allow a single probe request to the QPU_Node.
4. WHEN the Circuit_Breaker is in state `HALF_OPEN` and the probe request succeeds, THE Circuit_Breaker SHALL transition to `CLOSED` and reset `failure_count` to `0`.
5. WHEN the Circuit_Breaker is in state `HALF_OPEN` and the probe request fails, THE Circuit_Breaker SHALL transition back to `OPEN` and set a new `reset_at` to `current_time_ms + 15000`.
6. THE Circuit_Breaker SHALL apply each state transition atomically to `qpu:node:{id}:cb` so that concurrent Dispatcher workers observe a consistent state.
7. WHILE the Circuit_Breaker state is `OPEN`, THE Capability_Filter SHALL exclude the corresponding QPU_Node from all routing decisions.
8. THE Circuit_Breaker SHALL track only consecutive failures — a successful response from the QPU_Node SHALL reset `failure_count` to `0` while remaining in `CLOSED` state.

---

### Requirement 5: Exponential Backoff Retries and Dead Letter Queue

**User Story:** As a system operator, I want transiently failed jobs to be retried with increasing delays up to a maximum attempt count, so that temporary node or network issues do not permanently lose work, while malformed jobs fail fast without wasting resources.

#### Acceptance Criteria

1. WHEN a job dispatch fails with a transient error (non-permanent HTTP error or timeout), THE Dispatcher SHALL requeue the job into `qpu:queue:ready` with a delayed re-eligibility time of `backoff_ms = (2^jobs.retry_count × 1000) + random_jitter_ms` milliseconds from the current time.
2. WHEN a job is requeued after a transient failure, THE Dispatcher SHALL increment `jobs.retry_count` in PostgreSQL before computing the backoff delay.
3. WHEN computing the composite priority score for a retried job, THE Dispatcher SHALL use the original `jobs.queued_at` timestamp as the FIFO anchor, not the retry time, so that retried jobs do not jump ahead of jobs queued after the original submission.
4. WHEN `jobs.retry_count` reaches 3 (meaning 3 total dispatch attempts have been made), THE Dispatcher SHALL set `jobs.status` to `'FAILED'` in PostgreSQL and move the job to the DLQ for manual inspection without further retry.
5. WHEN a job dispatch fails with a non-retriable error (HTTP 4xx response indicating a malformed payload rejected by the QPU_Node), THE Dispatcher SHALL set `jobs.status` to `'FAILED'` in PostgreSQL immediately without incrementing `jobs.retry_count` or requeuing the job.
6. THE Dispatcher SHALL distinguish transient from non-retriable errors by HTTP response status code: 4xx responses SHALL be treated as non-retriable and 5xx responses or network timeouts SHALL be treated as transient.

---

### Requirement 6: Mock QPU Node Profiles for Verification

**User Story:** As a developer, I want a set of well-defined mock QPU node profiles, so that the load balancer and circuit breaker behaviour can be verified against realistic node characteristics without requiring physical QPU hardware.

#### Acceptance Criteria

1. THE system SHALL provide a mock QPU node profile named `qpu-fast` with `max_qubits = 8`, `max_concurrency = 2`, nominal round-trip latency of approximately 150 ms, and an HTTP 503 error rate of approximately 1%.
2. THE system SHALL provide a mock QPU node profile named `qpu-large` with `max_qubits = 32`, `max_concurrency = 1`, nominal round-trip latency of approximately 800 ms, and an HTTP 503 error rate of approximately 2%.
3. THE system SHALL provide a mock QPU node profile named `qpu-flaky` with `max_qubits = 16`, `max_concurrency = 2`, nominal round-trip latency of approximately 300 ms, and an HTTP 503 error rate of approximately 30%.
4. WHEN a job requires more than 8 qubits, THE Capability_Filter SHALL exclude `qpu-fast` and route the job only to `qpu-large` or `qpu-flaky` (subject to their own eligibility).
5. WHEN `qpu-flaky` accumulates 3 consecutive HTTP 503 responses during a verification run, THE Circuit_Breaker for `qpu-flaky` SHALL transition to `OPEN` and exclude that node from routing for at least 15 000 ms.
6. THE mock node profiles SHALL be registered in the `qpu_nodes` PostgreSQL table using the exact `id` values `'qpu-fast'`, `'qpu-large'`, and `'qpu-flaky'` as specified in the data schema.
