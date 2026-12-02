# Design Document

## Overview

The QPU Load Balancer and Circuit Breaker subsystem is the core dispatch engine of the Execution Plane. It runs as a set of cooperative background workers that consume jobs from Redis, route them to the least-loaded healthy QPU node, track node health through circuit breakers, and handle transient failures through bounded retries with exponential backoff.

The subsystem sits entirely in the Execution Plane — it has no synchronous client-facing surface. The Control Plane deposits job IDs into `qpu:queue:ready` and the subsystem takes over from there, eventually writing outcomes back to PostgreSQL (`jobs.status`, `jobs.result`, `jobs.error_message`).

Key design goals:
- **No lost jobs**: every dequeue is atomic; a 30-second visibility lease anchors crash recovery.
- **No cascading failures**: per-node circuit breakers isolate failing QPUs within 3 consecutive errors.
- **Fair throughput**: per-user concurrency caps and priority aging prevent both starvation and monopoly.
- **Testable logic**: all routing decisions are pure functions over in-memory snapshots, decoupled from Redis I/O, enabling property-based tests without infrastructure.

---

## Architecture

### Component Diagram

```mermaid
graph TD
    subgraph "Redis"
        QR["qpu:queue:ready (ZSET)"]
        QP["qpu:processing (ZSET)"]
        INF["qpu:node:{id}:inflight (String)"]
        CB["qpu:node:{id}:cb (Hash)"]
        RL["ratelimit:{user_id} (Hash)"]
    end

    subgraph "PostgreSQL"
        JOBS["jobs"]
        NODES["qpu_nodes"]
    end

    subgraph "Execution Plane Workers"
        DL["Dispatcher Loop"]
        CF["Capability Filter"]
        CS["Cost Scorer"]
        CBM["Circuit Breaker Manager"]
        EWMA["EWMA Updater"]
        RH["Retry Handler"]
        DLQ["DLQ Writer"]
        LRW["Lease Reclaim Watchdog"]
    end

    subgraph "QPU Fleet"
        QPU1["qpu-fast (HTTP)"]
        QPU2["qpu-large (HTTP)"]
        QPU3["qpu-flaky (HTTP)"]
    end

    QR -->|ZPOPMIN via Lua| DL
    DL --> CF
    CF -->|reads| CB
    CF -->|reads| INF
    CF -->|reads| NODES
    CF --> CS
    CS -->|reads| INF
    CS -->|reads| CB
    CS --> DL
    DL -->|EVAL Lua dequeue+lease| QR
    DL -->|INCR| INF
    DL -->|INCR| RL
    DL -->|ZADD| QP
    DL -->|UPDATE status=RUNNING| JOBS
    DL -->|HTTP POST| QPU1
    DL -->|HTTP POST| QPU2
    DL -->|HTTP POST| QPU3
    DL --> EWMA
    EWMA -->|HSET ewma_latency_ms| CB
    DL --> CBM
    CBM -->|HSET state,failure_count,reset_at| CB
    DL --> RH
    RH -->|ZADD retry with backoff| QR
    RH -->|UPDATE retry_count| JOBS
    RH --> DLQ
    DLQ -->|UPDATE status=FAILED| JOBS
    LRW -->|ZRANGEBYSCORE expired| QP
    LRW -->|DECR| INF
    LRW -->|ZADD| QR
    LRW -->|UPDATE status=QUEUED| JOBS
```

### Worker Responsibilities

| Worker | Trigger | Redis ops | PostgreSQL ops |
|---|---|---|---|
| **Dispatcher Loop** | Continuous poll of `qpu:queue:ready` | Lua EVAL (dequeue+lease), DECR inflight after result | UPDATE jobs.status = RUNNING / COMPLETED |
| **Capability Filter** | Called inline by Dispatcher | HGET cb.state per node, GET inflight per node | SELECT qpu_nodes |
| **Cost Scorer** | Called inline by Dispatcher | HGET ewma_latency_ms, GET inflight | (none) |
| **Circuit Breaker Manager** | Called after each QPU response | HSET qpu:node:{id}:cb | (none) |
| **EWMA Updater** | Called after each completed dispatch | HSET ewma_latency_ms in qpu:node:{id}:cb | (none) |
| **Retry Handler** | Called on transient failure | ZADD qpu:queue:ready with backoff score | UPDATE jobs.retry_count |
| **DLQ Writer** | Called when retry_count ≥ MAX_RETRY_ATTEMPTS or 4xx | (remove from qpu:processing) | UPDATE jobs.status = FAILED, jobs.error_message |
| **Lease Reclaim Watchdog** | Every 30 s — scans `qpu:processing` | ZRANGEBYSCORE, ZREM, DECR inflight, ZADD ready | UPDATE jobs.status = QUEUED |

---

### Sequence Diagram — Full Dispatch Path

```mermaid
sequenceDiagram
    participant DL as Dispatcher Loop
    participant CF as Capability Filter
    participant CS as Cost Scorer
    participant Redis
    participant PG as PostgreSQL
    participant QPU as QPU Node

    DL->>Redis: ZRANGE qpu:queue:ready 0 0 WITHSCORES (peek)
    Redis-->>DL: job_id, score
    DL->>PG: SELECT job WHERE id=job_id (get required_qubits, user_id)
    DL->>PG: SELECT qpu_nodes (get all nodes)
    DL->>Redis: HGETALL qpu:node:{id}:cb (per node)
    DL->>Redis: GET qpu:node:{id}:inflight (per node)
    DL->>CF: filter_eligible_nodes(job, nodes, snapshots)
    CF-->>DL: eligible_nodes[]

    alt no eligible nodes
        DL->>DL: defer — sleep, retry next loop
    else eligible nodes found
        DL->>Redis: GET ratelimit:{user_id}
        alt user at max_concurrent_jobs
            DL->>DL: skip job, advance to next in queue
        else user under cap
            DL->>CS: compute_node_cost(node) for each eligible
            CS-->>DL: costs[]
            DL->>DL: select_best_node(eligible_nodes)
            DL->>Redis: EVAL dequeue_lease.lua (ZPOPMIN, INCR inflight, INCR ratelimit, ZADD processing)
            Redis-->>DL: OK / rollback error
            DL->>PG: UPDATE jobs SET status='RUNNING', assigned_node_id=node_id, started_at=NOW()
            DL->>QPU: HTTP POST /execute {circuit_payload}
            QPU-->>DL: 200 OK {result} | 5xx | 4xx | timeout

            alt 200 OK
                DL->>PG: UPDATE jobs SET status='COMPLETED', result=..., completed_at=NOW()
                DL->>Redis: ZREM qpu:processing job_id
                DL->>Redis: DECR qpu:node:{id}:inflight
                DL->>Redis: DECR ratelimit:{user_id}
                DL->>Redis: HSET qpu:node:{id}:cb ewma_latency_ms (EWMA update)
                DL->>Redis: HSET qpu:node:{id}:cb failure_count=0 (CB record_success)
            else 5xx or timeout
                DL->>Redis: HSET qpu:node:{id}:cb failure_count++ (CB record_failure)
                DL->>DL: RetryHandler.handle_failure(job, error)
            else 4xx
                DL->>Redis: ZREM qpu:processing job_id
                DL->>Redis: DECR qpu:node:{id}:inflight
                DL->>Redis: DECR ratelimit:{user_id}
                DL->>PG: UPDATE jobs SET status='FAILED', error_message=...
            end
        end
    end
```

---

### Sequence Diagram — Circuit Breaker State Transitions

```mermaid
sequenceDiagram
    participant DL as Dispatcher
    participant CBM as CircuitBreakerManager
    participant Redis

    Note over CBM,Redis: CLOSED → OPEN (3 consecutive failures)
    DL->>CBM: record_failure(node_id)
    CBM->>Redis: HINCRBY qpu:node:{id}:cb failure_count 1
    Redis-->>CBM: failure_count = 3
    CBM->>Redis: HSET qpu:node:{id}:cb state=OPEN reset_at=(now+15000)
    CBM-->>DL: state=OPEN

    Note over CBM,Redis: OPEN → HALF_OPEN (reset_at elapsed)
    DL->>CBM: get_state(node_id)
    CBM->>Redis: HGETALL qpu:node:{id}:cb
    Redis-->>CBM: state=OPEN, reset_at=T
    CBM->>CBM: now_ms >= reset_at → auto-transition
    CBM->>Redis: HSET qpu:node:{id}:cb state=HALF_OPEN
    CBM-->>DL: state=HALF_OPEN (probe allowed)

    Note over CBM,Redis: HALF_OPEN → CLOSED (probe success)
    DL->>QPU: HTTP POST /execute (probe)
    QPU-->>DL: 200 OK
    DL->>CBM: record_success(node_id)
    CBM->>Redis: HSET qpu:node:{id}:cb state=CLOSED failure_count=0

    Note over CBM,Redis: HALF_OPEN → OPEN (probe failure)
    DL->>QPU: HTTP POST /execute (probe)
    QPU-->>DL: 503
    DL->>CBM: record_failure(node_id)
    CBM->>Redis: HSET qpu:node:{id}:cb state=OPEN reset_at=(now+15000)
```

---

### Sequence Diagram — Retry Path

```mermaid
sequenceDiagram
    participant DL as Dispatcher
    participant RH as RetryHandler
    participant PG as PostgreSQL
    participant Redis

    DL->>QPU: HTTP POST /execute
    QPU-->>DL: 503 Service Unavailable

    DL->>RH: handle_failure(job, http_status=503)
    RH->>RH: is_retriable_error(503) → True
    RH->>PG: UPDATE jobs SET retry_count = retry_count + 1
    PG-->>RH: retry_count = N

    alt retry_count < MAX_RETRY_ATTEMPTS (3)
        RH->>RH: backoff_ms = compute_backoff_ms(N)
        Note right of RH: backoff_ms = 2^N × 1000 + jitter
        RH->>RH: new_score = composite_score(job, enqueue_time=jobs.queued_at)
        Note right of RH: original queued_at preserved as FIFO anchor
        RH->>Redis: ZADD qpu:queue:ready new_score job_id (re-eligible after backoff)
        RH->>Redis: ZREM qpu:processing job_id
        RH->>Redis: DECR qpu:node:{id}:inflight
        RH->>Redis: DECR ratelimit:{user_id}
        RH->>PG: UPDATE jobs SET status='QUEUED'
    else retry_count == MAX_RETRY_ATTEMPTS
        RH->>PG: UPDATE jobs SET status='FAILED', error_message=...
        RH->>Redis: ZREM qpu:processing job_id
        RH->>Redis: DECR qpu:node:{id}:inflight
        RH->>Redis: DECR ratelimit:{user_id}
        Note right of RH: job enters DLQ (FAILED status = manual inspection)
    end
```

---

### Sequence Diagram — Lease Reclaim Watchdog

```mermaid
sequenceDiagram
    participant LRW as Lease Reclaim Watchdog
    participant Redis
    participant PG as PostgreSQL

    loop every 30 seconds
        LRW->>Redis: ZRANGEBYSCORE qpu:processing -inf <now_ms>
        Redis-->>LRW: [expired_job_id, ...]

        loop for each expired_job_id
            LRW->>PG: SELECT job WHERE id=expired_job_id (get assigned_node_id, user_id)
            LRW->>Redis: DECR qpu:node:{assigned_node_id}:inflight
            LRW->>Redis: DECR ratelimit:{user_id}
            LRW->>Redis: ZREM qpu:processing expired_job_id
            LRW->>Redis: ZADD qpu:queue:ready <composite_score> expired_job_id
            LRW->>PG: UPDATE jobs SET status='QUEUED', assigned_node_id=NULL
        end
    end
```

---

## Components and Interfaces

### LoadBalancerConfig

Central configuration dataclass. All tunable constants live here — no magic numbers in business logic.

```python
@dataclass
class LoadBalancerConfig:
    EWMA_ALPHA: float = 0.2             # Smoothing factor for latency EWMA
    CB_FAILURE_THRESHOLD: int = 3       # Consecutive failures before CB trips to OPEN
    CB_OPEN_DURATION_MS: int = 15_000   # How long CB stays OPEN before probing
    LEASE_DURATION_MS: int = 30_000     # Visibility lease on qpu:processing
    MAX_RETRY_ATTEMPTS: int = 3         # Total dispatch attempts before DLQ
    JITTER_MAX_MS: int = 1_000          # Upper bound for random retry jitter
    SJF_SHOT_THRESHOLD: int = 500       # Shot count at or below which SJF bonus applies
    SJF_BONUS: int = 5                  # Priority bonus awarded to short jobs
```

### NodeSnapshot

Immutable value object capturing all per-node data needed for a single routing decision. Prevents repeated Redis round-trips and makes routing functions pure.

```python
@dataclass(frozen=True)
class NodeSnapshot:
    node_id: str
    max_qubits: int
    max_concurrency: int
    weight: int
    status: str                 # 'HEALTHY' | 'DEGRADED' | 'OFFLINE' | 'CALIBRATING'
    cb_state: str               # 'CLOSED' | 'OPEN' | 'HALF_OPEN'
    inflight: int               # current value of qpu:node:{id}:inflight
    ewma_latency_ms: float      # from qpu:node:{id}:cb hash field
```

### Capability Filter

```python
def filter_eligible_nodes(
    job: Job,
    nodes: List[NodeSnapshot],
) -> List[NodeSnapshot]:
    """
    Returns nodes that satisfy all three hard-exclusion conditions:
      1. max_qubits >= job.required_qubits
      2. status == 'HEALTHY'
      3. cb_state != 'OPEN'
    AND have spare capacity:
      4. inflight < max_concurrency
    All four conditions evaluated independently; exclusion on any single failure.
    """
```

**Design note**: This function is intentionally pure (no Redis I/O). The caller is responsible for assembling `List[NodeSnapshot]` from Redis + PostgreSQL before invoking the filter. This decoupling enables property-based testing without infrastructure.

### Cost Scorer

```python
def compute_node_cost(node: NodeSnapshot) -> float:
    """
    cost = ((inflight + 1) / weight) * ewma_latency_ms
    Lower cost = preferred node.
    """

def select_best_node(eligible_nodes: List[NodeSnapshot]) -> NodeSnapshot:
    """
    Returns the NodeSnapshot with minimum compute_node_cost.
    Raises ValueError if eligible_nodes is empty.
    """
```

### EWMA Updater

```python
def update_ewma(
    node_id: str,
    sample_latency_ms: float,
    redis_client: Redis,
    config: LoadBalancerConfig,
) -> float:
    """
    Reads current ewma_latency_ms from qpu:node:{id}:cb,
    computes new_ewma = alpha * sample + (1 - alpha) * old_ewma,
    writes new_ewma back via HSET.
    Returns new_ewma value.
    """
```

**Initial value**: If `ewma_latency_ms` is absent from the hash (first dispatch), use `sample_latency_ms` as the seed value.

### Circuit Breaker Manager

```python
class CircuitBreakerManager:

    def get_state(self, node_id: str, redis_client: Redis) -> str:
        """
        Reads qpu:node:{id}:cb. If state=OPEN and now_ms >= reset_at,
        atomically sets state=HALF_OPEN and returns 'HALF_OPEN'.
        Otherwise returns stored state.
        Uses WATCH + MULTI/EXEC to guard the OPEN→HALF_OPEN auto-transition.
        """

    def record_failure(self, node_id: str, redis_client: Redis, config: LoadBalancerConfig) -> str:
        """
        Increments failure_count in qpu:node:{id}:cb.
        If failure_count reaches CB_FAILURE_THRESHOLD:
            - Sets state=OPEN
            - Sets reset_at = now_ms + CB_OPEN_DURATION_MS
        If current state is HALF_OPEN (probe failed):
            - Sets state=OPEN
            - Sets reset_at = now_ms + CB_OPEN_DURATION_MS
        Returns new state.
        """

    def record_success(self, node_id: str, redis_client: Redis) -> None:
        """
        If state is HALF_OPEN: sets state=CLOSED, failure_count=0.
        If state is CLOSED: sets failure_count=0 (reset consecutive counter).
        No-op if state is OPEN (success from an OPEN node is unexpected).
        """
```

**Atomicity**: All multi-field writes to `qpu:node:{id}:cb` use a Redis pipeline with WATCH to prevent partial updates when concurrent Dispatcher workers observe the same node.

### Atomic Dequeue + Lease Lua Script

Path: `lua/dequeue_lease.lua`

```lua
-- KEYS[1] = qpu:queue:ready
-- KEYS[2] = qpu:processing
-- KEYS[3] = qpu:node:{node_id}:inflight
-- KEYS[4] = ratelimit:{user_id}
-- ARGV[1] = lease_expires_at_ms (string)
-- ARGV[2] = node_id (for error messages only)

local job_id = redis.call('ZPOPMIN', KEYS[1])
if #job_id == 0 then
    return redis.error_reply('ERR_QUEUE_EMPTY')
end
job_id = job_id[1]

local inflight = redis.call('INCR', KEYS[3])
local user_active = redis.call('INCR', KEYS[4])
local lease = redis.call('ZADD', KEYS[2], ARGV[1], job_id)

-- All steps succeeded; return job_id
return job_id
```

**Rollback strategy**: Lua scripts in Redis are atomic by design — if any `redis.call` raises an error (e.g., wrong type), Redis stops executing the script at that line. The compensating rollback for a mid-script error is handled in the calling Python code: if the EVAL returns an error after partial execution, the Dispatcher issues compensating `DECR` / `ZREM` / `ZADD` calls to restore consistency. The script itself uses a linear sequence so the caller can determine which steps completed based on the error point.

### Backoff and Retry Logic

```python
def compute_backoff_ms(retry_count: int, config: LoadBalancerConfig) -> int:
    """
    Returns: (2 ** retry_count) * 1000 + randint(0, config.JITTER_MAX_MS)
    retry_count is the value BEFORE this attempt (0-indexed).
    """

def is_retriable_error(http_status: int) -> bool:
    """
    True  for 5xx responses and network timeouts (OSError, asyncio.TimeoutError).
    False for 4xx responses (malformed payload, auth failure, etc.).
    """

class RetryHandler:
    def handle_failure(
        self,
        job: Job,
        error: DispatchError,
        redis_client: Redis,
        pg_conn: Connection,
        config: LoadBalancerConfig,
    ) -> None:
        """
        1. If is_retriable_error(error.http_status):
              - Increment jobs.retry_count in PostgreSQL.
              - If new retry_count >= MAX_RETRY_ATTEMPTS: route to DLQ.
              - Else: compute backoff, requeue into qpu:queue:ready using
                jobs.queued_at as FIFO anchor (not current time).
        2. If not is_retriable_error (4xx): route to DLQ immediately,
              do NOT increment retry_count.
        3. In both DLQ cases: DECR inflight, DECR ratelimit, ZREM processing,
              UPDATE jobs.status='FAILED'.
        """
```

### Mock QPU Node Server

A lightweight FastAPI application used for integration and property tests. Each instance represents one node profile.

```python
# mock_qpu/server.py

@dataclass
class MockQPUConfig:
    node_id: str
    max_qubits: int
    nominal_latency_ms: int     # base sleep before response
    error_rate: float           # probability of returning HTTP 503
    qubit_capacity: int         # alias for max_qubits in routing context

app = FastAPI()

@app.post("/execute")
async def execute(payload: dict, config: MockQPUConfig = Depends(get_config)):
    if random.random() < config.error_rate:
        raise HTTPException(status_code=503, detail="QPU unavailable")
    await asyncio.sleep(config.nominal_latency_ms / 1000)
    return {"node_id": config.node_id, "result": {"counts": {"0": 500, "1": 500}}}
```

**Node profiles** (registered in `qpu_nodes` PostgreSQL table):

| `id` | `max_qubits` | `max_concurrency` | Nominal latency | 503 rate |
|---|---|---|---|---|
| `qpu-fast` | 8 | 2 | 150 ms | 1% |
| `qpu-large` | 32 | 1 | 800 ms | 2% |
| `qpu-flaky` | 16 | 2 | 300 ms | 30% |

---

## Data Models

### In-Memory Routing Data

The Dispatcher assembles a `List[NodeSnapshot]` before each routing decision by reading from both PostgreSQL and Redis. This snapshot is short-lived (single dispatch iteration) and is never persisted.

```
NodeSnapshot {
    node_id:          str       ← qpu_nodes.id
    max_qubits:       int       ← qpu_nodes.max_qubits
    max_concurrency:  int       ← qpu_nodes.max_concurrency
    weight:           int       ← qpu_nodes.weight
    status:           str       ← qpu_nodes.status
    cb_state:         str       ← qpu:node:{id}:cb → state
    inflight:         int       ← qpu:node:{id}:inflight
    ewma_latency_ms:  float     ← qpu:node:{id}:cb → ewma_latency_ms
}
```

### Redis State Summary

| Key | Type | Written by | Read by |
|---|---|---|---|
| `qpu:queue:ready` | ZSET | Control Plane (enqueue), Retry Handler (re-enqueue), Lease Watchdog (re-enqueue) | Dispatcher (ZPOPMIN via Lua) |
| `qpu:processing` | ZSET | Dequeue Lua script (ZADD) | Lease Watchdog (ZRANGEBYSCORE), Dispatcher (ZREM on completion) |
| `qpu:node:{id}:inflight` | String | Dequeue Lua (INCR), Dispatcher/Watchdog (DECR) | Cost Scorer, Capability Filter |
| `qpu:node:{id}:cb` | Hash | Circuit Breaker Manager (state, failure_count, reset_at), EWMA Updater (ewma_latency_ms) | Capability Filter (state), Cost Scorer (ewma_latency_ms), CB Manager (all fields) |
| `ratelimit:{user_id}` | Hash | Dequeue Lua (INCR), Dispatcher/Watchdog (DECR) | Dispatcher (concurrency check) |

### PostgreSQL State Transitions

```
QUEUED  ──► RUNNING  ──► COMPLETED
                     ──► FAILED
                     ──► CANCELLED (external)
DELAYED ──► QUEUED   (via delayed-job promoter, out of scope for this feature)
```

The Dispatcher owns the `QUEUED → RUNNING` and `RUNNING → COMPLETED/FAILED` transitions. The Lease Watchdog owns the `RUNNING → QUEUED` reset on lease expiry.

### DispatchError (internal value object)

```python
@dataclass
class DispatchError:
    http_status: int | None     # None for network timeouts
    message: str
    is_timeout: bool = False
```

---

## Correctness Properties

*A property is a characteristic or behavior that should hold true across all valid executions of a system — essentially, a formal statement about what the system should do. Properties serve as the bridge between human-readable specifications and machine-verifiable correctness guarantees.*

**Property reflection**: The prework identified properties for 1.1, 1.2, 1.3, 1.5 (filter exclusion), 2.2 (capacity exclusion), 2.3 (argmin selection), 2.1/2.4 (cost formula and EWMA), 3.3/3.5 (inflight invariant), 4.2–4.5/4.8 (CB state machine), 5.3 (FIFO anchor), 5.4/5.5/5.6 (retry cap and error classification). After reflection:

- Properties 1.1, 1.2, 1.3, 1.5, and 2.2 all test exclusion logic from `filter_eligible_nodes`. They are consolidated into a single **filter soundness** property that covers all exclusion conditions together.
- Properties 4.2, 4.3, 4.4, 4.5, and 4.8 all test the CB state machine transitions. They are consolidated into a single **CB transition determinism** property since all transitions are deterministic given the same input state.
- Properties 5.4, 5.5, and 5.6 all relate to error classification and retry cap. They are expressed as two properties: retry cap (5.4) and error classification (5.5/5.6), which provide distinct validation.

---

### Property 1: Filter Soundness

*For any* job and any list of `NodeSnapshot` values, every node returned by `filter_eligible_nodes` must satisfy all four eligibility conditions: `max_qubits >= job.required_qubits`, `status == 'HEALTHY'`, `cb_state != 'OPEN'`, and `inflight < max_concurrency`. Conversely, any node failing at least one condition must be absent from the returned list.

**Validates: Requirements 1.1, 1.2, 1.3, 1.5, 2.2**

---

### Property 2: Cost Monotonicity

*For any* `NodeSnapshot`, incrementing `inflight` by one while holding `weight` and `ewma_latency_ms` constant must strictly increase `compute_node_cost`. That is, for all valid `inflight` values `n`, `compute_node_cost(node with inflight=n+1) > compute_node_cost(node with inflight=n)`.

**Validates: Requirements 2.1**

---

### Property 3: Minimum Cost Selection

*For any* non-empty list of eligible `NodeSnapshot` values, `select_best_node` must return the node with the globally minimum `compute_node_cost`. No other node in the list may have a strictly lower cost than the returned node.

**Validates: Requirements 2.3**

---

### Property 4: EWMA Convergence

*For any* initial EWMA value and any target sample value `s`, repeatedly applying `update_ewma` with the same `s` must cause the EWMA to converge monotonically toward `s`. Formally, after `N` identical samples, `|ewma_N − s| < |ewma_0 − s|` for all `N > 0`, and as `N → ∞`, `ewma_N → s`.

**Validates: Requirements 2.4, 2.6**

---

### Property 5: Circuit Breaker Transition Determinism

*For any* initial circuit breaker state and any input event (record_failure, record_success, get_state with varying `now_ms`), the resulting state transition must be deterministic:
- In `CLOSED` state, exactly `CB_FAILURE_THRESHOLD` consecutive failures transitions to `OPEN`; any intervening success resets `failure_count` to 0.
- In `OPEN` state, `get_state` with `now_ms >= reset_at` transitions to `HALF_OPEN`.
- In `HALF_OPEN` state, `record_success` transitions to `CLOSED` with `failure_count = 0`; `record_failure` transitions to `OPEN` with a new `reset_at`.

**Validates: Requirements 4.2, 4.3, 4.4, 4.5, 4.8**

---

### Property 6: Inflight Invariant

*For any* dispatched job, the `qpu:node:{id}:inflight` counter must be decremented exactly once over the job's full lifecycle, regardless of how many retry attempts occur. The counter is incremented on dequeue and decremented exactly once on the first final disposition event: successful completion, permanent failure (4xx or exhausted retries), or lease expiry reclaim.

**Validates: Requirements 3.3, 3.5**

---

### Property 7: Retry Cap

*For any* job experiencing only transient failures, `jobs.retry_count` must never exceed `MAX_RETRY_ATTEMPTS` before `jobs.status` transitions to `'FAILED'`. The job must be retried at most `MAX_RETRY_ATTEMPTS − 1` times and dispatched at most `MAX_RETRY_ATTEMPTS` times total before being written to the DLQ.

**Validates: Requirements 5.4**

---

### Property 8: Backoff Growth

*For any* valid `retry_count` value `n` in `[0, MAX_RETRY_ATTEMPTS − 1)`, ignoring the random jitter component, `compute_backoff_ms(n+1) > compute_backoff_ms(n)`. The base backoff (before jitter) must strictly increase with each retry attempt.

**Validates: Requirements 5.1**

---

### Property 9: Error Classification Completeness

*For any* integer HTTP status code, `is_retriable_error` must classify it unambiguously: all codes in `[400, 499]` return `False`; all codes in `[500, 599]` and timeout sentinel values return `True`. *For any* 4xx error routed through `RetryHandler.handle_failure`, `jobs.retry_count` must not be incremented and `jobs.status` must be set to `'FAILED'` immediately.

**Validates: Requirements 5.5, 5.6**

---

### Property 10: FIFO Anchor Preservation

*For any* retried job, the composite priority score written to `qpu:queue:ready` on re-enqueue must use `jobs.queued_at` (the original submission timestamp) as the FIFO component, not the current timestamp at retry time. For two jobs with the same effective priority, the one with the earlier `queued_at` must have a lower (higher-priority) score after re-enqueue.

**Validates: Requirements 5.3**

---

## Error Handling

### Dispatcher-Level Error Categories

| Error category | Detection | Action |
|---|---|---|
| **No eligible nodes** | `filter_eligible_nodes` returns empty list | Leave job in `qpu:queue:ready`; sleep and retry next dispatch loop |
| **All nodes at capacity** | All eligible nodes have `inflight == max_concurrency` | Same as above |
| **User at concurrency cap** | `ratelimit:{user_id}` count equals `max_concurrent_jobs` | Skip job; advance to next entry in queue |
| **Lua dequeue error** | EVAL returns error (e.g., queue empty between peek and pop) | Log warning; re-enter dispatch loop without side effects |
| **QPU 5xx / timeout** | HTTP response or `asyncio.TimeoutError` | Record CB failure; invoke RetryHandler; requeue with backoff |
| **QPU 4xx** | HTTP 4xx response | Mark FAILED immediately; no retry; DECR inflight; write DLQ record |
| **Lease expiry** | Watchdog finds expired entry in `qpu:processing` | DECR inflight for assigned node; re-enqueue job; reset status to QUEUED |
| **Max retries exceeded** | `retry_count >= MAX_RETRY_ATTEMPTS` after transient failure | Mark FAILED; write DLQ; DECR inflight |

### Circuit Breaker Error Handling

The CB manager must never raise an exception that crashes the Dispatcher. If the Redis hash for a node is absent or malformed:
- **Missing hash**: treat as `CLOSED` with `failure_count = 0`; initialize the hash on first write.
- **Malformed field** (e.g., non-integer `failure_count`): log an error, treat as CLOSED, and overwrite with a clean initial state.

### Inflight Counter Safety

If the Dispatcher crashes after the Lua dequeue script increments the inflight counter but before writing the lease to `qpu:processing`, the job would be dequeued but have no reclaim anchor. To mitigate this:
- The Lua script writes the lease as the final step. If the lease write fails, the compensating Python code re-runs `DECR inflight` and `DECR ratelimit` before propagating the error.
- The Lease Reclaim Watchdog runs every 30 seconds and catches any job that slips through without a processing entry.

### EWMA Bootstrap

On first dispatch to a new node where `ewma_latency_ms` is absent from the hash, the EWMA is seeded with the actual observed latency of the first dispatch. This prevents the initial cost of 0 from causing all jobs to pile onto a new node before any latency data is available.

---

## Testing Strategy

### Dual Approach

The subsystem uses both **property-based tests** (for universal correctness of routing logic) and **example-based unit/integration tests** (for specific scenarios and infrastructure behavior).

### Property-Based Tests

Library: **[Hypothesis](https://hypothesis.readthedocs.io/)** (Python)

Each property test maps to one Correctness Property from the section above. Tests run a minimum of **100 iterations** per property; Hypothesis will also shrink failing examples to minimal counterexamples.

| Test | Property | Key generators |
|---|---|---|
| `test_filter_soundness` | Property 1 | `st.lists(node_snapshot_strategy())`, `st.builds(Job, required_qubits=st.integers(1,64))` |
| `test_cost_monotonicity` | Property 2 | `node_snapshot_strategy()`, `st.integers(0, 10)` for inflight delta |
| `test_minimum_cost_selection` | Property 3 | `st.lists(node_snapshot_strategy(), min_size=1)` |
| `test_ewma_convergence` | Property 4 | `st.floats(1.0, 10000.0)` for initial/target, `st.integers(10,200)` for N |
| `test_cb_transition_determinism` | Property 5 | `st.lists(st.sampled_from(['failure','success']), min_size=1, max_size=20)` for event sequences |
| `test_inflight_invariant` | Property 6 | Simulated job lifecycle with mock Redis in-memory |
| `test_retry_cap` | Property 7 | `st.integers(0, MAX_RETRY_ATTEMPTS)` for initial retry_count |
| `test_backoff_growth` | Property 8 | `st.integers(0, MAX_RETRY_ATTEMPTS - 2)` for retry_count |
| `test_error_classification` | Property 9 | `st.integers(400,499)` for 4xx; `st.integers(500,599)` for 5xx |
| `test_fifo_anchor_preservation` | Property 10 | `st.builds(Job, queued_at=st.datetimes())`, `st.integers(0,2)` for retry_count |

**Tag format for each test**:
```python
# Feature: qpu-load-balancer-circuit-breaker, Property 1: Filter Soundness
```

### Example-Based Unit Tests

- `test_no_eligible_nodes_defers_dispatch`: all nodes excluded → job remains in ready queue.
- `test_user_at_concurrency_cap_skips_job`: user active count at limit → dispatcher skips.
- `test_lua_script_atomicity`: Redis integration test verifying all four Lua steps execute and all roll back on injected failure.
- `test_ewma_alpha_config_respected`: update_ewma with alpha=0.5 vs alpha=0.2 produces different results.
- `test_cb_hash_fields_present`: after any CB state change, hash contains all three required fields.
- `test_4xx_no_retry_count_increment`: 4xx error triggers FAILED without touching `retry_count`.

### Integration Tests

Using the mock QPU server (`mock_qpu/server.py`) and a local Redis + PostgreSQL instance:

- **Routing correctness**: submit a 10-qubit job; verify it routes only to `qpu-large` or `qpu-flaky`, never `qpu-fast`.
- **Circuit breaker trip**: configure `qpu-flaky` with 100% error rate; submit 3 jobs; verify CB transitions to OPEN and subsequent jobs route around it.
- **CB recovery**: after `CB_OPEN_DURATION_MS`, verify probe is sent and CB transitions to HALF_OPEN → CLOSED on success.
- **Lease reclaim**: crash a mock worker mid-job; wait for watchdog; verify job is re-queued and inflight counter is decremented.
- **Retry with backoff**: configure 2 transient failures followed by success; verify `retry_count` is 2 and `completed_at` is populated.
- **DLQ path**: configure 3 consecutive failures; verify job ends in FAILED status after MAX_RETRY_ATTEMPTS.

### Unit Tests Should Not

- Test AWS CloudWatch, external network behavior, or Redis implementation details.
- Test that specific Redis commands were called (use integration tests for that).
- Duplicate what property tests already cover comprehensively.
