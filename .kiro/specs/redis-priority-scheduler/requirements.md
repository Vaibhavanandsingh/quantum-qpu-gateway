# Requirements Document

## Introduction

The Redis Priority Scheduler is the job-ordering and dispatch-readiness subsystem of the Quantum Hardware Access Gateway (QHAG). It manages how jobs move through `qpu:queue:ready` and `qpu:queue:delayed`, enforcing composite priority ordering, shortest-job-first preferences, starvation prevention, delayed execution, and per-user concurrency limits. The subsystem must guarantee strict priority ordering between RBAC tiers, preserve FIFO ordering within equal-priority tiers, prevent indefinite starvation of low-priority jobs, and prevent any single user from monopolizing QPU hardware.

## Glossary

- **Scheduler**: The component responsible for computing priority scores and placing job IDs into `qpu:queue:ready` or `qpu:queue:delayed`.
- **Dispatcher**: The background worker that dequeues jobs from `qpu:queue:ready` and dispatches them to QPU nodes.
- **Aging_Sweeper**: The background process that decrements ZSET scores for long-waiting jobs to prevent starvation.
- **Delayed_Ticker**: The background process that promotes due jobs from `qpu:queue:delayed` into `qpu:queue:ready`.
- **effective_priority**: The computed integer `user.tier_weight + job.base_priority + sjf_bonus`.
- **composite_score**: The `float64` ZSET score encoding both priority and enqueue time: `(1000 − effective_priority) × 10¹³ + enqueue_timestamp_ms`.
- **tier_weight**: The fixed integer weight stored on the `users` row corresponding to the user's RBAC role (ADMIN=100, RESEARCHER=50, STANDARD=10).
- **sjf_bonus**: The Shortest-Job-First priority bonus added to `effective_priority` when a job qualifies.
- **SJF_SHOT_THRESHOLD**: A configuration constant defining the maximum shot count at or below which a job receives the SJF bonus.
- **SJF_BONUS_VALUE**: A configuration constant defining the integer bonus added to `effective_priority` for qualifying short jobs.
- **AGING_INTERVAL_SECONDS**: A configuration constant defining how frequently the Aging_Sweeper runs (default 5 seconds).
- **AGING_THRESHOLD_SECONDS**: A configuration constant defining the minimum wait time before a job becomes eligible for score aging (default 30 seconds).
- **AGING_FACTOR**: A configuration constant defining the score decrement multiplier per elapsed second beyond the aging threshold.
- **lease_expires_at_ms**: The Unix millisecond timestamp at which a job's processing lease expires.
- **enqueue_timestamp_ms**: The Unix millisecond timestamp recorded when a job is added to `qpu:queue:ready`.
- **QPU**: Quantum Processing Unit — the hardware device that executes quantum circuits.

---

## Requirements

### Requirement 1: Composite Priority Score Computation

**User Story:** As a platform operator, I want all queued jobs scored by a single `float64` value that encodes both priority tier and enqueue time, so that `ZPOPMIN` on `qpu:queue:ready` always selects the globally highest-priority job while preserving FIFO order among jobs of equal priority.

#### Acceptance Criteria

1. WHEN a job is accepted and its status is set to `QUEUED`, THE Scheduler SHALL compute `composite_score` as `(1000 − effective_priority) × 10¹³ + enqueue_timestamp_ms` and insert the job ID into `qpu:queue:ready` with that score.
2. THE Scheduler SHALL compute `effective_priority` as the integer sum of `user.tier_weight`, `job.base_priority`, and `sjf_bonus`.
3. THE Scheduler SHALL read `user.tier_weight` directly from the `users` row and SHALL NOT derive it from the role string at dispatch time.
4. THE Scheduler SHALL accept `job.base_priority` values in the range 1 to 100 inclusive, as stored in `jobs.base_priority`.
5. WHEN two jobs have identical `effective_priority`, THE Scheduler SHALL assign a lower `composite_score` to the job with the earlier `enqueue_timestamp_ms`, preserving strict FIFO ordering within that priority tier.
6. THE Dispatcher SHALL use `ZPOPMIN` on `qpu:queue:ready` to dequeue the job with the lowest `composite_score`, which corresponds to the highest effective priority.
7. THE Scheduler SHALL store only job IDs as ZSET member values in `qpu:queue:ready` and SHALL NOT store circuit payloads in Redis.

---

### Requirement 2: RBAC Tier Weights

**User Story:** As a platform operator, I want user role tiers to contribute a fixed integer weight to job priority scores, so that ADMIN and RESEARCHER users consistently receive preferential scheduling over STANDARD users.

#### Acceptance Criteria

1. THE Scheduler SHALL assign `tier_weight = 100` to users with role `ADMIN`, `tier_weight = 50` to users with role `RESEARCHER`, and `tier_weight = 10` to users with role `STANDARD`.
2. WHEN a user account is created, THE System SHALL store the correct `tier_weight` on the `users` row in PostgreSQL at account creation time.
3. THE Scheduler SHALL use the `tier_weight` value stored in the `users` row when computing `effective_priority` and SHALL NOT recompute it from the role string.
4. WHEN a job submitted by an ADMIN user and a job submitted by a STANDARD user have the same `job.base_priority` and `sjf_bonus`, THE Scheduler SHALL assign a lower `composite_score` to the ADMIN user's job.

---

### Requirement 3: Shortest-Job-First (SJF) Bonus

**User Story:** As a researcher running quick calibration circuits, I want short jobs to receive a scheduling bonus, so that rapid diagnostic circuits are not held up behind long optimization batches.

#### Acceptance Criteria

1. WHEN `job.shots` is less than or equal to `SJF_SHOT_THRESHOLD`, THE Scheduler SHALL add `SJF_BONUS_VALUE` to the `effective_priority` for that job.
2. WHEN a job carries a calibration-class payload, THE Scheduler SHALL add `SJF_BONUS_VALUE` to the `effective_priority` for that job.
3. THE Scheduler SHALL read `SJF_SHOT_THRESHOLD` and `SJF_BONUS_VALUE` from the system configuration and SHALL NOT hardcode these values.
4. WHEN a job does not meet the SJF eligibility criteria, THE Scheduler SHALL set `sjf_bonus = 0` for that job.
5. WHEN a job meets both the shot-count and calibration-class criteria simultaneously, THE Scheduler SHALL apply `SJF_BONUS_VALUE` once and SHALL NOT apply it twice.

---

### Requirement 4: Priority Aging Sweeper (Starvation Prevention)

**User Story:** As a STANDARD-tier user, I want my queued jobs to gradually increase in priority the longer they wait, so that my jobs are guaranteed to execute within a bounded time and are not indefinitely blocked by higher-priority submissions.

#### Acceptance Criteria

1. THE Aging_Sweeper SHALL run as a background process on an interval defined by `AGING_INTERVAL_SECONDS`.
2. WHEN a job in `qpu:queue:ready` has been waiting longer than `AGING_THRESHOLD_SECONDS`, THE Aging_Sweeper SHALL decrement that job's ZSET score by `AGING_FACTOR` multiplied by the number of elapsed seconds beyond `AGING_THRESHOLD_SECONDS`.
3. THE Aging_Sweeper SHALL read the full contents of `qpu:queue:ready` using `ZRANGE … WITHSCORES` to identify candidate jobs and their current scores.
4. THE Aging_Sweeper SHALL apply score updates using `ZADD … XX` in a Redis pipeline and SHALL NOT use a Lua script for the sweeper operation.
5. THE Aging_Sweeper SHALL read `AGING_INTERVAL_SECONDS`, `AGING_THRESHOLD_SECONDS`, and `AGING_FACTOR` from the system configuration and SHALL NOT hardcode these values.
6. WHEN a job's score has been decremented by aging, THE Aging_Sweeper SHALL only update jobs that already exist in `qpu:queue:ready` using the `XX` flag and SHALL NOT insert new entries.

---

### Requirement 5: Delayed-Job Ticker

**User Story:** As a user scheduling quantum circuits for future execution, I want jobs submitted with a `scheduled_for` timestamp to remain dormant until their scheduled time, then enter the ready queue with a freshly computed priority score, so that delayed jobs do not interfere with immediately queued work.

#### Acceptance Criteria

1. WHEN a job is submitted with a non-null `scheduled_for` timestamp, THE Scheduler SHALL insert the job ID into `qpu:queue:delayed` with a ZSET score equal to the Unix epoch milliseconds of `scheduled_for`, and SHALL set `jobs.status = 'DELAYED'` in PostgreSQL.
2. WHEN a job is submitted with a non-null `scheduled_for` timestamp, THE Scheduler SHALL NOT insert the job into `qpu:queue:ready`.
3. THE Delayed_Ticker SHALL run continuously and SHALL identify due jobs by executing `ZRANGEBYSCORE qpu:queue:delayed -inf <now_ms>` where `<now_ms>` is the current Unix time in milliseconds.
4. WHEN the Delayed_Ticker identifies a due job, THE Delayed_Ticker SHALL atomically remove the job ID from `qpu:queue:delayed` and insert it into `qpu:queue:ready` with a freshly computed `composite_score`.
5. WHEN the Delayed_Ticker promotes a job from `qpu:queue:delayed` to `qpu:queue:ready`, THE Delayed_Ticker SHALL update `jobs.status` from `DELAYED` to `QUEUED` in PostgreSQL.
6. IF the Delayed_Ticker fails to atomically complete both the Redis move and the PostgreSQL status update for a given job, THEN THE Delayed_Ticker SHALL ensure the job is not left in an inconsistent state where it appears in both `qpu:queue:delayed` and `qpu:queue:ready` simultaneously.

---

### Requirement 6: Per-User Concurrency Cap

**User Story:** As a platform operator, I want to prevent any single user from holding more than their allowed number of concurrent running jobs, so that no user can monopolize QPU hardware capacity at the expense of other users.

#### Acceptance Criteria

1. BEFORE dispatching a job, THE Dispatcher SHALL read the user's current active job count from `ratelimit:{user_id}` in Redis.
2. WHEN the active job count in `ratelimit:{user_id}` equals `users.max_concurrent_jobs` for the job's owner, THE Dispatcher SHALL skip that job and move to the next eligible entry in `qpu:queue:ready`.
3. WHEN the Dispatcher skips a job due to the concurrency cap, THE Dispatcher SHALL leave the job ID in `qpu:queue:ready` and SHALL NOT requeue, cancel, or modify the job.
4. WHEN the Dispatcher skips a job due to the concurrency cap, THE Dispatcher SHALL reconsider the skipped job on the next dispatch loop iteration.
5. WHEN the Dispatcher skips a job due to the concurrency cap, THE Dispatcher SHALL NOT block the dispatch loop — it SHALL proceed immediately to evaluate the next job in the queue.
6. WHEN a job transitions out of `RUNNING` status (to `COMPLETED`, `FAILED`, or `CANCELLED`), THE System SHALL decrement the active job count in `ratelimit:{user_id}` to reflect the freed concurrency slot.

---

### Requirement 7: Score Idempotency and Consistency

**User Story:** As a platform operator, I want the priority score assigned to a job to remain consistent between its initial enqueue and any subsequent re-enqueue after retry, so that retried jobs do not receive unintended priority boosts or penalties.

#### Acceptance Criteria

1. WHEN a job is requeued after a transient failure, THE Scheduler SHALL recompute `composite_score` using the original `enqueue_timestamp_ms` from `jobs.queued_at` and the job's current `effective_priority`.
2. THE Scheduler SHALL NOT use the retry attempt time as `enqueue_timestamp_ms` when recomputing a score for a retried job.
3. WHEN a delayed job is promoted from `qpu:queue:delayed` to `qpu:queue:ready`, THE Delayed_Ticker SHALL compute `enqueue_timestamp_ms` as the current time of promotion rather than the original `scheduled_for` time, so that the job enters the ready queue at its natural FIFO position.
