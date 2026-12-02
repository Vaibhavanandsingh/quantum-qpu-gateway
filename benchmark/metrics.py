import logging
import math
import os
from collections import Counter
from datetime import datetime

from benchmark.models import JobRecord, MetricsReport

logger = logging.getLogger(__name__)


def _wait_ms(job: JobRecord) -> float | None:
    if job.started_at is None or job.submit_time is None:
        return None
    return (job.started_at - job.submit_time).total_seconds() * 1000


def _percentiles(samples: list[float]) -> tuple[float, float]:
    if not samples:
        return 0.0, 0.0
    if len(samples) == 1:
        return samples[0], samples[0]
    import statistics

    buckets = statistics.quantiles(samples, n=100)
    p50, p95 = float(buckets[49]), float(buckets[94])
    if p50 > p95 and math.isclose(p50, p95, rel_tol=1e-9, abs_tol=1e-4):
        p95 = p50
    return p50, p95


def circuit_breaker_trips() -> int:
    """Read qpu-flaky's failure counter. -1 when Redis cannot be reached."""
    try:
        import redis

        client = redis.Redis.from_url(
            os.getenv("REDIS_URL", "redis://localhost:6379/0"),
            socket_connect_timeout=0.2,
            decode_responses=True,
        )
        raw = client.hget("qpu:node:qpu-flaky:cb", "failure_count")
        client.close()
    except Exception:
        logger.warning("circuit breaker counter unavailable", exc_info=True)
        return -1
    if raw is None:
        return 0
    return int(raw)


def collect_metrics(jobs: list[JobRecord], cb_trip_count: int | None = None) -> MetricsReport:
    waits = [wait for job in jobs if (wait := _wait_ms(job)) is not None]
    p50, p95 = _percentiles(waits)
    distribution = Counter(job.assigned_node_id for job in jobs if job.assigned_node_id)
    histogram = Counter(job.retry_count for job in jobs)
    dropped = sum(1 for job in jobs if job.timed_out or job.status not in {"COMPLETED", "FAILED"})
    trips = circuit_breaker_trips() if cb_trip_count is None else cb_trip_count
    return MetricsReport(
        p50_wait_ms=p50,
        p95_wait_ms=p95,
        node_distribution=dict(distribution),
        dropped_jobs=dropped,
        cb_trip_count=trips,
        retry_histogram=dict(histogram),
    )


def assert_invariants(report: MetricsReport, total: int) -> None:
    if report.dropped_jobs != 0:
        raise AssertionError(f"FAIL: Zero Dropped Jobs — {report.dropped_jobs} dropped")
    assigned = sum(report.node_distribution.values())
    if assigned != total:
        raise AssertionError(
            f"FAIL: node distribution sums to {assigned}, expected {total}"
        )
    if report.p50_wait_ms > report.p95_wait_ms:
        raise AssertionError("FAIL: p50 > p95")
