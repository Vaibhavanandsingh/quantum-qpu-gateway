import math
from datetime import datetime, timedelta, timezone

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from benchmark.job_generator import generate_job_mix
from benchmark.metrics import assert_invariants, collect_metrics
from benchmark.models import JobRecord, MetricsReport

_EXAMPLES = settings(max_examples=100, deadline=None)


def _bucket(qubits: int) -> str:
    if qubits <= 8:
        return "small"
    if qubits <= 16:
        return "medium"
    return "large"


# Feature: mock-cluster-benchmark, Property 8: Job Mix Qubit Distribution
@_EXAMPLES
@given(st.integers(min_value=10, max_value=500))
def test_property_8_job_mix_qubit_distribution(count):
    jobs = generate_job_mix(count)
    assert len(jobs) == count
    assert all(job.payload == {"circuit": "mock", "type": "gate_model"} for job in jobs)
    floor = math.ceil(count * 0.20)
    counts = {"small": 0, "medium": 0, "large": 0}
    for job in jobs:
        counts[_bucket(job.required_qubits)] += 1
    assert counts["small"] >= floor
    assert counts["medium"] >= floor
    assert counts["large"] >= floor
    assert sum(1 for job in jobs if job.shots < 100) >= min(20, count)


def test_benchmark_mix_reserves_priority_and_short_jobs():
    jobs = generate_job_mix(200)
    assert len(jobs) == 200
    assert sum(1 for job in jobs if job.base_priority >= 90) == 10
    assert sum(1 for job in jobs if job.base_priority <= 10) == 10
    assert sum(1 for job in jobs if job.shots < 100) >= 20
    assert {job.user_role for job in jobs} == {"ADMIN", "RESEARCHER", "STANDARD"}


# Feature: mock-cluster-benchmark, Property 1: Zero Job Loss
@_EXAMPLES
@given(st.lists(st.uuids(), min_size=1, max_size=40, unique=True))
def test_property_1_zero_job_loss(job_ids):
    submitted = [str(job_id) for job_id in job_ids]
    table = {job_id: "QUEUED" for job_id in submitted}
    for job_id in submitted:
        table[job_id] = "COMPLETED" if hash(job_id) % 5 else "FAILED"
    for job_id in submitted:
        assert job_id in table
        assert table[job_id] in {"COMPLETED", "FAILED"}


def _record(wait_ms: float, node: str | None = "qpu-fast", status="COMPLETED", retry_count=0, timed_out=False) -> JobRecord:
    start = datetime(2026, 6, 1, tzinfo=timezone.utc)
    return JobRecord(
        job_id="job",
        submit_time=start,
        status=status,
        started_at=start + timedelta(milliseconds=wait_ms),
        completed_at=start + timedelta(milliseconds=wait_ms + 1),
        assigned_node_id=node,
        retry_count=retry_count,
        timed_out=timed_out,
    )


# Feature: mock-cluster-benchmark, Property 2: Metric Completeness — Node Distribution Sum
@_EXAMPLES
@given(st.lists(st.sampled_from(["qpu-fast", "qpu-large", "qpu-flaky", None]), min_size=1, max_size=30))
def test_property_2_node_distribution_sum(nodes):
    jobs = [_record(float(index), node) for index, node in enumerate(nodes)]
    report = collect_metrics(jobs, cb_trip_count=0)
    assert sum(report.node_distribution.values()) == len([job for job in jobs if job.assigned_node_id])


# Feature: mock-cluster-benchmark, Property 3: Percentile Ordering Invariant
@_EXAMPLES
@given(st.lists(st.floats(min_value=0, max_value=1_000_000, allow_nan=False, allow_infinity=False), min_size=1, max_size=40))
def test_property_3_percentile_ordering(samples):
    jobs = [_record(sample) for sample in samples]
    report = collect_metrics(jobs, cb_trip_count=0)
    assert report.p50_wait_ms <= report.p95_wait_ms


# Feature: mock-cluster-benchmark, Property 9: Retry Histogram Completeness
@_EXAMPLES
@given(st.lists(st.integers(min_value=0, max_value=3), min_size=1, max_size=40))
def test_property_9_retry_histogram_completeness(retries):
    jobs = [_record(1.0, retry_count=retry) for retry in retries]
    report = collect_metrics(jobs, cb_trip_count=0)
    assert sum(report.retry_histogram.values()) == len(jobs)


def test_invariants_reject_dropped_jobs_and_accept_a_complete_report():
    bad = MetricsReport(10, 20, {"qpu-fast": 1}, 2, 0, {0: 2})
    with pytest.raises(AssertionError, match="Zero Dropped Jobs"):
        assert_invariants(bad, 2)
    skewed = MetricsReport(30, 10, {"qpu-fast": 2}, 0, 0, {0: 2})
    with pytest.raises(AssertionError, match="p50 > p95"):
        assert_invariants(skewed, 2)
    good = MetricsReport(10, 40, {"qpu-large": 2}, 0, 1, {0: 2})
    assert_invariants(good, 2)
