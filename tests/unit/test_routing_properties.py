from dataclasses import replace

from hypothesis import given, settings
from hypothesis import strategies as st

from src.dispatcher.models import Job, NodeSnapshot
from src.dispatcher.routing import compute_node_cost, filter_eligible_nodes, select_best_node

_EXAMPLES = settings(max_examples=100, deadline=None)


@st.composite
def node_snapshot_strategy(draw):
    return NodeSnapshot(
        node_id=draw(st.text(min_size=1, max_size=8, alphabet="abcd")),
        endpoint_url="http://node",
        max_qubits=draw(st.integers(1, 64)),
        max_concurrency=draw(st.integers(1, 8)),
        weight=draw(st.integers(1, 10)),
        status=draw(st.sampled_from(["HEALTHY", "DEGRADED", "OFFLINE", "CALIBRATING"])),
        cb_state=draw(st.sampled_from(["CLOSED", "OPEN", "HALF_OPEN"])),
        inflight=draw(st.integers(0, 8)),
        ewma_latency_ms=draw(st.floats(min_value=0.1, max_value=5_000, allow_nan=False, allow_infinity=False)),
        failure_count=draw(st.integers(0, 6)),
        reset_at=draw(st.integers(0, 2_000_000_000_000)),
    )


@st.composite
def job_strategy(draw):
    return Job(
        id="job",
        user_id="user",
        required_qubits=draw(st.integers(1, 64)),
        base_priority=draw(st.integers(1, 100)),
        shots=draw(st.integers(1, 5_000)),
    )


def _excluded(job: Job, node: NodeSnapshot) -> bool:
    return (
        node.max_qubits < job.required_qubits
        or node.status != "HEALTHY"
        or node.cb_state == "OPEN"
        or node.inflight >= node.max_concurrency
    )


# Feature: qpu-load-balancer-circuit-breaker, Property 1: Filter Soundness
@_EXAMPLES
@given(st.lists(node_snapshot_strategy(), max_size=12), job_strategy())
def test_property_1_filter_soundness(nodes, job):
    chosen = filter_eligible_nodes(job, nodes)
    assert all(not _excluded(job, node) for node in chosen)
    assert all(node not in chosen for node in nodes if _excluded(job, node))
    assert all(node in chosen for node in nodes if not _excluded(job, node))


# Feature: qpu-load-balancer-circuit-breaker, Property 2: Cost Monotonicity
@_EXAMPLES
@given(node_snapshot_strategy(), st.integers(min_value=0, max_value=10))
def test_property_2_cost_monotonicity(node, inflight):
    lower = replace(node, inflight=inflight)
    higher = replace(node, inflight=inflight + 1)
    assert compute_node_cost(higher) > compute_node_cost(lower)


# Feature: qpu-load-balancer-circuit-breaker, Property 3: Minimum Cost Selection
@_EXAMPLES
@given(st.lists(node_snapshot_strategy(), min_size=1, max_size=12))
def test_property_3_minimum_cost_selection(nodes):
    chosen = select_best_node(nodes)
    chosen_cost = compute_node_cost(chosen)
    assert all(compute_node_cost(node) >= chosen_cost for node in nodes)
