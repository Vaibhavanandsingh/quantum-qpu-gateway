from src.dispatcher.models import Job, NodeSnapshot


def _eligible(job: Job, node: NodeSnapshot) -> bool:
    if node.max_qubits < job.required_qubits:
        return False
    if node.status != "HEALTHY":
        return False
    if node.cb_state == "OPEN":
        return False
    if node.inflight >= node.max_concurrency:
        return False
    return True


def filter_eligible_nodes(job: Job, nodes: list[NodeSnapshot]) -> list[NodeSnapshot]:
    """Return nodes that pass every capability check. Never raises."""
    return [node for node in nodes if _eligible(job, node)]


def compute_node_cost(node: NodeSnapshot) -> float:
    return ((node.inflight + 1) / node.weight) * node.ewma_latency_ms


def select_best_node(eligible_nodes: list[NodeSnapshot]) -> NodeSnapshot:
    if not eligible_nodes:
        raise ValueError("eligible_nodes is empty")
    return min(eligible_nodes, key=compute_node_cost)
