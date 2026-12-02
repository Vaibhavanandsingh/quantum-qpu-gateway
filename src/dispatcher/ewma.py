from src.dispatcher.config import LoadBalancerConfig


def apply_ewma(prior: float, sample_latency_ms: float, alpha: float) -> float:
    return alpha * sample_latency_ms + (1 - alpha) * prior


async def update_ewma(
    node_id: str,
    sample_latency_ms: float,
    redis_client,
    config: LoadBalancerConfig,
) -> float:
    key = f"qpu:node:{node_id}:cb"
    current = await redis_client.hget(key, "ewma_latency_ms")
    prior = config.EWMA_BOOTSTRAP_MS if current is None else float(current)
    new_ewma = apply_ewma(prior, sample_latency_ms, config.EWMA_ALPHA)
    await redis_client.hset(key, "ewma_latency_ms", new_ewma)
    return new_ewma
