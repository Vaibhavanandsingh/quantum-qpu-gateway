import logging
import time

from src.dispatcher.config import LoadBalancerConfig

logger = logging.getLogger(__name__)

_STATES = {"CLOSED", "OPEN", "HALF_OPEN"}


def _key(node_id: str) -> str:
    return f"qpu:node:{node_id}:cb"


def _now_ms() -> int:
    return int(time.time() * 1000)


def _clean(data: dict) -> tuple[str, int, int] | None:
    state = data.get("state")
    if state not in _STATES:
        return None
    try:
        failure_count = int(data.get("failure_count", 0))
        reset_at = int(data.get("reset_at", 0))
    except (TypeError, ValueError):
        return None
    return state, failure_count, reset_at


async def _initialise(redis_client, key: str) -> None:
    await redis_client.hset(key, mapping={"state": "CLOSED", "failure_count": 0, "reset_at": 0})


class CircuitBreakerManager:
    async def get_state(self, node_id: str, redis_client, now_ms: int | None = None) -> str:
        key = _key(node_id)
        data = await redis_client.hgetall(key)
        if not data or "state" not in data:
            await _initialise(redis_client, key)
            return "CLOSED"
        parsed = _clean(data)
        if parsed is None:
            logger.error("malformed circuit breaker hash for %s; resetting", node_id)
            await _initialise(redis_client, key)
            return "CLOSED"
        state, _failure_count, reset_at = parsed
        current = _now_ms() if now_ms is None else now_ms
        if state == "OPEN" and current >= reset_at:
            await self._open_to_half_open(redis_client, key)
            return "HALF_OPEN"
        return state

    async def _open_to_half_open(self, redis_client, key: str) -> None:
        try:
            async with redis_client.pipeline(transaction=True) as pipe:
                await pipe.watch(key)
                pipe.multi()
                pipe.hset(key, "state", "HALF_OPEN")
                await pipe.execute()
                return
        except Exception:
            logger.debug("WATCH transition failed for %s; applying HALF_OPEN directly", key)
        await redis_client.hset(key, "state", "HALF_OPEN")

    async def record_failure(
        self,
        node_id: str,
        redis_client,
        config: LoadBalancerConfig,
        now_ms: int | None = None,
    ) -> str:
        key = _key(node_id)
        state = await redis_client.hget(key, "state")
        if state not in _STATES:
            if state is not None:
                logger.error("malformed circuit breaker state %r for %s; resetting", state, node_id)
            await _initialise(redis_client, key)
            state = "CLOSED"
        new_count = int(await redis_client.hincrby(key, "failure_count", 1))
        if new_count >= config.CB_FAILURE_THRESHOLD or state == "HALF_OPEN":
            current = _now_ms() if now_ms is None else now_ms
            reset_at = current + config.CB_OPEN_DURATION_MS
            await redis_client.hset(key, mapping={"state": "OPEN", "reset_at": reset_at})
            return "OPEN"
        await redis_client.hset(key, "state", "CLOSED")
        return "CLOSED"

    async def record_success(self, node_id: str, redis_client) -> None:
        key = _key(node_id)
        state = await redis_client.hget(key, "state")
        if state == "HALF_OPEN":
            await redis_client.hset(key, mapping={"state": "CLOSED", "failure_count": 0})
        elif state == "CLOSED":
            await redis_client.hset(key, "failure_count", 0)
