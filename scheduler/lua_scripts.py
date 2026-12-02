from pathlib import Path

from redis.exceptions import ResponseError

from scheduler.errors import DequeueFailedError, EmptyQueueError

_SCRIPT_PATH = Path(__file__).resolve().parent / "lua" / "dequeue_lease.lua"


def load_dequeue_lease_script() -> str:
    return _SCRIPT_PATH.read_text()


async def run_dequeue_lease(redis, node_id: str, user_id: str, lease_expires_at_ms: int) -> str:
    script = load_dequeue_lease_script()
    try:
        result = await redis.eval(
            script,
            4,
            "qpu:queue:ready",
            f"qpu:node:{node_id}:inflight",
            f"ratelimit:{user_id}",
            "qpu:processing",
            str(lease_expires_at_ms),
        )
    except ResponseError as exc:
        message = str(exc)
        if "EMPTY_QUEUE" in message:
            raise EmptyQueueError(message) from exc
        if "DEQUEUE_FAILED" in message:
            raise DequeueFailedError(message) from exc
        raise
    if isinstance(result, (bytes, str)) and "EMPTY_QUEUE" in str(result):
        raise EmptyQueueError(str(result))
    if isinstance(result, (bytes, str)) and "DEQUEUE_FAILED" in str(result):
        raise DequeueFailedError(str(result))
    return result.decode() if isinstance(result, bytes) else str(result)
