from pathlib import Path

from redis.exceptions import ResponseError

def _script_path() -> Path:
    name = Path("lua") / "dequeue_lease.lua"
    candidates = [
        Path(__file__).resolve().parents[2] / name,
        Path.cwd() / name,
        Path("/app") / name,
    ]
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return candidates[0]


_SCRIPT_PATH = _script_path()
DEQUEUE_LEASE_SCRIPT = _SCRIPT_PATH.read_text()


async def run_dequeue_lease(redis_client, keys: list[str], args: list[str]) -> str:
    """Run the dequeue script. Compensate counter updates when a later step fails."""
    script = redis_client.register_script(DEQUEUE_LEASE_SCRIPT)
    try:
        result = await script(keys=keys, args=args)
    except ResponseError as exc:
        message = str(exc)
        if "ERR_QUEUE_EMPTY" not in message:
            key_type = await redis_client.type(keys[0])
            if key_type in ("zset", b"zset"):
                pipe = redis_client.pipeline(transaction=True)
                pipe.decr(keys[2])
                pipe.decr(keys[3])
                members = await redis_client.zrangebyscore(keys[1], args[0], args[0])
                for member in members:
                    pipe.zrem(keys[1], member)
                await pipe.execute()
        raise
    if isinstance(result, bytes):
        return result.decode()
    return str(result)
