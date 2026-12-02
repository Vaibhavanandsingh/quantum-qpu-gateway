import asyncio
import logging
import uuid
from datetime import datetime, timezone

from benchmark.models import JobRecord, JobSpec

logger = logging.getLogger(__name__)


def _parse_time(value):
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).replace("Z", "+00:00")
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _headers(api_key: str) -> dict[str, str]:
    return {
        "Authorization": f"ApiKey {api_key}",
        "X-API-Key": api_key,
        "Idempotency-Key": str(uuid.uuid4()),
    }


async def submit_job(session, api_base_url: str, spec: JobSpec, api_key: str) -> dict:
    submit_time = datetime.now(timezone.utc)
    payload = {
        "payload": spec.payload,
        "base_priority": spec.base_priority,
        "required_qubits": spec.required_qubits,
        "shots": spec.shots,
        "estimated_duration_ms": spec.estimated_duration_ms,
    }
    async with session.post(
        f"{api_base_url}/v1/jobs",
        json=payload,
        headers=_headers(api_key),
    ) as response:
        body = await response.json()
        if response.status != 202:
            raise RuntimeError(f"submit failed: {response.status} {body}")
    return {"job_id": body["job_id"], "submit_time": submit_time, "api_key": api_key}


async def run_benchmark(api_base_url: str, job_mix: list[JobSpec], api_keys: dict[str, str], session=None) -> list:
    """Fire every job at once. Returns submission records for the poller."""
    import aiohttp

    owns_session = session is None
    session = session or aiohttp.ClientSession()
    try:
        tasks = [
            submit_job(session, api_base_url, spec, api_keys[spec.user_role])
            for spec in job_mix
        ]
        return list(await asyncio.gather(*tasks))
    finally:
        if owns_session:
            await session.close()


async def _poll_one(session, api_base_url: str, submission: dict, timeout: int, interval: float) -> JobRecord:
    deadline = asyncio.get_running_loop().time() + timeout
    last_status = "QUEUED"
    body: dict = {}
    while asyncio.get_running_loop().time() < deadline:
        async with session.get(
            f"{api_base_url}/v1/jobs/{submission['job_id']}",
            headers=_headers(submission["api_key"]),
        ) as response:
            body = await response.json()
        last_status = body.get("status", last_status)
        if last_status in {"COMPLETED", "FAILED"}:
            return JobRecord(
                job_id=submission["job_id"],
                submit_time=submission["submit_time"],
                status=last_status,
                started_at=_parse_time(body.get("started_at")),
                completed_at=_parse_time(body.get("completed_at")),
                assigned_node_id=body.get("assigned_node_id"),
                retry_count=int(body.get("retry_count") or 0),
                timed_out=False,
            )
        await asyncio.sleep(interval)
    logger.warning("job %s timed out in status %s", submission["job_id"], last_status)
    return JobRecord(
        job_id=submission["job_id"],
        submit_time=submission["submit_time"],
        status=last_status,
        started_at=_parse_time(body.get("started_at")),
        completed_at=_parse_time(body.get("completed_at")),
        assigned_node_id=body.get("assigned_node_id"),
        retry_count=int(body.get("retry_count") or 0),
        timed_out=True,
    )


async def poll_until_terminal(submissions: list, timeout: int = 300, interval: float = 0.5, api_base_url: str = "", session=None) -> list[JobRecord]:
    import aiohttp

    owns_session = session is None
    session = session or aiohttp.ClientSession()
    try:
        tasks = [
            _poll_one(session, api_base_url, submission, timeout, interval)
            for submission in submissions
        ]
        return list(await asyncio.gather(*tasks))
    finally:
        if owns_session:
            await session.close()
