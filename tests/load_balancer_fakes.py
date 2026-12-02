from datetime import datetime, timezone


class Gateway:
    """Small asyncpg stand-in for dispatcher tests."""

    def __init__(self) -> None:
        self.users: dict[str, dict] = {}
        self.jobs: dict[str, dict] = {}
        self.nodes: dict[str, dict] = {}

    def add_user(self, user_id="user-1", tier_weight=10, max_concurrent_jobs=3) -> str:
        self.users[user_id] = {
            "id": user_id,
            "tier_weight": tier_weight,
            "max_concurrent_jobs": max_concurrent_jobs,
        }
        return user_id

    def add_node(
        self,
        node_id="qpu-fast",
        endpoint_url="http://qpu.test",
        max_qubits=32,
        max_concurrency=2,
        weight=1,
        status="HEALTHY",
    ) -> str:
        self.nodes[node_id] = {
            "id": node_id,
            "endpoint_url": endpoint_url,
            "max_qubits": max_qubits,
            "max_concurrency": max_concurrency,
            "weight": weight,
            "status": status,
        }
        return node_id

    def add_job(self, job_id="job-1", user_id="user-1", **overrides) -> str:
        job = {
            "id": job_id,
            "user_id": user_id,
            "assigned_node_id": None,
            "status": "QUEUED",
            "base_priority": 10,
            "required_qubits": 4,
            "shots": 1000,
            "estimated_duration_ms": 500,
            "retry_count": 0,
            "queued_at": datetime(2026, 6, 1, tzinfo=timezone.utc),
            "scheduled_for": None,
            "payload": {"type": "circuit"},
            "error_message": None,
            "result": None,
        }
        job.update(overrides)
        self.jobs[job_id] = job
        return job_id

    async def fetch(self, query, *args):
        if "qpu_nodes" not in query:
            raise AssertionError(query)
        return [dict(node) for node in self.nodes.values() if node["status"] == "HEALTHY"]

    async def fetchrow(self, query, *args):
        job = self.jobs.get(str(args[0]))
        if job is None:
            return None
        user = self.users[str(job["user_id"])]
        return {**job, "tier_weight": user["tier_weight"], "max_concurrent_jobs": user["max_concurrent_jobs"]}

    async def fetchval(self, query, *args):
        if "retry_count" not in query:
            raise AssertionError(query)
        job = self.jobs[str(args[0])]
        job["retry_count"] += 1
        return job["retry_count"]

    async def execute(self, query, *args):
        job = self.jobs[str(args[0])]
        text = " ".join(query.split())
        if "status = 'RUNNING'" in text:
            job["status"] = "RUNNING"
            job["assigned_node_id"] = args[1]
            return
        if "status = 'COMPLETED'" in text:
            job["status"] = "COMPLETED"
            job["result"] = args[1]
            return
        if "status = 'FAILED'" in text:
            job["status"] = "FAILED"
            job["error_message"] = args[1]
            return
        if "status = 'QUEUED'" in text:
            job["status"] = "QUEUED"
            if "assigned_node_id" in text:
                job["assigned_node_id"] = None
            return
        raise AssertionError(text)
