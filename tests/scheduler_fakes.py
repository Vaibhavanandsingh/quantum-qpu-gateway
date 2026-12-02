"""In-memory PostgreSQL stand-in for scheduler unit tests."""


class TablePg:
    def __init__(self) -> None:
        self.users: dict[str, dict] = {}
        self.jobs: dict[str, dict] = {}
        self.nodes: dict[str, dict] = {}
        self.fail_updates = False

    async def fetchval(self, query, *args):
        text = " ".join(query.split())
        if "max_concurrent_jobs" in text:
            user = self.users.get(str(args[0]))
            return None if user is None else user["max_concurrent_jobs"]
        if "SELECT user_id" in text:
            job = self.jobs.get(str(args[0]))
            return None if job is None else job["user_id"]
        if "tier_weight" in text:
            user = self.users.get(str(args[0]))
            return None if user is None else user["tier_weight"]
        if "endpoint_url" in text:
            node = self.nodes.get(str(args[0]))
            return None if node is None else node["endpoint_url"]
        raise AssertionError(text)

    async def fetchrow(self, query, *args):
        job = self.jobs.get(str(args[0]))
        if job is None:
            return None
        if "JOIN users" in query:
            user = self.users[str(job["user_id"])]
            return {**job, "tier_weight": user["tier_weight"]}
        return job

    async def execute(self, query, *args):
        if self.fail_updates:
            raise RuntimeError("postgres unavailable")
        job = self.jobs[str(args[0])]
        text = " ".join(query.split())
        if "status = 'QUEUED'" in text or "status='QUEUED'" in text:
            delayed_only = "status = 'DELAYED'" in text or "status='DELAYED'" in text
            running_only = "status = 'RUNNING'" in text or "status='RUNNING'" in text
            if delayed_only and job["status"] != "DELAYED":
                return
            if running_only and job["status"] != "RUNNING":
                return
            job["status"] = "QUEUED"
            if "assigned_node_id" in text:
                job["assigned_node_id"] = None
            return
        if "status = 'RUNNING'" in text or "status='RUNNING'" in text:
            job["status"] = "RUNNING"
            job["assigned_node_id"] = args[1]
            return
        if "status = 'COMPLETED'" in text or "status='COMPLETED'" in text:
            job["status"] = "COMPLETED"
            job["result"] = args[1]
            return
        if "status = 'FAILED'" in text or "status='FAILED'" in text:
            job["status"] = "FAILED"
            job["error_message"] = args[1]
            return
        if "retry_count = retry_count + 1" in text:
            job["retry_count"] += 1
            return
        raise AssertionError(text)
