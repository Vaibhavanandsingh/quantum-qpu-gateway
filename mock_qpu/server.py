import asyncio
import random
import time

from fastapi import FastAPI
from fastapi.responses import JSONResponse

try:
    from mock_qpu.config import MockConfig, load_config
except ImportError:  # running inside the image, where modules sit on /app
    from config import MockConfig, load_config


def sleep_seconds(latency_ms: int, unit_interval: float | None = None) -> float:
    """Latency plus or minus 10 percent. `unit_interval` is in [0, 1]."""
    draw = random.random() if unit_interval is None else unit_interval
    jitter_ms = latency_ms * 0.1 * (2 * draw - 1)
    return max(0.0, (latency_ms + jitter_ms) / 1000.0)


def create_app(config: MockConfig) -> FastAPI:
    app = FastAPI(title=f"Mock QPU {config.node_id}")
    semaphore = asyncio.Semaphore(config.max_concurrency)
    app.state.config = config
    app.state.semaphore = semaphore
    app.state.active = 0
    app.state.peak_active = 0

    @app.get("/health")
    async def health():
        return {
            "status": "ok",
            "qubit_capacity": config.qubit_capacity,
            "max_concurrency": config.max_concurrency,
        }

    @app.post("/execute")
    async def execute(payload: dict):
        if semaphore._value <= 0:
            return JSONResponse(
                status_code=503,
                content={"error": "service_unavailable", "reason": "concurrency_limit_exceeded"},
            )
        await semaphore.acquire()
        app.state.active += 1
        app.state.peak_active = max(app.state.peak_active, app.state.active)
        started = time.perf_counter()
        try:
            if random.random() < config.error_rate:
                return JSONResponse(
                    status_code=503,
                    content={"error": "service_unavailable", "reason": "simulated_fault"},
                )
            delay = sleep_seconds(config.latency_ms)
            await asyncio.sleep(delay)
            shots = int(payload.get("shots") or 1)
            outcomes = [random.randint(0, 1) for _ in range(max(shots, 0))]
            elapsed_ms = (time.perf_counter() - started) * 1000
            return {
                "job_id": payload.get("job_id"),
                "node_id": config.node_id,
                "measurement_outcomes": outcomes,
                "shots": shots,
                "execution_time_ms": elapsed_ms,
            }
        finally:
            app.state.active -= 1
            semaphore.release()

    return app


def __getattr__(name: str):
    if name == "app":
        return create_app(load_config())
    raise AttributeError(name)
