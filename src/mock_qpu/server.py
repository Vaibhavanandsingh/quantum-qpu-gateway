import asyncio
import os
import random
from dataclasses import dataclass

from fastapi import FastAPI
from fastapi.responses import JSONResponse


@dataclass(slots=True)
class MockQPUConfig:
    node_id: str
    qubit_capacity: int
    max_concurrency: int
    latency_ms: int
    error_rate: float

    @classmethod
    def from_env(cls) -> "MockQPUConfig":
        return cls(
            node_id=os.getenv("NODE_ID", "qpu-mock"),
            qubit_capacity=int(os.getenv("QUBIT_CAPACITY", "8")),
            max_concurrency=int(os.getenv("MAX_CONCURRENCY", "1")),
            latency_ms=int(os.getenv("LATENCY_MS", "0")),
            error_rate=float(os.getenv("ERROR_RATE", "0")),
        )


config = MockQPUConfig.from_env()
app = FastAPI()


@app.post("/execute")
async def execute(payload: dict):
    if random.random() < config.error_rate:
        return JSONResponse(status_code=503, content={"detail": "QPU unavailable"})
    await asyncio.sleep(config.latency_ms / 1000)
    return {"node_id": config.node_id, "result": {"counts": {"0": 500, "1": 500}}}


@app.get("/health")
async def health():
    return {"status": "ok", "node_id": config.node_id}
