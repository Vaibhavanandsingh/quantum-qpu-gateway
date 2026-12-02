import time

import httpx
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from mock_qpu.config import MockConfig
from mock_qpu.server import create_app, sleep_seconds


def _config(**overrides) -> MockConfig:
    values = {
        "qubit_capacity": 8,
        "max_concurrency": 2,
        "latency_ms": 0,
        "error_rate": 0.0,
        "node_id": "qpu-test",
    }
    values.update(overrides)
    return MockConfig(**values)


async def _post(app, shots=1):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://qpu") as client:
        return await client.post("/execute", json={"job_id": "job-1", "shots": shots})


async def test_health_reports_capacity():
    app = create_app(_config(qubit_capacity=16, max_concurrency=2))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://qpu") as client:
        response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "qubit_capacity": 16, "max_concurrency": 2}


async def test_success_returns_measurement_bits():
    app = create_app(_config(latency_ms=0, error_rate=0))
    response = await _post(app, shots=4)
    body = response.json()
    assert response.status_code == 200
    assert body["node_id"] == "qpu-test"
    assert body["job_id"] == "job-1"
    assert body["shots"] == 4
    assert len(body["measurement_outcomes"]) == 4
    assert set(body["measurement_outcomes"]) <= {0, 1}


async def test_simulated_fault_skips_the_wait():
    app = create_app(_config(latency_ms=5_000, error_rate=1))
    response = await _post(app)
    assert response.status_code == 503
    assert response.json()["reason"] == "simulated_fault"


# Feature: mock-cluster-benchmark, Property 4: Concurrency Enforcement
@settings(max_examples=100, deadline=None)
@given(st.integers(min_value=1, max_value=10))
async def test_property_4_concurrency_enforcement(limit):
    app = create_app(_config(max_concurrency=limit, latency_ms=40, error_rate=0))
    transport = httpx.ASGITransport(app=app)

    async def one(client):
        response = await client.post("/execute", json={"shots": 1})
        return response.status_code, response.json()

    async with httpx.AsyncClient(transport=transport, base_url="http://qpu") as client:
        import asyncio

        results = await asyncio.gather(*[one(client) for _ in range(limit + 1)])
    reasons = [body.get("reason") for status, body in results if status == 503]
    assert "concurrency_limit_exceeded" in reasons
    assert app.state.peak_active <= limit


# Feature: mock-cluster-benchmark, Property 5: Error Rate Accuracy
@settings(max_examples=100, deadline=None)
@given(st.floats(min_value=0.0, max_value=1.0))
async def test_property_5_error_rate_accuracy(error_rate):
    app = create_app(_config(max_concurrency=50, latency_ms=0, error_rate=error_rate))
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://qpu") as client:
        responses = []
        for _ in range(1000):
            response = await client.post("/execute", json={"shots": 1})
            responses.append(response)
    faults = sum(1 for response in responses if response.status_code == 503 and response.json()["reason"] == "simulated_fault")
    fraction = faults / len(responses)
    assert error_rate - 0.05 <= fraction <= error_rate + 0.05


# Feature: mock-cluster-benchmark, Property 7: Latency Simulation Bounds
@settings(max_examples=100, deadline=None)
@given(st.integers(min_value=1, max_value=5000), st.floats(min_value=0.0, max_value=1.0))
def test_property_7_latency_simulation_bounds(latency_ms, draw):
    seconds = sleep_seconds(latency_ms, draw)
    elapsed_ms = seconds * 1000
    assert latency_ms * 0.9 - 1e-6 <= elapsed_ms <= latency_ms * 1.1 + 1e-6


@pytest.mark.asyncio
async def test_execute_wall_clock_stays_inside_jitter_band():
    latency_ms = 200
    app = create_app(_config(latency_ms=latency_ms, error_rate=0.0, max_concurrency=1))
    started = time.perf_counter()
    response = await _post(app)
    elapsed_ms = (time.perf_counter() - started) * 1000
    assert response.status_code == 200
    assert latency_ms * 0.9 <= elapsed_ms <= latency_ms * 1.1 + 40
