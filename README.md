# Quantum QPU Gateway

Local stack for submitting quantum jobs, routing them across three mock QPUs, and measuring queue wait.

## Prerequisites

- Docker 24+
- Docker Compose 2.20+
- Python 3.11+
- curl
- psql (optional)

## Quick start

1. Clone the repository: `git clone <repo_url> && cd quantum-qpu-gateway`
2. Copy the environment file: `cp .env.example .env`
3. Start the stack: `docker compose up --wait`
4. Check the gateway: `curl http://localhost:8000/health`
5. Check the mock QPUs: `curl http://localhost:8080/health`, `curl http://localhost:8081/health`, `curl http://localhost:8082/health`
6. Run the benchmark: `python benchmark/run.py --api-url http://localhost:8000 --jobs 200`

Postgres is published on host port **5434** so it does not collide with a local Postgres on 5432. Inside the compose network it is still `postgres:5432`.

## What the benchmark reports

`benchmark/run.py` registers an ADMIN, a RESEARCHER, and a STANDARD user, fires all 200 jobs at once, and polls until each job is `COMPLETED` or `FAILED`.

```json
{
  "p50_wait_ms": 120.0,
  "p95_wait_ms": 840.0,
  "node_distribution": {"qpu-fast": 70, "qpu-large": 80, "qpu-flaky": 50},
  "dropped_jobs": 0,
  "cb_trip_count": 3,
  "retry_histogram": {"0": 170, "1": 24, "2": 6}
}
```

- `p50_wait_ms` / `p95_wait_ms` — time from submit until the job starts. p95 should stay under 5000 ms on this laptop cluster, and p50 is never above p95.
- `node_distribution` — jobs by assigned node. 8-qubit work can land on any node; 9–16 qubit work cannot use `qpu-fast`; 17–32 qubit work only fits `qpu-large`. Weights are 3, 1, and 2.
- `dropped_jobs` — jobs that timed out or never reached a terminal status. This must be 0.
- `cb_trip_count` — `failure_count` on `qpu:node:qpu-flaky:cb`. The 30% fault rate should push this above 0. `-1` means Redis could not be read.
- `retry_histogram` — how many jobs finished after each retry count.

API details are in [docs/openapi.yaml](docs/openapi.yaml). Copy-paste calls are in [docs/curl_examples.sh](docs/curl_examples.sh).

## Troubleshooting

- Port already in use: change `POSTGRES_PORT`, `8000`, or `8080`–`8082` in `docker-compose.yml`.
- Reset the database volume: `docker compose down -v`
- Install harness dependencies: `pip install -r benchmark/requirements.txt`
