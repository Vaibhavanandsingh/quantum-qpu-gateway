#!/usr/bin/env bash
# Sample calls against a local gateway. Replace the API keys after seeding users.
set -euo pipefail
API="${API_URL:-http://localhost:8000}"
ADMIN_KEY="${ADMIN_KEY:-qpu_admin_secret}"
RESEARCHER_KEY="${RESEARCHER_KEY:-qpu_researcher_secret}"
STANDARD_KEY="${STANDARD_KEY:-qpu_standard_secret}"

# 1. ADMIN job, high priority.
curl -sS -D - "$API/v1/jobs" \
  -H "Authorization: ApiKey $ADMIN_KEY" \
  -H "X-API-Key: $ADMIN_KEY" \
  -H "Idempotency-Key: bench-admin-95" \
  -H "Content-Type: application/json" \
  -d '{"payload":{"circuit":"mock","type":"gate_model"},"base_priority":95,"required_qubits":4,"shots":128,"estimated_duration_ms":500}'

# 2. RESEARCHER job.
curl -sS "$API/v1/jobs" \
  -H "Authorization: ApiKey $RESEARCHER_KEY" \
  -H "Idempotency-Key: bench-researcher-55" \
  -H "Content-Type: application/json" \
  -d '{"payload":{"circuit":"mock","type":"gate_model"},"base_priority":55,"required_qubits":8,"shots":256}'

# 3. STANDARD job.
curl -sS "$API/v1/jobs" \
  -H "Authorization: ApiKey $STANDARD_KEY" \
  -H "Idempotency-Key: bench-standard-15" \
  -H "Content-Type: application/json" \
  -d '{"payload":{"circuit":"mock","type":"gate_model"},"base_priority":15,"required_qubits":4,"shots":64}'

# 4. Poll status. Expect QUEUED, then RUNNING, then COMPLETED or FAILED.
JOB_ID="${JOB_ID:-00000000-0000-0000-0000-000000000000}"
curl -sS "$API/v1/jobs/$JOB_ID" -H "Authorization: ApiKey $ADMIN_KEY"

# 5. Delayed job. Initial status is DELAYED until scheduled_for.
curl -sS "$API/v1/jobs" \
  -H "Authorization: ApiKey $RESEARCHER_KEY" \
  -H "Idempotency-Key: bench-delayed" \
  -H "Content-Type: application/json" \
  -d '{"payload":{"circuit":"mock","type":"gate_model"},"base_priority":40,"scheduled_for":"2030-01-01T00:00:00Z"}'

# 6. 24-qubit job. Only qpu-large (32 qubits) can run it.
curl -sS "$API/v1/jobs" \
  -H "Authorization: ApiKey $ADMIN_KEY" \
  -H "Idempotency-Key: bench-wide" \
  -H "Content-Type: application/json" \
  -d '{"payload":{"circuit":"mock","type":"gate_model"},"required_qubits":24,"shots":32}'

# 7. Repeat the same Idempotency-Key. The gateway returns the original job_id.
curl -sS "$API/v1/jobs" \
  -H "Authorization: ApiKey $ADMIN_KEY" \
  -H "Idempotency-Key: bench-admin-95" \
  -H "Content-Type: application/json" \
  -d '{"payload":{"circuit":"mock","type":"gate_model"},"base_priority":95,"required_qubits":4,"shots":128,"estimated_duration_ms":500}'

# Error bodies
# 401 {"error":"Missing Authorization header","message":"Missing Authorization header","details":null}
# 403 {"error":"Insufficient role","message":"Access denied","details":null}
# 422 {"error":"validation_error","message":"base_priority must be between 1 and 100","details":{"field":"base_priority"}}
# 429 {"error":"quota_exceeded","message":"daily shot quota exceeded","details":{"quota":10000}}
# 503 {"error":"unavailable","message":"no eligible QPU nodes","details":null}
