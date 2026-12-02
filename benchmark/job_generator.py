import math
import random

from benchmark.models import JobSpec

_ROLES = ("ADMIN", "RESEARCHER", "STANDARD")
_BUCKETS = ((1, 8), (9, 16), (17, 32))


def generate_job_mix(n: int) -> list[JobSpec]:
    """Build a reproducible mixed-priority workload of exactly `n` jobs."""
    if n < 1:
        return []
    random.seed(42)
    per_bucket = math.ceil(n * 0.20)
    counts = [per_bucket, per_bucket, per_bucket]
    remaining = n - sum(counts)
    if remaining < 0:
        counts = [n // 3, n // 3, n - 2 * (n // 3)]
        remaining = 0
    cursor = 0
    while remaining > 0:
        counts[cursor % 3] += 1
        remaining -= 1
        cursor += 1

    qubits: list[int] = []
    for (low, high), count in zip(_BUCKETS, counts, strict=True):
        qubits.extend(random.randint(low, high) for _ in range(count))
    random.shuffle(qubits)

    high_n = min(10, n)
    low_n = min(10, n - high_n)
    priorities = [random.randint(90, 100) for _ in range(high_n)]
    priorities.extend(random.randint(1, 10) for _ in range(low_n))
    priorities.extend(random.randint(11, 89) for _ in range(n - high_n - low_n))
    random.shuffle(priorities)

    short = min(20, n)
    shots = [random.randint(1, 99) for _ in range(short)]
    shots.extend(random.randint(100, 8192) for _ in range(n - short))
    random.shuffle(shots)

    return [
        JobSpec(
            user_role=_ROLES[index % 3],
            base_priority=priorities[index],
            required_qubits=qubits[index],
            shots=shots[index],
            estimated_duration_ms=500,
            payload={"circuit": "mock", "type": "gate_model"},
        )
        for index in range(n)
    ]
