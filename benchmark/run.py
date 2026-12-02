import argparse
import asyncio
import json
import sys
from dataclasses import asdict

from benchmark.job_generator import generate_job_mix
from benchmark.metrics import assert_invariants, collect_metrics
from benchmark.runner import poll_until_terminal, run_benchmark
from benchmark.setup import seed_users


def _jsonable(report) -> dict:
    payload = asdict(report)
    payload["retry_histogram"] = {str(key): value for key, value in report.retry_histogram.items()}
    return payload


async def _main(args) -> int:
    api_keys = await seed_users(args.api_url)
    mix = generate_job_mix(args.jobs)
    submissions = await run_benchmark(args.api_url, mix, api_keys)
    records = await poll_until_terminal(submissions, timeout=args.timeout, api_base_url=args.api_url)
    report = collect_metrics(records)
    try:
        assert_invariants(report, args.jobs)
    except AssertionError as exc:
        print(exc)
        encoded = _jsonable(report)
        print(json.dumps(encoded, indent=2))
        args.output.write_text(json.dumps(encoded, indent=2))
        return 1
    encoded = _jsonable(report)
    text = json.dumps(encoded, indent=2)
    print(text)
    args.output.write_text(text)
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Fire a mixed QPU workload and report wait times.")
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--jobs", type=int, default=200)
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--output", default="benchmark_results.json")
    args = parser.parse_args()
    from pathlib import Path

    args.output = Path(args.output)
    sys.exit(asyncio.run(_main(args)))


if __name__ == "__main__":
    main()
