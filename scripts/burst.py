"""Submit a burst of jobs over HTTP and verify every one ran exactly once.

    python scripts/burst.py --jobs 1000 --concurrency 32

Run it against a stack started with ``docker compose up -d --build``. Each job
gets an idempotency key; every tenth is submitted twice to exercise the replay
path under load. The script then polls until every job is terminal and checks:

- every job SUCCEEDED, on attempt 1, with exactly one attempt row;
- its result equals its payload (the ``echo`` handler);
- every replay returned 200 with the original job id.

It prints throughput and how the work spread across workers, and exits 1 if
anything is off. Standard library only, so it runs anywhere Python 3.10+ does.
"""

from __future__ import annotations

import argparse
import json
import secrets
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

TERMINAL = {"SUCCEEDED", "FAILED", "DEAD_LETTERED"}


def request(
    url: str, *, method: str = "GET", body: Any = None, headers: dict[str, str] | None = None
) -> tuple[int, Any]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    for name, value in (headers or {}).items():
        req.add_header(name, value)
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, json.load(exc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--timeout", type=float, default=180.0, help="seconds to wait for all")
    args = parser.parse_args(argv)

    run = secrets.token_hex(4)
    base = args.url.rstrip("/")

    def submit(i: int) -> tuple[int, str, dict[str, Any]]:
        payload = {"n": i, "run": run}
        status, body = request(
            f"{base}/jobs",
            method="POST",
            body={"job_type": "echo", "payload": payload},
            headers={"Idempotency-Key": f"burst-{run}-{i}"},
        )
        if status != 202:
            raise RuntimeError(f"job {i}: expected 202, got {status}: {body}")
        return i, body["id"], payload

    def replay(item: tuple[int, str, dict[str, Any]]) -> str | None:
        i, job_id, payload = item
        status, body = request(
            f"{base}/jobs",
            method="POST",
            body={"job_type": "echo", "payload": payload},
            headers={"Idempotency-Key": f"burst-{run}-{i}"},
        )
        if status != 200 or body["id"] != job_id:
            return f"replay of job {i}: got {status} with id {body.get('id')}, want 200 {job_id}"
        return None

    print(f"run {run}: submitting {args.jobs} jobs to {base} ({args.concurrency} at a time)")
    started = time.perf_counter()
    with ThreadPoolExecutor(args.concurrency) as pool:
        submitted = list(pool.map(submit, range(args.jobs)))
        submit_seconds = time.perf_counter() - started
        problems = [p for p in pool.map(replay, submitted[::10]) if p]
    print(
        f"submitted in {submit_seconds:.1f}s ({args.jobs / submit_seconds:.0f} jobs/s); "
        f"{len(submitted[::10])} replays checked"
    )

    expected = {job_id: payload for _, job_id, payload in submitted}
    finished: dict[str, dict[str, Any]] = {}
    deadline = time.monotonic() + args.timeout
    with ThreadPoolExecutor(args.concurrency) as pool:
        while len(finished) < len(expected) and time.monotonic() < deadline:
            waiting = [job_id for job_id in expected if job_id not in finished]
            for status, job in pool.map(lambda j: request(f"{base}/jobs/{j}"), waiting):
                if status == 200 and job["status"] in TERMINAL:
                    finished[job["id"]] = job
            if len(finished) < len(expected):
                time.sleep(0.5)
    drained_seconds = time.perf_counter() - started

    if len(finished) < len(expected):
        problems.append(f"{len(expected) - len(finished)} jobs not terminal after {args.timeout}s")
    workers: Counter[str] = Counter()
    for job_id, job in finished.items():
        history = job["attempt_history"]
        if job["status"] != "SUCCEEDED":
            problems.append(f"{job_id}: {job['status']} {job['last_error']}")
        elif job["attempts"] != 1 or len(history) != 1:
            problems.append(f"{job_id}: attempts={job['attempts']} history={len(history)}")
        elif job["result"] != expected[job_id]:
            problems.append(f"{job_id}: result {job['result']} != payload {expected[job_id]}")
        for attempt in history:
            workers[attempt["worker_id"]] += 1

    print(
        f"all terminal after {drained_seconds:.1f}s "
        f"({len(finished) / drained_seconds:.0f} jobs/s end to end)"
    )
    for worker_id, count in workers.most_common():
        print(f"  {worker_id}: {count} jobs")
    if problems:
        print(f"FAILED: {len(problems)} problems", file=sys.stderr)
        for problem in problems[:20]:
            print(f"  {problem}", file=sys.stderr)
        return 1
    print(f"OK: {len(expected)} jobs, each succeeded exactly once")
    return 0


if __name__ == "__main__":
    sys.exit(main())
