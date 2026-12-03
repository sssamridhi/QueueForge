"""Show retries with backoff and the dead-letter queue on a running stack.

    python scripts/retry_demo.py

Submits two jobs to a stack started with ``docker compose up -d --build``:

- ``flaky`` that fails twice, then succeeds: expect ``SUCCEEDED`` on attempt 3,
  with the gaps between attempts growing (1 to 2 s, then 2 to 4 s by default);
- ``fail`` (retryable) with ``max_attempts=2``: expect ``DEAD_LETTERED`` and an
  entry in ``GET /dead-letters``.

Prints each job's attempt timeline and exits 1 if either expectation fails.
Standard library only.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from typing import Any

TERMINAL = {"SUCCEEDED", "FAILED", "DEAD_LETTERED"}


def call(url: str, body: Any = None) -> Any:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method="POST" if data else "GET")
    request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"{url}: HTTP {exc.code} {exc.read().decode()}") from exc


def wait_terminal(base: str, job_id: str, timeout: float) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        job: dict[str, Any] = call(f"{base}/jobs/{job_id}")
        if job["status"] in TERMINAL or time.monotonic() > deadline:
            return job
        time.sleep(0.5)


def parse_time(value: str) -> datetime:
    # Python 3.10's fromisoformat does not accept a trailing "Z".
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def timeline(job: dict[str, Any]) -> list[str]:
    lines = []
    previous_end: datetime | None = None
    for attempt in job["attempt_history"]:
        started = parse_time(attempt["started_at"])
        gap = ""
        if previous_end is not None:
            gap = f"  (+{(started - previous_end).total_seconds():.2f}s backoff)"
        error = attempt["error"]["message"] if attempt["error"] else ""
        number, outcome = attempt["attempt_number"], attempt["outcome"]
        lines.append(f"    attempt {number}: {outcome:<9}{gap} {error}")
        if attempt["finished_at"]:
            previous_end = parse_time(attempt["finished_at"])
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--timeout", type=float, default=90.0)
    args = parser.parse_args(argv)
    base = args.url.rstrip("/")

    flaky = call(f"{base}/jobs", {"job_type": "flaky", "payload": {"fail_times": 2}})
    doomed = call(
        f"{base}/jobs",
        {
            "job_type": "fail",
            "payload": {"retryable": True, "message": "downstream keeps timing out"},
            "max_attempts": 2,
        },
    )
    print(f"submitted flaky {flaky['id']} and doomed {doomed['id']}; waiting...")

    problems = []
    flaky = wait_terminal(base, flaky["id"], args.timeout)
    print(f"flaky: {flaky['status']} after {flaky['attempts']} attempts")
    print("\n".join(timeline(flaky)))
    if (flaky["status"], flaky["attempts"]) != ("SUCCEEDED", 3):
        problems.append(f"flaky: expected SUCCEEDED on attempt 3, got {flaky['status']}")

    doomed = wait_terminal(base, doomed["id"], args.timeout)
    print(f"doomed: {doomed['status']} after {doomed['attempts']} attempts")
    print("\n".join(timeline(doomed)))
    if doomed["status"] != "DEAD_LETTERED":
        problems.append(f"doomed: expected DEAD_LETTERED, got {doomed['status']}")

    entries = call(f"{base}/dead-letters?job_type=fail&limit=200")["items"]
    entry = next((e for e in entries if e["job_id"] == doomed["id"]), None)
    if entry is None:
        problems.append("doomed job is missing from GET /dead-letters")
    else:
        print(
            f"dead letter #{entry['id']}: {entry['reason']}, final error: "
            f"{entry['final_error']['message']}"
        )

    if problems:
        print("FAILED:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 1
    print("OK: retried with backoff, then dead-lettered")
    return 0


if __name__ == "__main__":
    sys.exit(main())
