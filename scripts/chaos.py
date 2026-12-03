"""Kill workers at random during a burst and verify every job still succeeds exactly once.

    LEASE_SECONDS=10 docker compose up -d --build
    python scripts/chaos.py --jobs 2000

M4's done-when (docs/05). While jobs are submitted and processed, the script
``docker kill``s (SIGKILL) a random running container of the ``--services``
(default: ``worker``) every ``--kill-every`` seconds and starts it again
``--down-seconds`` later. Killed workers lose whatever they held: a message read
but not claimed (crash matrix row 3), a job mid-handler (rows 4 and 13), an
outcome committed but not acked (row 5). The scheduler's lease and reclaim
sweeps must recover all of it. With ``--services worker,scheduler,api`` the API
also dies mid-request (rows 1 and 2; submissions are retried with the same
``Idempotency-Key``) and schedulers die mid-tick (rows 7 and 8).

Checks, straight from Postgres (``docker compose exec postgres psql``):

- every job ``SUCCEEDED``;
- exactly one ``succeeded`` attempt row per job, so nothing completed twice.

Lost attempts are expected and counted. A short ``LEASE_SECONDS`` makes
recovery quick; the default of 60 s works too, just slowly. Jobs are submitted
with ``max_attempts=10`` so a job unlucky enough to be killed repeatedly is not
dead-lettered. Exits 1 if any check fails. Standard library only.
"""

from __future__ import annotations

import argparse
import json
import random
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
# How long one submission keeps retrying: long enough to ride out the API being
# killed, restarted and killed again (Docker Desktop's port proxy accepts and then
# drops connections while the container is down).
SUBMIT_PATIENCE_SECONDS = 120.0


def compose(*args: str) -> str:
    done = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True, check=True
    )
    return done.stdout


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], capture_output=True, text=True, check=True)


def sql(query: str) -> list[list[str]]:
    out = compose(
        "exec", "-T", "postgres",
        "psql", "-U", "queueforge", "-d", "queueforge", "-At", "-F", "|", "-c", query,
    )  # fmt: skip
    return [line.split("|") for line in out.strip().splitlines() if line]


def post_job(base: str, body: dict[str, Any], key: str) -> str:
    """POST /jobs, retrying connection errors and 503s with the same key (safe by design)."""
    data = json.dumps(body).encode()
    deadline = time.monotonic() + SUBMIT_PATIENCE_SECONDS
    attempt = 0
    while True:
        attempt += 1
        out_of_time = time.monotonic() > deadline
        req = urllib.request.Request(f"{base}/jobs", data=data, method="POST")
        req.add_header("Content-Type", "application/json")
        req.add_header("Idempotency-Key", key)
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                job_id: str = json.load(response)["id"]
                return job_id
        except urllib.error.HTTPError as exc:
            if exc.code != 503 or out_of_time:
                raise RuntimeError(f"{key}: HTTP {exc.code} {exc.read().decode()}") from exc
        except OSError:
            if out_of_time:
                raise
        time.sleep(min(1.0, 0.2 * attempt))


class Chaos(threading.Thread):
    """Every ``interval`` s: SIGKILL a random container that has been up for at least
    ``min_uptime`` s, and start it again ``down`` s later from a timer, so slow docker
    commands never stretch the cadence. A process killed while still booting holds
    nothing, so killing it again tests nothing and only starves the run. At most
    ``max_down`` containers are down at once (default one: "any single process");
    if a restart is slow, the tick is skipped rather than taking down the fleet."""

    def __init__(
        self,
        containers: dict[str, str],
        interval: float,
        down: float,
        rng: random.Random,
        min_uptime: float = 5.0,
        max_down: int = 1,
    ) -> None:
        super().__init__(name="chaos", daemon=True)
        self.containers = list(containers)
        self.service_of = containers
        self.kills_by_service: Counter[str] = Counter()
        self.interval = interval
        self.down = down
        self.rng = rng
        self.min_uptime = min_uptime
        self.max_down = max_down
        self.skipped = 0
        self.done = threading.Event()
        self.kills = 0
        self.errors: list[str] = []
        self._lock = threading.Lock()
        self._down: set[str] = set()
        self._up_since: dict[str, float] = dict.fromkeys(containers, float("-inf"))
        self._restarts: list[threading.Thread] = []

    def run(self) -> None:
        next_kill = time.monotonic() + self.interval
        while not self.done.wait(max(0.0, next_kill - time.monotonic())):
            next_kill += self.interval
            now = time.monotonic()
            with self._lock:
                if len(self._down) >= self.max_down:
                    self.skipped += 1
                    continue
                up = [
                    c
                    for c in self.containers
                    if c not in self._down and now - self._up_since[c] >= self.min_uptime
                ]
            if not up:
                continue
            victim = self.rng.choice(up)
            try:
                docker("kill", victim)
            except subprocess.CalledProcessError as exc:
                self.errors.append(f"kill {victim[:12]}: {exc.stderr.strip()}")
                continue
            with self._lock:
                self._down.add(victim)
                self.kills += 1
                self.kills_by_service[self.service_of[victim]] += 1
            restart = threading.Thread(target=self._restart, args=(victim,), daemon=True)
            restart.start()
            self._restarts.append(restart)

    def _restart(self, container: str) -> None:
        time.sleep(self.down)
        try:
            docker("start", container)
        except subprocess.CalledProcessError as exc:
            self.errors.append(f"start {container[:12]}: {exc.stderr.strip()}")
        with self._lock:
            self._down.discard(container)
            self._up_since[container] = time.monotonic()

    def stop_and_heal(self) -> None:
        self.done.set()
        self.join(timeout=self.interval + 30)
        for restart in self._restarts:
            restart.join(timeout=self.down + 30)
        for container in self.containers:
            docker("start", container)  # no-op for running ones


def status_counts(run: str) -> dict[str, int]:
    rows = sql(
        f"SELECT status, count(*) FROM jobs WHERE payload->>'chaos_run' = '{run}' GROUP BY status"
    )
    return {status: int(count) for status, count in rows}


def verify(run: str) -> tuple[int, int, int, int, int]:
    """(jobs, succeeded jobs, jobs with exactly one succeeded attempt, lost attempts,
    jobs with a lost attempt)."""
    (row,) = sql(
        f"""
        WITH mine AS (SELECT id, status FROM jobs WHERE payload->>'chaos_run' = '{run}'),
        per_job AS (
            SELECT m.id, m.status,
                   count(a.id) FILTER (WHERE a.outcome = 'succeeded') AS succeeded,
                   count(a.id) FILTER (WHERE a.outcome = 'lost') AS lost
              FROM mine m LEFT JOIN job_attempts a ON a.job_id = m.id
             GROUP BY m.id, m.status)
        SELECT count(*),
               count(*) FILTER (WHERE status = 'SUCCEEDED'),
               count(*) FILTER (WHERE succeeded = 1),
               coalesce(sum(lost), 0),
               count(*) FILTER (WHERE lost > 0)
          FROM per_job
        """
    )
    total, succeeded, exactly_once, lost, jobs_with_lost = (int(v) for v in row)
    return total, succeeded, exactly_once, lost, jobs_with_lost


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--jobs", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--job-seconds", type=float, default=0.05, help="each job's sleep")
    parser.add_argument("--kill-every", type=float, default=2.0)
    parser.add_argument("--down-seconds", type=float, default=1.0)
    parser.add_argument(
        "--min-uptime", type=float, default=5.0, help="seconds a restarted container is spared"
    )
    parser.add_argument(
        "--max-down", type=int, default=1, help="most containers down at the same time"
    )
    parser.add_argument("--timeout", type=float, default=900.0, help="seconds to wait for all")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument(
        "--services", default="worker", help="comma-separated Compose services to kill"
    )
    args = parser.parse_args(argv)

    base = args.url.rstrip("/")
    run = secrets.token_hex(4)  # hex only: safe to put in the SQL above
    services = [name.strip() for name in args.services.split(",") if name.strip()]
    containers = {
        container: service
        for service in services
        for container in compose("ps", "-q", service).split()
    }
    if not compose("ps", "-q", "worker").split():
        print("no running worker containers; start the stack first", file=sys.stderr)
        return 1

    chaos = Chaos(
        containers,
        args.kill_every,
        args.down_seconds,
        random.Random(args.seed),
        min_uptime=args.min_uptime,
        max_down=args.max_down,
    )
    print(
        f"run {run}: {args.jobs} sleep({args.job_seconds}s) jobs; killing one of "
        f"{len(containers)} containers ({', '.join(services)}) every {args.kill_every}s"
    )
    started = time.perf_counter()
    chaos.start()
    try:
        body = {
            "job_type": "sleep",
            "payload": {"seconds": args.job_seconds, "chaos_run": run},
            "max_attempts": 10,
        }
        with ThreadPoolExecutor(args.concurrency) as pool:
            list(
                pool.map(
                    lambda i: post_job(base, body, f"chaos-{run}-{i}"),
                    range(args.jobs),
                )
            )
        print(f"submitted in {time.perf_counter() - started:.1f}s; {chaos.kills} kills so far")

        deadline = time.monotonic() + args.timeout
        last_report = 0.0
        while True:
            counts = status_counts(run)
            if (
                counts.get("SUCCEEDED", 0)
                + counts.get("FAILED", 0)
                + counts.get("DEAD_LETTERED", 0)
                >= args.jobs
                or time.monotonic() > deadline
            ):
                break
            if time.monotonic() - last_report > 5:
                print(f"  {time.perf_counter() - started:6.1f}s {counts} kills={chaos.kills}")
                last_report = time.monotonic()
            time.sleep(1)
    finally:
        chaos.stop_and_heal()

    elapsed = time.perf_counter() - started
    total, succeeded, exactly_once, lost, jobs_with_lost = verify(run)
    print(
        f"after {elapsed:.1f}s and {chaos.kills} kills "
        f"(one per {elapsed / max(chaos.kills, 1):.1f}s; {chaos.skipped} ticks skipped "
        "waiting for a restart): "
        f"{succeeded}/{total} SUCCEEDED, "
        f"{exactly_once} with exactly one succeeded attempt; {lost} lost attempts recovered "
        f"across {jobs_with_lost} jobs"
    )
    print("  kills by service: " + ", ".join(f"{k} {v}" for k, v in chaos.kills_by_service.items()))
    problems = []
    if total != args.jobs:
        problems.append(f"found {total} jobs for this run, submitted {args.jobs}")
    if succeeded != total:
        problems.append(f"{total - succeeded} jobs did not succeed: {status_counts(run)}")
    if exactly_once != total:
        problems.append(f"{total - exactly_once} jobs do not have exactly one succeeded attempt")
    problems.extend(f"docker: {error}" for error in chaos.errors)
    if problems:
        print("FAILED:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 1
    print("OK: every job succeeded exactly once despite the kills")
    return 0


if __name__ == "__main__":
    sys.exit(main())
