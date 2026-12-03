"""Health probes: check each dependency and combine into one status.

Postgres is the durability boundary: without it the API cannot accept jobs, so
the service is ``down`` (HTTP 503). Without Redis the API can still persist
jobs as PENDING for the scheduler to enqueue later, so the service is only
``degraded`` (HTTP 200) and load balancers keep routing to it.

Probes run concurrently under one deadline. Socket timeouts alone are not
enough: when a dependency's hostname stops resolving (a stopped container, a
DNS outage), the blocking ``getaddrinfo`` call ignores them and can take five
seconds or more per dependency. A probe that misses the deadline is reported
as failed; its thread finishes in the background and its result is discarded.
"""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, wait
from time import perf_counter
from typing import Literal

import redis
from pydantic import BaseModel
from sqlalchemy.engine import Engine

from queueforge import __version__
from queueforge.persistence import db
from queueforge.queue import redis_client

OverallStatus = Literal["ok", "degraded", "down"]

_MAX_ERROR_CHARS = 300


class ComponentStatus(BaseModel):
    ok: bool
    latency_ms: float | None = None
    error: str | None = None


class HealthReport(BaseModel):
    status: OverallStatus
    version: str
    postgres: ComponentStatus
    redis: ComponentStatus

    @property
    def http_status(self) -> int:
        return 503 if self.status == "down" else 200


def probe(check: Callable[[], None]) -> ComponentStatus:
    """Run one liveness check, timing it and converting any exception into a report."""
    started = perf_counter()
    try:
        check()
    except Exception as exc:  # any failure at all means "not healthy"
        message = f"{type(exc).__name__}: {exc}"
        return ComponentStatus(ok=False, error=message[:_MAX_ERROR_CHARS])
    return ComponentStatus(ok=True, latency_ms=round((perf_counter() - started) * 1000, 2))


def run_probes(
    checks: dict[str, Callable[[], None]], timeout_seconds: float
) -> dict[str, ComponentStatus]:
    """Run every check concurrently; any check still running at the deadline is a failure.

    A fresh executor per call keeps a hung probe from one request from delaying
    the probes of the next. Abandoned threads end on their own once the client's
    own timeouts fire.
    """
    executor = ThreadPoolExecutor(max_workers=len(checks), thread_name_prefix="health-probe")
    try:
        futures = {name: executor.submit(probe, check) for name, check in checks.items()}
        done, _ = wait(futures.values(), timeout=timeout_seconds)
        return {
            name: future.result()
            if future in done
            else ComponentStatus(
                ok=False, error=f"TimeoutError: no answer within {timeout_seconds:g}s"
            )
            for name, future in futures.items()
        }
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def overall(postgres: ComponentStatus, redis_status: ComponentStatus) -> OverallStatus:
    if not postgres.ok:
        return "down"
    if not redis_status.ok:
        return "degraded"
    return "ok"


def build_report(engine: Engine, client: redis.Redis, timeout_seconds: float) -> HealthReport:
    results = run_probes(
        {
            "postgres": lambda: db.ping(engine),
            "redis": lambda: redis_client.ping(client),
        },
        timeout_seconds,
    )
    return HealthReport(
        status=overall(results["postgres"], results["redis"]),
        version=__version__,
        postgres=results["postgres"],
        redis=results["redis"],
    )
