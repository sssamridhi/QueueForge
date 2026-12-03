"""Helpers for integration tests that drive workers and sweeps against live services."""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Sequence
from typing import Any

import redis
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from queueforge.domain.job import Job, JobAttempt, JobStatus
from queueforge.domain.retry import BackoffPolicy
from queueforge.persistence import repositories
from queueforge.queue.protocol import GROUP, stream_key
from queueforge.services.jobs import SubmitJobCommand, submit_job
from queueforge.worker.loop import Worker

# Reconnect backoff for tests: outages are retried in milliseconds.
FAST = BackoffPolicy(base_seconds=0.01, cap_seconds=0.05)
# Retry backoff for tests: 50 to 100 ms after the first failure, capped at 200 ms.
FAST_RETRY = BackoffPolicy(base_seconds=0.1, cap_seconds=0.2)
LEASE_SECONDS = 30


def submit(
    factory: sessionmaker[Session],
    queue: Any,
    job_type: str = "echo",
    *,
    max_attempts: int | None = None,
    **payload: Any,
) -> Job:
    command = SubmitJobCommand(
        job_type=job_type, payload=payload, queue="default", max_attempts=max_attempts
    )
    with factory() as session:
        return submit_job(session, queue, command, default_max_attempts=5).job


def load(factory: sessionmaker[Session], job_id: uuid.UUID) -> tuple[Job, list[JobAttempt]]:
    with factory() as session, session.begin():
        job = repositories.get_job(session, job_id)
        assert job is not None
        return job, repositories.list_attempts(session, job_id)


def worker_row(factory: sessionmaker[Session], worker_id: str) -> dict[str, Any]:
    with factory() as session:
        row = session.execute(
            text("SELECT * FROM workers WHERE id = :id"), {"id": worker_id}
        ).mappings()
        return dict(row.one())


def pending(client: redis.Redis, queue: str = "default") -> int:
    return int(client.xpending(stream_key(queue), GROUP)["pending"])


def stream_length(client: redis.Redis, queue: str = "default") -> int:
    return int(client.xlen(stream_key(queue)))


def names(logs: list[dict[str, Any]]) -> list[str]:
    return [entry["event"] for entry in logs]


def wait_for(condition: Callable[[], bool], timeout: float, interval: float = 0.05) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        time.sleep(interval)


def run_until_stopped(worker: Worker) -> None:
    while not worker.stop.is_set():
        worker.run_once()


def count_status(engine: Engine, status: JobStatus, ids: Sequence[uuid.UUID] | None = None) -> int:
    sql = "SELECT count(*) FROM jobs WHERE status = CAST(:status AS job_status)"
    params: dict[str, Any] = {"status": status.value}
    if ids is not None:
        sql += " AND id = ANY(:ids)"
        params["ids"] = list(ids)
    with engine.connect() as conn:
        return int(conn.execute(text(sql), params).scalar_one())


def insert_jobs(
    engine: Engine,
    count: int,
    *,
    status: JobStatus,
    attempts: int = 0,
    age_seconds: float = 0.0,
    scheduled_in_seconds: float | None = None,
    job_type: str = "echo",
) -> list[uuid.UUID]:
    """Insert jobs directly in a given state, as a crash or an earlier milestone's
    code would have left them. ``age_seconds`` backdates ``created_at`` and
    ``updated_at`` (the trigger only fires on UPDATE)."""
    with engine.begin() as conn:
        rows = conn.execute(
            text(
                """
                INSERT INTO jobs (id, job_type, queue, status, payload, attempts,
                                  scheduled_at, created_at, updated_at)
                SELECT gen_random_uuid(), :job_type, 'default', CAST(:status AS job_status),
                       jsonb_build_object('n', n), :attempts,
                       now() + make_interval(secs => CAST(:scheduled_in AS double precision)),
                       now() - make_interval(secs => CAST(:age AS double precision)),
                       now() - make_interval(secs => CAST(:age AS double precision))
                  FROM generate_series(1, :count) AS n
                RETURNING id
                """
            ),
            {
                "job_type": job_type,
                "status": status.value,
                "attempts": attempts,
                "scheduled_in": scheduled_in_seconds,
                "age": age_seconds,
                "count": count,
            },
        )
        return [row.id for row in rows]


def lock_waiters(engine: Engine) -> int:
    """Sessions in the test database waiting on a row lock right now."""
    with engine.connect() as conn:
        return int(
            conn.execute(
                text(
                    "SELECT count(*) FROM pg_stat_activity"
                    " WHERE wait_event_type = 'Lock' AND datname = current_database()"
                )
            ).scalar_one()
        )


def expire_lease_now(engine: Engine, job_id: uuid.UUID) -> None:
    """Backdate a running job's lease, as if its worker had stopped extending it."""
    with engine.begin() as conn:
        updated = conn.execute(
            text(
                "UPDATE jobs SET lease_expires_at = now() - interval '1 second'"
                " WHERE id = :id AND status = 'RUNNING'"
            ),
            {"id": job_id},
        ).rowcount
    assert updated == 1


def make_retry_due(engine: Engine, job_id: uuid.UUID) -> None:
    with engine.begin() as conn:
        updated = conn.execute(
            text(
                "UPDATE jobs SET scheduled_at = now() - interval '1 second'"
                " WHERE id = :id AND status = 'RETRYING'"
            ),
            {"id": job_id},
        ).rowcount
    assert updated == 1
