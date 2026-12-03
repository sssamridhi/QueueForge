"""Retries with backoff, dead-lettering and ``GET /dead-letters`` (docs/04 sections 4.3 to 4.5)."""

from __future__ import annotations

import uuid
from collections import Counter
from collections.abc import Callable, Iterator

import pytest
import redis
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from tests.support.flow import insert_jobs, load, stream_length, submit, wait_for

from queueforge.api.app import create_app
from queueforge.config import Settings
from queueforge.domain.job import JobStatus
from queueforge.domain.scheduling import Sweep
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.services.sweeps import SqlSweepStore, run_sweep
from queueforge.worker.loop import Worker


def drive_until(
    condition: Callable[[], bool],
    worker: Worker,
    sweeps: SqlSweepStore,
    rq: RedisStreamsQueue,
    timeout: float = 15.0,
) -> None:
    """Alternate worker reads and retry sweeps, as the two processes would."""

    def step() -> bool:
        worker.run_once()
        run_sweep(sweeps, rq, Sweep.RETRY, batch_size=100, max_batches=1)
        return condition()

    wait_for(step, timeout, interval=0.01)


def test_a_flaky_job_is_retried_with_backoff_until_it_succeeds(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    clean_db: Engine,
) -> None:
    worker = make_worker("w1")
    created = submit(factory, rq, job_type="flaky", fail_times=2)

    drive_until(
        lambda: load(factory, created.id)[0].status is JobStatus.SUCCEEDED,
        worker,
        make_sweep_store(),
        rq,
    )

    job, attempts = load(factory, created.id)
    assert job.attempts == 3
    assert job.result == {"succeeded_on_attempt": 3}
    assert [a.outcome.value for a in attempts] == ["failed", "failed", "succeeded"]
    assert [a.error["message"] for a in attempts[:2] if a.error] == [
        "planned failure 1",
        "planned failure 2",
    ]
    # The backoff is visible in the database's own timestamps: with the test policy
    # (base 0.1 s) attempt n+1 cannot start before raw(n)/2 has passed.
    with clean_db.connect() as conn:
        gaps = [
            float(gap)
            for gap in conn.execute(
                text(
                    "SELECT extract(epoch FROM b.started_at - a.finished_at) FROM job_attempts a"
                    " JOIN job_attempts b ON b.job_id = a.job_id"
                    " AND b.attempt_number = a.attempt_number + 1"
                    " WHERE a.job_id = :id ORDER BY a.attempt_number"
                ),
                {"id": created.id},
            ).scalars()
        ]
    # raw(1) = 0.1 s and raw(2) = 0.2 s, so the floors are 0.05 s and 0.1 s.
    assert len(gaps) == 2
    assert gaps[0] >= 0.05
    assert gaps[1] >= 0.1


def test_a_job_that_keeps_failing_is_dead_lettered_after_max_attempts(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    runs: Counter[uuid.UUID],
    clean_db: Engine,
) -> None:
    worker = make_worker("w1")
    created = submit(factory, rq, job_type="boom", max_attempts=5)

    drive_until(
        lambda: load(factory, created.id)[0].status is JobStatus.DEAD_LETTERED,
        worker,
        make_sweep_store(),
        rq,
    )

    job, attempts = load(factory, created.id)
    assert runs[created.id] == 5
    assert job.attempts == 5
    assert job.finished_at is not None
    assert [a.attempt_number for a in attempts] == [1, 2, 3, 4, 5]
    assert {a.outcome.value for a in attempts} == {"failed"}
    with clean_db.connect() as conn:
        (entry,) = conn.execute(text("SELECT * FROM dead_letters")).mappings()
    # Invariant 7: exactly one active dead-letter row, carrying the final error.
    assert entry["job_id"] == created.id
    assert (entry["reason"], entry["attempts"], entry["replayed_at"]) == (
        "max_attempts_exceeded",
        5,
        None,
    )
    assert entry["final_error"] == job.last_error
    assert job.last_error is not None
    assert job.last_error["attempt"] == 5


def test_a_non_retryable_error_is_never_retried_or_dead_lettered(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    runs: Counter[uuid.UUID],
    clean_db: Engine,
) -> None:
    worker = make_worker("w1")
    created = submit(factory, rq, job_type="bad_input", max_attempts=5)

    worker.run_once()
    result = run_sweep(make_sweep_store(), rq, Sweep.RETRY, batch_size=100, max_batches=1)

    job, attempts = load(factory, created.id)
    assert (job.status, job.attempts, len(attempts), runs[created.id]) == (
        JobStatus.FAILED,
        1,
        1,
        1,
    )
    assert result.found == 0
    with clean_db.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM dead_letters")).scalar_one() == 0


def test_the_retry_sweep_waits_for_scheduled_at(
    clean_db: Engine,
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    later = insert_jobs(
        clean_db, 3, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=3600
    )
    due = insert_jobs(clean_db, 2, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=-1)

    result = run_sweep(make_sweep_store(), rq, Sweep.RETRY, batch_size=100, max_batches=1)

    assert (result.found, result.published, result.requeued) == (2, 2, 2)
    assert stream_length(clean_redis) == 2
    with clean_db.connect() as conn:
        statuses = dict(conn.execute(text("SELECT id, status::text FROM jobs")).tuples().all())
    assert {statuses[i] for i in later} == {"RETRYING"}
    assert {statuses[i] for i in due} == {"QUEUED"}


# --- GET /dead-letters -------------------------------------------------------------------


@pytest.fixture
def dead_lettered(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
) -> list[uuid.UUID]:
    """Three jobs dead-lettered on their only attempt, oldest first."""
    worker = make_worker("w1")
    ids = []
    for _ in range(3):
        created = submit(factory, rq, job_type="boom", max_attempts=1)
        worker.run_once()
        assert load(factory, created.id)[0].status is JobStatus.DEAD_LETTERED
        ids.append(created.id)
    return ids


@pytest.fixture
def http(live_services: Settings, clean_db: Engine) -> Iterator[TestClient]:
    with TestClient(create_app(live_services)) as client:
        yield client


def test_dead_letters_are_listed_newest_first_with_their_final_error(
    dead_lettered: list[uuid.UUID], http: TestClient
) -> None:
    response = http.get("/dead-letters")

    assert response.status_code == 200
    body = response.json()
    assert [item["job_id"] for item in body["items"]] == [str(i) for i in reversed(dead_lettered)]
    first = body["items"][0]
    assert (first["reason"], first["attempts"], first["job_type"], first["queue"]) == (
        "max_attempts_exceeded",
        1,
        "boom",
        "default",
    )
    assert first["final_error"]["type"] == "RuntimeError"
    assert body["next_cursor"] is None


def test_dead_letters_paginate_with_a_cursor(
    dead_lettered: list[uuid.UUID], http: TestClient
) -> None:
    first = http.get("/dead-letters", params={"limit": 2}).json()
    second = http.get("/dead-letters", params={"limit": 2, "cursor": first["next_cursor"]}).json()

    seen = [item["job_id"] for item in first["items"] + second["items"]]
    assert seen == [str(i) for i in reversed(dead_lettered)]
    assert second["next_cursor"] is None


def test_dead_letters_filter_and_hide_replayed_entries(
    dead_lettered: list[uuid.UUID], http: TestClient, clean_db: Engine
) -> None:
    with clean_db.begin() as conn:
        conn.execute(
            text("UPDATE dead_letters SET replayed_at = now() WHERE job_id = :id"),
            {"id": dead_lettered[0]},
        )

    assert len(http.get("/dead-letters").json()["items"]) == 2
    assert http.get("/dead-letters", params={"job_type": "other"}).json()["items"] == []
    assert len(http.get("/dead-letters", params={"queue": "default"}).json()["items"]) == 2


@pytest.mark.parametrize(
    "cursor", ["not-a-cursor", "eyJjIjoiMjAyNi0wMS0wMVQwMDowMDowMCIsImkiOiIxIn0"]
)
def test_a_bad_dead_letter_cursor_is_a_400(http: TestClient, cursor: str) -> None:
    response = http.get("/dead-letters", params={"cursor": cursor})
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_cursor"
