"""R5 (docs/04 section 4.7, docs/06 M1): concurrent submissions sharing one Idempotency-Key."""

from __future__ import annotations

import threading
from collections.abc import Iterator

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from queueforge.config import Settings
from queueforge.persistence.db import create_session_factory
from queueforge.queue.memory import InMemoryQueue
from queueforge.services.jobs import (
    IdempotencyKeyReusedError,
    SubmitJobCommand,
    SubmitResult,
    submit_job,
)

THREADS = 20


@pytest.fixture
def factory(live_services: Settings, clean_db: Engine) -> Iterator[sessionmaker[Session]]:
    # One connection per thread, opened up front, so all twenty really race.
    engine = create_engine(live_services.database_url, pool_size=THREADS, max_overflow=0)
    connections = [engine.connect() for _ in range(THREADS)]
    for conn in connections:
        conn.close()
    yield create_session_factory(engine)
    engine.dispose()


def _race(
    factory: sessionmaker[Session], commands: list[SubmitJobCommand]
) -> tuple[list[SubmitResult], list[Exception]]:
    barrier = threading.Barrier(len(commands))
    results: list[SubmitResult] = []
    errors: list[Exception] = []
    lock = threading.Lock()
    queue = InMemoryQueue()

    def worker(command: SubmitJobCommand) -> None:
        barrier.wait()
        with factory() as session:
            try:
                result = submit_job(session, queue, command, default_max_attempts=5)
            except Exception as exc:
                with lock:
                    errors.append(exc)
            else:
                with lock:
                    results.append(result)

    threads = [threading.Thread(target=worker, args=(c,)) for c in commands]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads), "a submitter hung"
    return results, errors


def _rows_with_key(engine: Engine, key: str) -> int:
    with engine.connect() as conn:
        count = conn.execute(
            text("SELECT count(*) FROM jobs WHERE idempotency_key = :k"), {"k": key}
        ).scalar_one()
    return int(count)


def test_twenty_identical_concurrent_submissions_create_exactly_one_job(
    factory: sessionmaker[Session], clean_db: Engine
) -> None:
    command = SubmitJobCommand(
        job_type="send_email",
        payload={"to": "a@example.com"},
        queue="default",
        idempotency_key="race-same",
    )
    results, errors = _race(factory, [command] * THREADS)

    assert errors == []
    assert len(results) == THREADS
    assert sum(result.created for result in results) == 1
    assert len({result.job.id for result in results}) == 1
    assert _rows_with_key(clean_db, "race-same") == 1


def test_concurrent_submissions_with_different_bodies_create_one_job_and_reject_the_rest(
    factory: sessionmaker[Session], clean_db: Engine
) -> None:
    def command(variant: str) -> SubmitJobCommand:
        return SubmitJobCommand(
            job_type="send_email",
            payload={"variant": variant},
            queue="default",
            idempotency_key="race-mixed",
        )

    commands = [command("a") if i % 2 else command("b") for i in range(THREADS)]
    results, errors = _race(factory, commands)

    assert _rows_with_key(clean_db, "race-mixed") == 1
    (winner_id,) = {result.job.id for result in results}
    winner_variant = results[0].job.payload["variant"]

    # Everyone who sent the winner's body got the job; everyone else was refused.
    assert len(results) == THREADS // 2
    assert all(result.job.payload["variant"] == winner_variant for result in results)
    assert sum(result.created for result in results) == 1
    assert len(errors) == THREADS // 2
    assert all(isinstance(error, IdempotencyKeyReusedError) for error in errors)
    assert all(error.existing_job_id == winner_id for error in errors)  # type: ignore[attr-defined]
