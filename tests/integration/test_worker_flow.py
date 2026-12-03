"""Workers against real Postgres and Redis: the claim protocol and its races.

Each test names the race (docs/04 section 4.8) or crash-matrix row (section 4.7)
it exercises.
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from typing import Any

import pytest
import redis
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from structlog.testing import capture_logs

from queueforge import events
from queueforge.domain.job import Job, JobAttempt, JobStatus, NewJob
from queueforge.domain.retry import BackoffPolicy
from queueforge.persistence import repositories
from queueforge.persistence.db import create_session_factory
from queueforge.queue.protocol import GROUP, Message, stream_key
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.services.execution import SqlJobStore
from queueforge.services.jobs import SubmitJobCommand, submit_job
from queueforge.worker.context import JobContext
from queueforge.worker.loop import Worker, WorkerConfig
from queueforge.worker.registry import HandlerRegistry

FAST = BackoffPolicy(base_seconds=0.01, cap_seconds=0.05)
LEASE_SECONDS = 30


@pytest.fixture
def factory(clean_db: Engine) -> sessionmaker[Session]:
    return create_session_factory(clean_db)


@pytest.fixture
def rq(clean_redis: redis.Redis) -> RedisStreamsQueue:
    return RedisStreamsQueue(clean_redis)


@pytest.fixture
def store(factory: sessionmaker[Session]) -> SqlJobStore:
    return SqlJobStore(factory, lease_seconds=LEASE_SECONDS)


@pytest.fixture
def runs() -> Counter[uuid.UUID]:
    """How many times a handler ran for each job: the thing R2 must keep at one."""
    return Counter()


@pytest.fixture
def registry(runs: Counter[uuid.UUID]) -> HandlerRegistry:
    registry = HandlerRegistry()
    lock = threading.Lock()

    def count(ctx: JobContext) -> None:
        with lock:
            runs[ctx.job_id] += 1

    @registry.handler("echo")
    def echo(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        return payload

    @registry.handler("slow_echo")
    def slow_echo(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        time.sleep(0.02)
        return payload

    @registry.handler("boom")
    def boom(payload: dict[str, Any], ctx: JobContext) -> Any:
        count(ctx)
        raise RuntimeError("downstream timed out")

    return registry


@pytest.fixture
def make_worker(
    rq: RedisStreamsQueue, store: SqlJobStore, registry: HandlerRegistry
) -> Iterator[Callable[..., Worker]]:
    started: list[Worker] = []

    def make(name: str = "w1", *, start: bool = True) -> Worker:
        worker = Worker(
            WorkerConfig(
                worker_id=f"{name}-{uuid.uuid4().hex[:6]}",
                queues=["default"],
                block_ms=50,
                lease_seconds=LEASE_SECONDS,
            ),
            queue=rq,
            store=store,
            registry=registry,
            backoff=FAST,
        )
        if start:
            assert worker.start()
        started.append(worker)
        return worker

    yield make
    for worker in started:
        worker.stop.set()


def submit(
    factory: sessionmaker[Session], queue: Any, job_type: str = "echo", **payload: Any
) -> Job:
    command = SubmitJobCommand(job_type=job_type, payload=payload, queue="default")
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


def pending(client: redis.Redis) -> int:
    return int(client.xpending(stream_key("default"), GROUP)["pending"])


def names(logs: list[dict[str, Any]]) -> list[str]:
    return [entry["event"] for entry in logs]


# --- the happy path and plain failures ---------------------------------------------


def test_a_submitted_job_runs_to_succeeded(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[[str], Worker],
) -> None:
    worker = make_worker("w1")
    created = submit(factory, rq, to="a@example.com")
    assert created.status is JobStatus.QUEUED

    assert worker.run_once() == 1

    job, attempts = load(factory, created.id)
    assert job.status is JobStatus.SUCCEEDED
    assert job.attempts == 1
    assert job.result == {"to": "a@example.com"}
    assert job.last_error is None
    assert job.started_at is not None
    assert job.finished_at is not None
    assert (job.locked_by, job.locked_at, job.lease_expires_at) == (None, None, None)
    (attempt,) = attempts
    assert (attempt.attempt_number, attempt.worker_id) == (1, worker.config.worker_id)
    assert attempt.outcome.value == "succeeded"
    assert attempt.finished_at is not None
    row = worker_row(factory, worker.config.worker_id)
    assert (row["succeeded_count"], row["failed_count"], row["current_job_id"]) == (1, 0, None)
    assert pending(clean_redis) == 0


def test_the_claim_sets_a_lease_measured_by_the_database_clock(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, store: SqlJobStore
) -> None:
    created = submit(factory, rq)
    claim = store.claim(created.id, attempt=1, worker_id="w-lease")
    assert claim.job is not None
    with factory() as session:
        lease_ok = session.execute(
            text(
                "SELECT lease_expires_at BETWEEN now() + make_interval(secs => :lo)"
                " AND now() + make_interval(secs => :hi) FROM jobs WHERE id = :id"
            ),
            {"id": created.id, "lo": LEASE_SECONDS - 5, "hi": LEASE_SECONDS},
        ).scalar_one()
    assert lease_ok


def test_a_handler_exception_fails_the_job_with_its_error(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[[str], Worker],
) -> None:
    worker = make_worker("w1")
    created = submit(factory, rq, job_type="boom")

    worker.run_once()

    job, (attempt,) = load(factory, created.id)
    assert job.status is JobStatus.FAILED
    assert job.last_error is not None
    assert job.last_error["type"] == "RuntimeError"
    assert job.last_error["attempt"] == 1
    assert job.result is None
    assert attempt.outcome.value == "failed"
    assert attempt.error == job.last_error
    row = worker_row(factory, worker.config.worker_id)
    assert (row["succeeded_count"], row["failed_count"]) == (0, 1)
    assert pending(clean_redis) == 0


def test_an_unknown_job_type_fails_without_retrying(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, make_worker: Callable[[str], Worker]
) -> None:
    worker = make_worker("w1")
    created = submit(factory, rq, job_type="no_such_handler")
    worker.run_once()
    job, _ = load(factory, created.id)
    assert job.status is JobStatus.FAILED
    assert job.last_error is not None
    assert job.last_error["type"] == "UnknownJobTypeError"


# --- R2: duplicate delivery ------------------------------------------------------------


def test_a_redelivered_message_after_success_is_rejected(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[[str], Worker],
    runs: Counter[uuid.UUID],
) -> None:
    """R2, sequential: the same attempt's message arrives twice."""
    first, second = make_worker("w1"), make_worker("w2")
    created = submit(factory, rq)
    rq.publish("default", created.id, 1)  # the duplicate

    first.run_once()
    with capture_logs() as logs:
        second.run_once()

    assert runs[created.id] == 1
    assert names(logs) == [events.JOB_STALE_DELIVERY]
    job, attempts = load(factory, created.id)
    assert job.status is JobStatus.SUCCEEDED
    assert len(attempts) == 1
    assert pending(clean_redis) == 0


def test_a_duplicate_of_a_running_attempt_is_rejected(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    make_worker: Callable[[str], Worker],
    runs: Counter[uuid.UUID],
) -> None:
    """R2, overlapping: another worker holds attempt 1 when the copy arrives."""
    created = submit(factory, rq)
    holder = store.claim(created.id, attempt=1, worker_id="holder")
    assert holder.job is not None
    worker = make_worker("w2")

    with capture_logs() as logs:
        worker.run_once()

    assert runs[created.id] == 0
    assert names(logs) == [events.JOB_DUPLICATE_DELIVERY]
    job, _ = load(factory, created.id)
    assert (job.status, job.locked_by) == (JobStatus.RUNNING, "holder")


def test_concurrent_workers_run_each_job_exactly_once(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[[str], Worker],
    runs: Counter[uuid.UUID],
) -> None:
    """R2 under load: every message is published twice and four workers race for them.

    The claim is a single conditional UPDATE, so Postgres serialises competing
    claims on a row lock and the loser re-checks the WHERE clause and matches
    nothing.
    """
    workers = [make_worker(f"w{i}") for i in range(4)]
    jobs = [submit(factory, rq, job_type="slow_echo", n=i) for i in range(40)]
    for job in jobs:
        rq.publish("default", job.id, 1)

    threads = [threading.Thread(target=_run_until_stopped, args=(w,)) for w in workers]
    for thread in threads:
        thread.start()
    try:
        _wait_for(lambda: _all_finished(factory, jobs) and pending(clean_redis) == 0, 30)
    finally:
        for worker in workers:
            worker.stop.set()
        for thread in threads:
            thread.join(timeout=10)

    assert all(runs[job.id] == 1 for job in jobs), runs
    with factory() as session:
        counts = session.execute(
            text("SELECT count(*), count(DISTINCT job_id) FROM job_attempts")
        ).one()
        succeeded = session.execute(text("SELECT sum(succeeded_count) FROM workers")).scalar_one()
    assert tuple(counts) == (40, 40)
    assert succeeded == 40
    assert clean_redis.xlen(stream_key("default")) == 80


def _run_until_stopped(worker: Worker) -> None:
    while not worker.stop.is_set():
        worker.run_once()


def _all_finished(factory: sessionmaker[Session], jobs: Sequence[Job]) -> bool:
    with factory() as session:
        done = session.execute(
            text("SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED' AND id = ANY(:ids)"),
            {"ids": [job.id for job in jobs]},
        ).scalar_one()
    return bool(done == len(jobs))


def _wait_for(condition: Callable[[], bool], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        time.sleep(0.05)


# --- R3: stale delivery ------------------------------------------------------------------


def test_a_message_from_an_earlier_attempt_cannot_claim_a_later_one(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[[str], Worker],
    runs: Counter[uuid.UUID],
) -> None:
    """R3: attempt 1 failed and attempt 2 is queued; attempt 1's message turns up late."""
    created = submit(factory, rq)
    worker = make_worker("w1")
    # Consume the original message so only the ones below are in play.
    (original,) = rq.read(["default"], "drain", 50)
    rq.ack(original)
    with factory() as session, session.begin():
        # What M3's retry path leaves behind: one attempt used, the next one queued.
        session.execute(
            text("UPDATE jobs SET status = 'QUEUED', attempts = 1 WHERE id = :id AND attempts = 0"),
            {"id": created.id},
        )
    rq.publish("default", created.id, 1)  # stale
    rq.publish("default", created.id, 2)  # current

    with capture_logs() as logs:
        worker.run_once()
        worker.run_once()

    assert names(logs)[0] == events.JOB_STALE_DELIVERY
    assert runs[created.id] == 1
    job, (attempt,) = load(factory, created.id)
    assert (job.status, job.attempts) == (JobStatus.SUCCEEDED, 2)
    assert attempt.attempt_number == 2


# --- R13: the outcome write is fenced ------------------------------------------------------


def test_an_outcome_from_a_worker_that_lost_its_lease_is_discarded(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, store: SqlJobStore
) -> None:
    """R13: the lease sweep (M4) reclaimed the job and another worker holds attempt 2."""
    created = submit(factory, rq)
    claim = store.claim(created.id, attempt=1, worker_id="slow")
    assert claim.job is not None
    with factory() as session, session.begin():
        session.execute(
            text(
                "UPDATE jobs SET attempts = 2, locked_by = 'fast'"
                " WHERE id = :id AND status = 'RUNNING' AND locked_by = 'slow'"
            ),
            {"id": created.id},
        )

    assert store.complete(claim.job, worker_id="slow", result={"late": True}) is False
    assert store.fail(claim.job, worker_id="slow", error={"type": "X"}) is False

    job, _ = load(factory, created.id)
    assert (job.status, job.locked_by, job.result) == (JobStatus.RUNNING, "fast", None)


# --- R1 and crash-matrix row 2: the worker is faster than the API ------------------------


class RacingQueue:
    """Delivers and processes each message the moment it is published, before the
    publisher's next statement: the worst-case interleaving for R1."""

    def __init__(self, inner: RedisStreamsQueue) -> None:
        self.inner = inner
        self.worker: Worker | None = None

    def ensure_groups(self, queues: Sequence[str]) -> None:
        self.inner.ensure_groups(queues)

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        message_id = self.inner.publish(queue, job_id, attempt)
        assert self.worker is not None
        assert self.worker.run_once() == 1
        return message_id

    def read(self, queues: Sequence[str], consumer: str, block_ms: int) -> list[Message]:
        return self.inner.read(queues, consumer, block_ms)

    def ack(self, message: Message) -> None:
        self.inner.ack(message)


def test_a_job_finished_before_the_api_marks_it_queued_is_not_regressed(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[[str], Worker],
) -> None:
    """R1: the worker claims from PENDING and finishes; mark_queued must match nothing."""
    racing = RacingQueue(rq)
    racing.worker = make_worker("w1")

    with capture_logs() as logs:
        returned = submit(factory, racing)

    job, attempts = load(factory, returned.id)
    assert job.status is JobStatus.SUCCEEDED
    assert returned.status is JobStatus.SUCCEEDED  # the API reports the truth, too
    assert len(attempts) == 1
    enqueued = [entry for entry in logs if entry["event"] == events.JOB_ENQUEUED]
    assert enqueued[0]["marked_queued"] is False


def test_a_pending_job_with_a_message_is_claimed(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, make_worker: Callable[[str], Worker]
) -> None:
    """Crash matrix row 2: published, then the API died before marking QUEUED."""
    worker = make_worker("w1")
    with factory() as session, session.begin():
        job, _ = repositories.insert_job(session, NewJob(job_type="echo", payload={"x": 1}))
    assert job.status is JobStatus.PENDING
    rq.publish("default", job.id, 1)

    worker.run_once()

    finished, _ = load(factory, job.id)
    assert finished.status is JobStatus.SUCCEEDED


# --- Redis losing its state, and the worker lifecycle -------------------------------------


def test_the_worker_recovers_when_redis_loses_its_groups(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[[str], Worker],
) -> None:
    worker = make_worker("w1")
    clean_redis.flushdb()  # Redis restarted without persistence
    created = submit(factory, rq)

    worker.run_once()

    job, _ = load(factory, created.id)
    assert job.status is JobStatus.SUCCEEDED


def test_run_registers_then_deregisters_on_stop(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, make_worker: Callable[..., Worker]
) -> None:
    worker = make_worker("w1", start=False)
    created = submit(factory, rq)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        _wait_for(lambda: load(factory, created.id)[0].status is JobStatus.SUCCEEDED, 10)
    finally:
        worker.stop.set()
        thread.join(timeout=10)

    assert not thread.is_alive()
    row = worker_row(factory, worker.config.worker_id)
    assert row["status"] == "dead"
    assert row["stopped_at"] is not None
    assert row["queues"] == ["default"]


def test_registration_is_idempotent_and_revives_the_row(
    factory: sessionmaker[Session], store: SqlJobStore
) -> None:
    """Worker.start retries registration; a retry after a lost commit ack must not fail."""
    store.register_worker("w-same", hostname="h", pid=1, queues=["default"])
    store.mark_worker_stopped("w-same")
    store.register_worker("w-same", hostname="h", pid=2, queues=["default", "emails"])

    row = worker_row(factory, "w-same")
    assert (row["status"], row["stopped_at"], row["pid"]) == ("alive", None, 2)
    assert row["queues"] == ["default", "emails"]
