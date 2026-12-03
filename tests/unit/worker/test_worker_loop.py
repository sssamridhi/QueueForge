"""The worker loop against in-memory fakes: ordering, fencing, and every retry rule."""

from __future__ import annotations

import random
import threading
import uuid
from typing import Any

import pytest
from structlog.testing import capture_logs
from tests.support.fakes import FakeStore, JournalQueue

from queueforge import events
from queueforge.domain.errors import NonRetryableError
from queueforge.domain.job import JobStatus
from queueforge.domain.retry import BackoffPolicy
from queueforge.worker.context import JobContext
from queueforge.worker.loop import Worker, WorkerConfig, make_worker_id
from queueforge.worker.registry import HandlerRegistry

FAST = BackoffPolicy(base_seconds=0.001, cap_seconds=0.002)


class FakeClock:
    """monotonic() and sleep() that only move when sleep is called."""

    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def journal() -> list[str]:
    return []


@pytest.fixture
def store(journal: list[str]) -> FakeStore:
    return FakeStore(journal)


@pytest.fixture
def queue(journal: list[str]) -> JournalQueue:
    return JournalQueue(journal)


@pytest.fixture
def calls() -> list[JobContext]:
    return []


@pytest.fixture
def registry(calls: list[JobContext]) -> HandlerRegistry:
    registry = HandlerRegistry()

    @registry.handler("echo")
    def echo(payload: dict[str, Any], ctx: JobContext) -> Any:
        calls.append(ctx)
        return payload

    @registry.handler("boom")
    def boom(payload: dict[str, Any], ctx: JobContext) -> Any:
        calls.append(ctx)
        raise RuntimeError("downstream timed out")

    @registry.handler("bad_input")
    def bad_input(payload: dict[str, Any], ctx: JobContext) -> Any:
        raise NonRetryableError("missing recipient")

    @registry.handler("returns_object")
    def returns_object(payload: dict[str, Any], ctx: JobContext) -> Any:
        return object()

    @registry.handler("returns_nan")
    def returns_nan(payload: dict[str, Any], ctx: JobContext) -> Any:
        return {"x": float("nan")}

    return registry


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def worker(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry, clock: FakeClock
) -> Worker:
    queue.ensure_groups(["default"])
    return Worker(
        WorkerConfig(worker_id="w-test", queues=["default"], block_ms=0, lease_seconds=5),
        queue=queue,
        store=store,
        registry=registry,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        backoff=FAST,
    )


def submit(store: FakeStore, queue: JournalQueue, **job: Any) -> uuid.UUID:
    created = store.add(**job)
    queue.publish(created.queue, created.id, created.attempts + 1)
    return created.id


def names(logs: list[dict[str, Any]]) -> list[str]:
    return [entry["event"] for entry in logs]


# --- the happy path and its ordering ---------------------------------------------


def test_success_is_recorded_before_the_ack(
    worker: Worker, store: FakeStore, queue: JournalQueue, journal: list[str]
) -> None:
    job_id = submit(store, queue, payload={"to": "a@example.com"})

    with capture_logs() as logs:
        assert worker.run_once() == 1

    assert journal == ["claim", "complete", "ack"]
    job = store.jobs[job_id]
    assert job.status is JobStatus.SUCCEEDED
    assert job.result == {"to": "a@example.com"}
    assert queue.pending("default") == {}
    assert names(logs) == [events.JOB_CLAIMED, events.JOB_SUCCEEDED]


def test_handler_receives_the_attempt_context(
    worker: Worker, store: FakeStore, queue: JournalQueue, calls: list[JobContext]
) -> None:
    job_id = submit(store, queue, max_attempts=7)
    worker.run_once()
    (ctx,) = calls
    assert (ctx.job_id, ctx.attempt, ctx.max_attempts) == (job_id, 1, 7)
    assert (ctx.job_type, ctx.queue, ctx.worker_id) == ("echo", "default", "w-test")
    assert not ctx.lease_lost.is_set()


def test_a_message_for_a_pending_job_is_claimable(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    """Crash matrix row 2: the API published but died before marking QUEUED."""
    job_id = submit(store, queue, status=JobStatus.PENDING)
    worker.run_once()
    assert store.jobs[job_id].status is JobStatus.SUCCEEDED


# --- failures ----------------------------------------------------------------------


def test_an_ordinary_exception_schedules_a_retry_with_backoff(
    worker: Worker, store: FakeStore, queue: JournalQueue, journal: list[str]
) -> None:
    """Unknown exceptions are retryable (docs/04 section 4.1)."""
    job_id = submit(store, queue, job_type="boom")

    with capture_logs() as logs:
        worker.run_once()

    assert journal == ["claim", "fail", "ack"]
    job = store.jobs[job_id]
    assert job.status is JobStatus.RETRYING
    assert job.scheduled_at is not None
    assert job.finished_at is None
    error = job.last_error
    assert error is not None
    assert error["type"] == "RuntimeError"
    assert error["message"] == "downstream timed out"
    assert error["attempt"] == 1
    assert "Traceback" in error["traceback"]
    assert names(logs) == [events.JOB_CLAIMED, events.JOB_RETRY_SCHEDULED]
    # First failure with the default policy: raw 2 s, so 1 to 2 s with equal jitter.
    assert 1.0 <= logs[1]["retry_in_s"] <= 2.0
    assert store.dead_letters == []


def test_the_last_allowed_attempt_dead_letters_the_job(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    job = store.add(job_type="boom", attempts=4, max_attempts=5)
    queue.publish("default", job.id, 5)

    with capture_logs() as logs:
        worker.run_once()

    dead = store.jobs[job.id]
    assert (dead.status, dead.attempts) == (JobStatus.DEAD_LETTERED, 5)
    assert dead.finished_at is not None
    assert store.dead_letters == [(job.id, "max_attempts_exceeded")]
    assert names(logs)[-1] == events.JOB_DEAD_LETTERED
    assert logs[-1]["log_level"] == "error"
    assert logs[-1]["reason"] == "max_attempts_exceeded"


def test_a_non_retryable_error_fails_at_once_with_attempts_left(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    job_id = submit(store, queue, job_type="bad_input", max_attempts=5)

    with capture_logs() as logs:
        worker.run_once()

    assert store.jobs[job_id].status is JobStatus.FAILED
    assert store.dead_letters == []
    assert names(logs)[-1] == events.JOB_FAILED


def test_the_retry_delay_follows_the_configured_policy(
    store: FakeStore, queue: JournalQueue, registry: HandlerRegistry
) -> None:
    queue.ensure_groups(["default"])
    worker = Worker(
        WorkerConfig(
            worker_id="w-policy",
            queues=["default"],
            block_ms=0,
            retry_policy=BackoffPolicy(base_seconds=10, cap_seconds=15),
        ),
        queue=queue,
        store=store,
        registry=registry,
        backoff=FAST,
        rng=random.Random(7),
    )
    job = store.add(job_type="boom", attempts=2, max_attempts=9)
    queue.publish("default", job.id, 3)

    with capture_logs() as logs:
        worker.run_once()

    # Third failure: raw = min(15, 10 * 2**2) = 15, so the delay is 7.5 to 15 s.
    assert 7.5 <= logs[-1]["retry_in_s"] <= 15


@pytest.mark.parametrize(
    ("job_type", "error_type", "fragment"),
    [
        ("no_such_handler", "UnknownJobTypeError", "no_such_handler"),
        ("bad_input", "NonRetryableError", "missing recipient"),
        ("returns_object", "NonRetryableError", "not JSON-serialisable"),
        ("returns_nan", "NonRetryableError", "not JSON-serialisable"),
    ],
)
def test_bad_handlers_and_results_fail_the_job(
    worker: Worker,
    store: FakeStore,
    queue: JournalQueue,
    job_type: str,
    error_type: str,
    fragment: str,
) -> None:
    job_id = submit(store, queue, job_type=job_type)
    worker.run_once()
    job = store.jobs[job_id]
    assert job.status is JobStatus.FAILED
    assert job.last_error is not None
    assert job.last_error["type"] == error_type
    assert fragment in job.last_error["message"]


# --- fencing: R2, R3 and the lost lease ----------------------------------------------


def test_duplicate_delivery_is_acked_without_running_the_handler(
    worker: Worker, store: FakeStore, queue: JournalQueue, calls: list[JobContext]
) -> None:
    """R2: another worker holds attempt 1 right now."""
    job = store.add(status=JobStatus.RUNNING, attempts=1, locked_by="other-worker")
    queue.publish("default", job.id, 1)

    with capture_logs() as logs:
        worker.run_once()

    assert calls == []
    assert store.jobs[job.id].status is JobStatus.RUNNING
    assert queue.pending("default") == {}
    assert names(logs) == [events.JOB_DUPLICATE_DELIVERY]


@pytest.mark.parametrize(
    ("status", "attempts", "message_attempt"),
    [
        (JobStatus.SUCCEEDED, 1, 1),  # finished, then the old message came back
        (JobStatus.QUEUED, 1, 1),  # R3: attempt 2 is queued, attempt 1's message is stale
        (JobStatus.RETRYING, 1, 1),
        (JobStatus.FAILED, 1, 1),
    ],
)
def test_stale_delivery_is_acked_without_running_the_handler(
    worker: Worker,
    store: FakeStore,
    queue: JournalQueue,
    calls: list[JobContext],
    status: JobStatus,
    attempts: int,
    message_attempt: int,
) -> None:
    job = store.add(status=status, attempts=attempts)
    queue.publish("default", job.id, message_attempt)

    with capture_logs() as logs:
        worker.run_once()

    assert calls == []
    assert store.jobs[job.id].status is status
    assert queue.pending("default") == {}
    assert names(logs) == [events.JOB_STALE_DELIVERY]
    assert logs[0]["current_status"] == status.value


def test_message_for_a_purged_job_is_logged_and_acked(worker: Worker, queue: JournalQueue) -> None:
    """R16: `queueforge purge` deleted the job; a late copy of its message arrives."""
    queue.publish("default", uuid.uuid4(), 1)
    with capture_logs() as logs:
        worker.run_once()
    assert names(logs) == [events.JOB_MISSING]
    assert logs[0]["log_level"] == "warning"
    assert queue.pending("default") == {}


def test_lost_lease_discards_the_result_but_still_acks(
    worker: Worker, store: FakeStore, queue: JournalQueue, journal: list[str]
) -> None:
    store.lose_lease = True
    submit(store, queue)

    with capture_logs() as logs:
        worker.run_once()

    assert journal == ["claim", "complete", "ack"]
    assert names(logs) == [events.JOB_CLAIMED, events.JOB_LEASE_LOST]


# --- outages -----------------------------------------------------------------------


def test_claim_is_retried_on_the_same_message_while_the_database_is_down(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    store.claim_outages = 3
    job_id = submit(store, queue)

    with capture_logs() as logs:
        worker.run_once()

    assert store.jobs[job_id].status is JobStatus.SUCCEEDED
    assert names(logs).count(events.DB_RETRY) == 3
    assert queue.pending("default") == {}


def test_stop_during_a_database_outage_leaves_the_message_pending(
    worker: Worker, store: FakeStore, queue: JournalQueue, calls: list[JobContext]
) -> None:
    store.claim_outages = 1_000
    submit(store, queue)
    (message,) = queue.read(["default"], "w-test", 0)
    worker.stop.set()

    worker.process(message)

    assert calls == []
    assert message.message_id in queue.pending("default")


def test_outcome_write_is_retried_until_it_succeeds(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    store.record_outages = 2
    job_id = submit(store, queue)
    worker.run_once()
    assert store.jobs[job_id].status is JobStatus.SUCCEEDED
    assert queue.pending("default") == {}


def test_outcome_write_is_abandoned_after_one_lease_interval_and_not_acked(
    worker: Worker, store: FakeStore, queue: JournalQueue, clock: FakeClock
) -> None:
    store.record_outages = 1_000_000
    job_id = submit(store, queue)

    with capture_logs() as logs:
        worker.run_once()

    assert clock.now >= worker.config.lease_seconds
    assert store.jobs[job_id].status is JobStatus.RUNNING  # the lease sweep (M4) takes over
    assert len(queue.pending("default")) == 1
    assert names(logs)[-1] == events.JOB_OUTCOME_ABANDONED


def test_failed_acks_are_retried_then_given_up_harmlessly(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    queue.ack_outages = 10
    job_id = submit(store, queue)

    with capture_logs() as logs:
        worker.run_once()

    assert store.jobs[job_id].status is JobStatus.SUCCEEDED
    assert names(logs)[-1] == events.QUEUE_ACK_FAILED


def test_read_outage_backs_off_and_recovers(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    queue.unavailable = True
    with capture_logs() as logs:
        assert worker.run_once() == 0
    assert names(logs) == [events.REDIS_RECONNECT]
    assert logs[0]["failures"] == 1

    queue.unavailable = False
    job_id = submit(store, queue)
    assert worker.run_once() == 1
    assert store.jobs[job_id].status is JobStatus.SUCCEEDED


# --- stopping (R11) and the lifecycle -------------------------------------------------


def test_a_stopped_worker_does_not_read(
    worker: Worker, store: FakeStore, queue: JournalQueue
) -> None:
    submit(store, queue)
    worker.stop.set()
    assert worker.run_once() == 0
    assert queue.backlog("default") == 1


def test_run_registers_processes_and_deregisters(
    worker: Worker, store: FakeStore, queue: JournalQueue, journal: list[str]
) -> None:
    job_id = submit(store, queue)
    original_complete = store.complete

    def complete_then_stop(*args: Any, **kwargs: Any) -> bool:
        done = original_complete(*args, **kwargs)
        worker.stop.set()
        return done

    store.complete = complete_then_stop  # type: ignore[method-assign]
    thread = threading.Thread(target=worker.run)
    thread.start()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert journal == ["register", "claim", "complete", "ack", "draining", "deregister"]
    assert store.jobs[job_id].status is JobStatus.SUCCEEDED
    assert store.workers["w-test"] == "dead"


def test_start_retries_until_the_database_is_reachable(worker: Worker, store: FakeStore) -> None:
    store.register_outages = 2
    with capture_logs() as logs:
        assert worker.start() is True
    assert names(logs) == [
        events.WORKER_START_RETRY,
        events.WORKER_START_RETRY,
        events.WORKER_STARTED,
    ]


def test_start_gives_up_when_stopped(worker: Worker, store: FakeStore) -> None:
    store.register_outages = 1_000
    worker.stop.set()
    assert worker.start() is False


def test_worker_ids_are_unique_per_process_start() -> None:
    first = make_worker_id(hostname="host", pid=42)
    second = make_worker_id(hostname="host", pid=42)
    assert first.startswith("host-42-")
    assert first != second
    assert len(make_worker_id(hostname="h" * 500, pid=1)) <= 128


def test_a_worker_needs_a_queue(store: FakeStore, queue: JournalQueue) -> None:
    with pytest.raises(ValueError, match="queue"):
        Worker(
            WorkerConfig(worker_id="w", queues=[]),
            queue=queue,
            store=store,
            registry=HandlerRegistry(),
        )
