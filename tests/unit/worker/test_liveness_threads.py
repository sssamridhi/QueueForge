"""Heartbeat, lease keeper, drain and signal handling against in-memory fakes (docs/06 M4)."""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest
import structlog
from structlog.testing import capture_logs
from tests.support.fakes import FakeStore, JournalQueue

from queueforge import events
from queueforge.domain.job import JobStatus
from queueforge.domain.retry import BackoffPolicy
from queueforge.queue.protocol import Message
from queueforge.worker.context import JobContext
from queueforge.worker.heartbeat import HeartbeatThread, LeaseKeeper
from queueforge.worker.loop import Worker, WorkerConfig
from queueforge.worker.main import make_stop_handler
from queueforge.worker.registry import HandlerRegistry

FAST = BackoffPolicy(base_seconds=0.001, cap_seconds=0.002)
TICK = 0.005  # extension and heartbeat interval in these tests

log = structlog.get_logger("test")


def wait_for(condition: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met in time"
        time.sleep(0.002)


@pytest.fixture
def journal() -> list[str]:
    return []


@pytest.fixture
def store(journal: list[str]) -> FakeStore:
    return FakeStore(journal)


@pytest.fixture
def queue(journal: list[str]) -> JournalQueue:
    queue = JournalQueue(journal)
    queue.ensure_groups(["default"])
    return queue


@pytest.fixture
def release() -> threading.Event:
    return threading.Event()


@pytest.fixture
def seen() -> list[JobContext]:
    return []


@pytest.fixture
def registry(release: threading.Event, seen: list[JobContext]) -> HandlerRegistry:
    registry = HandlerRegistry()

    @registry.handler("echo")
    def echo(payload: dict[str, Any], ctx: JobContext) -> Any:
        return payload

    @registry.handler("until_released")
    def until_released(payload: dict[str, Any], ctx: JobContext) -> Any:
        seen.append(ctx)
        release.wait(timeout=5)
        return {"lease_lost": ctx.lease_lost.is_set()}

    @registry.handler("until_lease_lost")
    def until_lease_lost(payload: dict[str, Any], ctx: JobContext) -> Any:
        seen.append(ctx)
        return {"noticed": ctx.lease_lost.wait(timeout=5)}

    return registry


def make_worker(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry, **config: Any
) -> Worker:
    settings: dict[str, Any] = {
        "worker_id": "w-test",
        "queues": ["default"],
        "block_ms": 0,
        "lease_seconds": 5,
        "heartbeat_seconds": TICK,
        "lease_extend_seconds": TICK,
    }
    settings.update(config)
    return Worker(
        WorkerConfig(**settings), queue=queue, store=store, registry=registry, backoff=FAST
    )


def submit(store: FakeStore, queue: JournalQueue, job_type: str = "echo") -> Any:
    job = store.add(job_type=job_type)
    queue.publish("default", job.id, 1)
    return job


def running_job(store: FakeStore) -> Any:
    return store.add(status=JobStatus.RUNNING, attempts=1, locked_by="w-test")


# --- the lease keeper ------------------------------------------------------------------


def test_the_keeper_extends_while_the_block_runs(store: FakeStore) -> None:
    job = running_job(store)
    lost = threading.Event()

    with LeaseKeeper(store, job, "w-test", interval=TICK, lost=lost, log=log) as keeper:
        wait_for(lambda: keeper.extensions >= 3)

    assert not lost.is_set()


def test_no_extension_runs_after_the_keeper_is_stopped(store: FakeStore) -> None:
    """R7: leaving the block joins the thread, so nothing can follow the outcome write."""
    job = running_job(store)
    with LeaseKeeper(store, job, "w-test", interval=TICK, lost=threading.Event(), log=log):
        wait_for(lambda: store.extensions >= 1)
    after_stop = store.extensions

    time.sleep(TICK * 10)

    assert store.extensions == after_stop


def test_a_refused_extension_sets_lease_lost_and_ends_the_keeper(store: FakeStore) -> None:
    """R8: another worker owns the job now; the fence refuses the extension."""
    job = running_job(store)
    lost = threading.Event()
    store.lose_lease = True

    with (
        capture_logs() as logs,
        LeaseKeeper(store, job, "w-test", interval=TICK, lost=lost, log=log),
    ):
        assert lost.wait(timeout=5)
        time.sleep(TICK * 5)

    assert store.extensions == 1  # stopped after the first refusal
    assert [e["event"] for e in logs] == [events.JOB_LEASE_LOST]


def test_a_database_outage_is_not_a_lost_lease(store: FakeStore) -> None:
    job = running_job(store)
    lost = threading.Event()
    store.extend_outages = 2

    with (
        capture_logs() as logs,
        LeaseKeeper(store, job, "w-test", interval=TICK, lost=lost, log=log) as keeper,
    ):
        wait_for(lambda: keeper.extensions >= 1)

    assert not lost.is_set()
    retries = [e for e in logs if e["event"] == events.DB_RETRY]
    assert [e["step"] for e in retries] == ["extend_lease", "extend_lease"]


# --- the heartbeat ---------------------------------------------------------------------


def test_heartbeats_repeat_until_stopped(store: FakeStore) -> None:
    store.workers["w-test"] = "alive"
    heartbeat = HeartbeatThread(store, "w-test", interval=TICK, log=log)

    heartbeat.start()
    wait_for(lambda: store.heartbeats >= 3)
    heartbeat.stop()
    stopped_at = store.heartbeats
    time.sleep(TICK * 10)

    assert store.heartbeats == stopped_at


def test_a_worker_marked_dead_revives_itself(store: FakeStore) -> None:
    """R12: the dead-worker sweep only describes workers; a live one takes its row back."""
    store.workers["w-test"] = "dead"
    heartbeat = HeartbeatThread(store, "w-test", interval=60, log=log)

    with capture_logs() as logs:
        heartbeat.beat()

    assert store.workers["w-test"] == "alive"
    assert [e["event"] for e in logs] == [events.WORKER_REVIVED]


def test_a_missing_worker_row_is_registered_again(store: FakeStore) -> None:
    calls: list[str] = []
    heartbeat = HeartbeatThread(
        store, "w-test", interval=60, log=log, on_missing=lambda: calls.append("register")
    )

    with capture_logs() as logs:
        heartbeat.beat()

    assert calls == ["register"]
    assert [e["event"] for e in logs] == [events.WORKER_ROW_MISSING]


def test_a_heartbeat_outage_is_logged_and_skipped(store: FakeStore) -> None:
    store.workers["w-test"] = "alive"
    store.heartbeat_outages = 1
    heartbeat = HeartbeatThread(store, "w-test", interval=60, log=log)

    with capture_logs() as logs:
        heartbeat.beat()
        heartbeat.beat()

    assert [e["event"] for e in logs] == [events.DB_RETRY, events.WORKER_HEARTBEAT]


def test_the_liveness_file_is_touched_after_every_beat_even_during_an_outage(
    store: FakeStore,
) -> None:
    """docs/06 M5: the health check asks whether the thread runs, not whether the
    database answers, so an outage must not stop the touches."""
    store.workers["w-test"] = "alive"
    store.heartbeat_outages = 3
    touches: list[int] = []
    heartbeat = HeartbeatThread(
        store, "w-test", interval=TICK, log=log, on_beat=lambda: touches.append(store.heartbeats)
    )

    heartbeat.start()
    wait_for(lambda: len(touches) >= 5)
    heartbeat.stop()

    assert store.heartbeats >= 2  # the outage ended and beats went through


def test_the_worker_touches_its_liveness_file_at_start_and_on_every_beat(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry, tmp_path: Path
) -> None:
    alive = tmp_path / "alive"
    worker = make_worker(queue, store, registry, liveness_file=str(alive))

    assert worker.start()
    assert alive.exists()  # at start, before the first beat
    os.utime(alive, (time.time() - 100, time.time() - 100))
    wait_for(lambda: time.time() - alive.stat().st_mtime < 50)
    worker.shutdown()


# --- the worker loop with liveness -------------------------------------------------------


def test_the_handler_sees_lease_lost_and_its_result_is_discarded(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry, seen: list[JobContext]
) -> None:
    worker = make_worker(queue, store, registry)
    job = submit(store, queue, "until_lease_lost")

    def lose_it() -> None:
        wait_for(lambda: bool(seen))
        store.lose_lease = True

    thread = threading.Thread(target=lose_it)
    thread.start()
    with capture_logs() as logs:
        worker.run_once()
    thread.join()

    assert seen[0].lease_lost.is_set()
    assert store.jobs[job.id].status is JobStatus.RUNNING  # never recorded by this worker
    lost = [e for e in logs if e["event"] == events.JOB_LEASE_LOST]
    assert [e.get("step") for e in lost] == ["extend_lease", None]  # keeper, then outcome
    assert queue.pending("default") == {}  # acked all the same


def test_a_long_handler_keeps_its_lease_and_succeeds(
    queue: JournalQueue,
    store: FakeStore,
    registry: HandlerRegistry,
    release: threading.Event,
) -> None:
    worker = make_worker(queue, store, registry)
    job = submit(store, queue, "until_released")

    thread = threading.Thread(target=worker.run_once)
    thread.start()
    wait_for(lambda: store.extensions >= 3)
    release.set()
    thread.join(timeout=5)

    assert store.jobs[job.id].status is JobStatus.SUCCEEDED
    assert store.jobs[job.id].result == {"lease_lost": False}


def test_drain_order_and_consumer_removal(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry, journal: list[str]
) -> None:
    worker = make_worker(queue, store, registry)
    submit(store, queue)

    with capture_logs() as logs:
        assert worker.start()
        assert worker._heartbeat is not None
        worker.run_once()
        worker.stop.set()
        worker.shutdown()

    assert journal == ["register", "claim", "complete", "ack", "draining", "deregister"]
    assert not worker._heartbeat._thread.is_alive()
    assert "w-test" not in [c.name for c in queue.consumers("default")]
    seen = [e["event"] for e in logs]
    assert seen.index(events.WORKER_DRAINING) < seen.index(events.WORKER_STOPPED)


def test_drain_keeps_a_consumer_that_still_has_pending_entries(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry
) -> None:
    """DELCONSUMER would discard the entry; the reclaim sweep needs it (crash row 12)."""
    worker = make_worker(queue, store, registry)
    submit(store, queue)
    queue.read(["default"], "w-test", 0)  # delivered to this consumer, never acked
    assert worker.start()

    with capture_logs() as logs:
        worker.shutdown()

    assert [c.pending for c in queue.consumers("default") if c.name == "w-test"] == [1]
    kept = [e for e in logs if e["event"] == events.WORKER_CONSUMER_KEPT]
    assert kept
    assert kept[0]["pending"] == 1


def test_drain_steps_survive_outages(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry, journal: list[str]
) -> None:
    worker = make_worker(queue, store, registry)
    assert worker.start()
    queue.unavailable = True

    with capture_logs() as logs:
        worker.shutdown()

    assert journal[-2:] == ["draining", "deregister"]
    assert events.WORKER_CONSUMER_REMOVE_FAILED in [e["event"] for e in logs]


class StopDuringRead(JournalQueue):
    """Sets the stop flag while a read is in flight, after it took a message (R11)."""

    def __init__(self, journal: list[str], stop: threading.Event) -> None:
        super().__init__(journal)
        self.stop = stop

    def read(self, queues: Sequence[str], consumer: str, block_ms: int) -> list[Message]:
        messages = super().read(queues, consumer, block_ms)
        self.stop.set()
        return messages


def test_a_message_read_as_stop_arrives_is_still_processed(
    store: FakeStore, registry: HandlerRegistry, journal: list[str]
) -> None:
    """R11: the stop flag is checked before reading, never after."""
    stop = threading.Event()
    queue = StopDuringRead(journal, stop)
    queue.ensure_groups(["default"])
    worker = Worker(
        WorkerConfig(worker_id="w-test", queues=["default"], block_ms=0),
        queue=queue,
        store=store,
        registry=registry,
        stop=stop,
        backoff=FAST,
    )
    job = submit(store, queue)

    worker.run()

    assert store.jobs[job.id].status is JobStatus.SUCCEEDED
    assert journal == ["register", "claim", "complete", "ack", "draining", "deregister"]


def test_starting_twice_keeps_one_heartbeat(
    queue: JournalQueue, store: FakeStore, registry: HandlerRegistry
) -> None:
    worker = make_worker(queue, store, registry)
    assert worker.start()
    first = worker._heartbeat
    assert worker.start()

    assert worker._heartbeat is first
    worker.shutdown()
    assert first is not None
    assert not first._thread.is_alive()


def test_extension_interval_defaults_to_a_third_of_the_lease() -> None:
    assert WorkerConfig(worker_id="w", queues=["q"], lease_seconds=60).extend_every == 20
    custom = WorkerConfig(worker_id="w", queues=["q"], lease_extend_seconds=1.5)
    assert custom.extend_every == 1.5


# --- signals -----------------------------------------------------------------------------


def test_first_signal_drains_and_second_exits_at_once() -> None:
    import signal

    stop = threading.Event()
    exits: list[int] = []
    handle = make_stop_handler(stop, hard_exit=exits.append)

    with capture_logs() as logs:
        handle(signal.SIGINT, None)
        assert stop.is_set()
        assert exits == []
        handle(signal.SIGINT, None)

    assert exits == [1]
    assert [e["event"] for e in logs] == [events.WORKER_STOP_REQUESTED, events.WORKER_HARD_EXIT]


class BrokenConsumers(JournalQueue):
    def consumers(self, queue: str) -> Any:
        raise RuntimeError("unexpected reply")


def test_an_unexpected_queue_error_still_marks_the_worker_dead(
    store: FakeStore, registry: HandlerRegistry, journal: list[str]
) -> None:
    queue = BrokenConsumers(journal)
    queue.ensure_groups(["default"])
    worker = make_worker(queue, store, registry)
    assert worker.start()

    with pytest.raises(RuntimeError):
        worker.shutdown()

    assert journal[-2:] == ["draining", "deregister"]
    assert store.workers["w-test"] == "dead"
