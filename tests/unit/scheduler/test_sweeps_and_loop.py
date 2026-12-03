"""Sweep batching and the scheduler tick, against in-memory fakes."""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest
from structlog.testing import capture_logs
from tests.support.fakes import FailingQueue, FakeSweepStore

from queueforge import events
from queueforge.domain.scheduling import Sweep
from queueforge.queue.memory import InMemoryQueue
from queueforge.queue.protocol import QueueUnavailableError
from queueforge.scheduler.loop import ALL_SWEEPS, Scheduler, SchedulerConfig
from queueforge.services.sweeps import run_sweep, sweep_batch


@pytest.fixture
def store() -> FakeSweepStore:
    return FakeSweepStore()


@pytest.fixture
def queue() -> InMemoryQueue:
    return InMemoryQueue()


def test_a_batch_publishes_each_jobs_next_attempt_then_requeues_it(
    store: FakeSweepStore, queue: InMemoryQueue
) -> None:
    jobs = store.add_due(Sweep.RETRY, 3, attempts=2)

    result = sweep_batch(store, queue, Sweep.RETRY, batch_size=10)

    assert (result.found, result.published, result.requeued) == (3, 3, 3)
    assert not result.deferred
    assert [(m.job_id, m.attempt) for m in queue.published] == [(j.id, 3) for j in jobs]
    assert store.requeued[Sweep.RETRY] == [j.id for j in jobs]
    assert store.due[Sweep.RETRY] == []


def test_an_empty_sweep_publishes_nothing(store: FakeSweepStore, queue: InMemoryQueue) -> None:
    result = sweep_batch(store, queue, Sweep.PENDING, batch_size=10)
    assert (result.found, result.published, result.requeued) == (0, 0, 0)
    assert queue.published == []


def test_a_sweep_runs_batches_until_one_comes_back_short(
    store: FakeSweepStore, queue: InMemoryQueue
) -> None:
    store.add_due(Sweep.PENDING, 250)

    result = run_sweep(store, queue, Sweep.PENDING, batch_size=100, max_batches=10)

    assert (result.found, result.published, result.requeued) == (250, 250, 250)
    assert store.batches == 3
    assert len({m.job_id for m in queue.published}) == 250


def test_max_batches_bounds_one_tick(store: FakeSweepStore, queue: InMemoryQueue) -> None:
    store.add_due(Sweep.PENDING, 250)
    result = run_sweep(store, queue, Sweep.PENDING, batch_size=100, max_batches=2)
    assert result.published == 200
    assert len(store.due[Sweep.PENDING]) == 50


def test_a_redis_outage_keeps_what_was_published_and_defers_the_rest(
    store: FakeSweepStore,
) -> None:
    """Crash matrix row 9 inside a batch: the published messages exist, so those
    jobs are marked QUEUED; the others stay due for the next tick."""
    jobs = store.add_due(Sweep.RETRY, 5, attempts=1)
    queue = FailingQueue(succeed=2, error=QueueUnavailableError("redis down"))

    with capture_logs() as logs:
        result = run_sweep(store, queue, Sweep.RETRY, batch_size=10, max_batches=10)

    assert (result.found, result.published, result.requeued, result.deferred) == (5, 2, 2, True)
    assert store.requeued[Sweep.RETRY] == [jobs[0].id, jobs[1].id]
    assert store.due[Sweep.RETRY] == jobs[2:]
    assert [entry["event"] for entry in logs] == [events.SCHEDULER_SWEEP_DEFERRED]
    assert logs[0]["remaining"] == 3


def test_a_crash_mid_batch_rolls_the_batch_back(store: FakeSweepStore) -> None:
    """Crash matrix row 7: nothing is marked; every job is still due next tick,
    and the messages already sent are claimable (R14)."""
    jobs = store.add_due(Sweep.PENDING, 4)
    queue = FailingQueue(succeed=2, error=RuntimeError("scheduler crashed"))

    with pytest.raises(RuntimeError):
        sweep_batch(store, queue, Sweep.PENDING, batch_size=10)

    assert store.requeued.get(Sweep.PENDING, []) == []
    assert store.due[Sweep.PENDING] == jobs
    assert len(queue.published) == 2


def test_a_tick_runs_every_sweep_and_logs_the_ones_that_found_work(
    store: FakeSweepStore, queue: InMemoryQueue
) -> None:
    store.add_due(Sweep.QUEUED_TIMEOUT, 2, attempts=1)
    scheduler = Scheduler(SchedulerConfig(scheduler_id="s1"), store=store, queue=queue)

    with capture_logs() as logs:
        results = scheduler.tick()

    assert [r.sweep for r in results] == list(ALL_SWEEPS)
    swept = [entry for entry in logs if entry["event"] == events.SCHEDULER_SWEPT]
    assert len(swept) == 1
    assert (swept[0]["sweep"], swept[0]["published"]) == ("queued_timeout", 2)
    # A re-published QUEUED job gets the same attempt number it was queued for.
    assert {m.attempt for m in queue.published} == {2}


def test_a_database_outage_ends_the_tick(store: FakeSweepStore, queue: InMemoryQueue) -> None:
    store.outage = True
    scheduler = Scheduler(SchedulerConfig(scheduler_id="s1"), store=store, queue=queue)

    with capture_logs() as logs:
        assert scheduler.tick() == []

    assert [entry["event"] for entry in logs if entry["log_level"] != "debug"] == [events.DB_RETRY]


def test_run_ticks_until_stopped(store: FakeSweepStore, queue: InMemoryQueue) -> None:
    store.add_due(Sweep.PENDING, 1)
    scheduler = Scheduler(
        SchedulerConfig(scheduler_id="s1", tick_seconds=0.01), store=store, queue=queue
    )
    thread = threading.Thread(target=scheduler.run)

    with capture_logs() as logs:
        thread.start()
        while not store.requeued.get(Sweep.PENDING):
            threading.Event().wait(0.01)
        scheduler.stop.set()
        thread.join(timeout=5)

    assert not thread.is_alive()
    seen = [entry["event"] for entry in logs]
    assert seen[0] == events.SCHEDULER_STARTED
    assert seen[-1] == events.SCHEDULER_STOPPED


def test_run_touches_the_liveness_file_after_every_tick_even_when_the_database_is_down(
    store: FakeSweepStore, queue: InMemoryQueue, tmp_path: Path
) -> None:
    alive = tmp_path / "alive"
    store.outage = True  # every tick fails
    scheduler = Scheduler(
        SchedulerConfig(scheduler_id="s1", tick_seconds=0.01, liveness_file=str(alive)),
        store=store,
        queue=queue,
    )
    thread = threading.Thread(target=scheduler.run)

    thread.start()
    deadline = time.monotonic() + 5
    while not alive.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    scheduler.stop.set()
    thread.join(timeout=5)

    assert alive.exists()


@pytest.mark.parametrize("field", ["batch_size", "max_batches"])
def test_batch_settings_must_be_positive(
    store: FakeSweepStore, queue: InMemoryQueue, field: str
) -> None:
    with pytest.raises(ValueError, match="must be >= 1"):
        Scheduler(SchedulerConfig(scheduler_id="s", **{field: 0}), store=store, queue=queue)
