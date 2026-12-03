"""Lease expiry, reclaim, dead workers and consumer pruning against fakes (docs/06 M4)."""

from __future__ import annotations

import random
import uuid
from datetime import timedelta

import pytest
from structlog.testing import capture_logs
from tests.support.fakes import FakeLivenessStore, FakeSweepStore

from queueforge import events
from queueforge.domain.job import JobStatus
from queueforge.domain.retry import BackoffPolicy
from queueforge.domain.scheduling import Sweep
from queueforge.queue.memory import InMemoryQueue
from queueforge.scheduler.loop import LivenessConfig, Scheduler, SchedulerConfig
from queueforge.services.liveness import (
    expire_leases,
    mark_dead_workers,
    prune_consumers,
    reclaim_idle,
)

POLICY = BackoffPolicy(base_seconds=2.0, cap_seconds=300.0)


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def liveness() -> FakeLivenessStore:
    return FakeLivenessStore()


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def queue(clock: Clock) -> InMemoryQueue:
    queue = InMemoryQueue(clock=clock)
    queue.ensure_groups(["default"])
    return queue


# --- lease expiry ------------------------------------------------------------------------


def test_a_lost_attempt_is_retried_with_backoff(liveness: FakeLivenessStore) -> None:
    lease = liveness.add_lease(attempts=1, max_attempts=3)

    with capture_logs() as logs:
        result = expire_leases(
            liveness, policy=POLICY, batch_size=10, max_batches=1, rng=random.Random(1)
        )

    assert (result.found, result.retried, result.dead_lettered) == (1, 1, 0)
    (expired, decision, error) = liveness.expired[0]
    assert expired == lease
    assert decision.status is JobStatus.RETRYING
    assert decision.delay_seconds is not None
    assert 1.0 <= decision.delay_seconds <= 2.0
    assert error["type"] == "LeaseExpired"
    assert error["attempt"] == 1
    assert "w-gone" in error["message"]
    entry = next(e for e in logs if e["event"] == events.JOB_LEASE_EXPIRED)
    assert (entry["new_status"], entry["worker_id"]) == ("RETRYING", "w-gone")


def test_a_lost_last_attempt_is_dead_lettered_never_failed(liveness: FakeLivenessStore) -> None:
    liveness.add_lease(attempts=3, max_attempts=3)

    result = expire_leases(liveness, policy=POLICY, batch_size=10, max_batches=1)

    assert (result.retried, result.dead_lettered) == (0, 1)
    decision = liveness.expired[0][1]
    assert decision.status is JobStatus.DEAD_LETTERED
    assert decision.dead_letter_reason == "max_attempts_exceeded"


def test_a_lease_the_worker_saved_first_is_skipped(liveness: FakeLivenessStore) -> None:
    """R13 and R15: the guarded update matched nothing; the job is not counted."""
    lease = liveness.add_lease()
    liveness.raced.add(lease.id)

    with capture_logs() as logs:
        result = expire_leases(liveness, policy=POLICY, batch_size=10, max_batches=1)

    assert (result.found, result.retried, result.dead_lettered) == (1, 0, 0)
    assert logs == []


def test_lease_expiry_works_through_full_batches(liveness: FakeLivenessStore) -> None:
    for _ in range(25):
        liveness.add_lease()

    result = expire_leases(liveness, policy=POLICY, batch_size=10, max_batches=5)

    assert result.found == result.retried == 25
    assert liveness.calls == ["expired_batch"] * 3  # 10, 10, then 5 ends it


# --- reclaim ---------------------------------------------------------------------------------


def test_idle_pending_entries_are_republished_then_acked(
    queue: InMemoryQueue, clock: Clock
) -> None:
    """Crash matrix row 3: the consumer that read these is gone."""
    for attempt in (1, 2):
        queue.publish("default", uuid.uuid4(), attempt)
    queue.read(["default"], "ghost", 0)
    queue.read(["default"], "ghost", 0)
    clock.now += 61

    with capture_logs() as logs:
        result = reclaim_idle(queue, consumer="scheduler:s1", min_idle_ms=60_000)

    assert result.reclaimed == 2
    assert queue.pending("default") == {}  # originals acked
    assert queue.backlog("default") == 2  # fresh copies, waiting for any worker
    assert [m.attempt for m in queue.published[-2:]] == [1, 2]
    assert [e["event"] for e in logs] == [events.SCHEDULER_RECLAIMED]


def test_entries_that_are_not_idle_long_enough_stay(queue: InMemoryQueue, clock: Clock) -> None:
    queue.publish("default", uuid.uuid4(), 1)
    queue.read(["default"], "busy-worker", 0)
    clock.now += 59

    result = reclaim_idle(queue, consumer="scheduler:s1", min_idle_ms=60_000)

    assert result.reclaimed == 0
    assert list(queue.pending("default").values()) == ["busy-worker"]


# --- dead workers and consumer pruning --------------------------------------------------------


def test_dead_workers_are_logged(liveness: FakeLivenessStore) -> None:
    liveness.stale_workers = ["w-1", "w-2"]

    with capture_logs() as logs:
        dead = mark_dead_workers(liveness, dead_after=timedelta(seconds=30))

    assert dead == ["w-1", "w-2"]
    assert [e["worker_id"] for e in logs if e["event"] == events.WORKER_MARKED_DEAD] == dead


def test_only_empty_idle_consumers_of_gone_workers_are_pruned(
    queue: InMemoryQueue, clock: Clock, liveness: FakeLivenessStore
) -> None:
    queue.read(["default"], "gone-empty", 0)
    queue.read(["default"], "alive-idle", 0)
    queue.publish("default", uuid.uuid4(), 1)
    queue.read(["default"], "gone-with-pending", 0)
    liveness.live = {"alive-idle"}
    clock.now += 100

    with capture_logs() as logs:
        pruned = prune_consumers(queue, liveness, idle_ms=50_000)

    assert pruned == 1
    remaining = {c.name for c in queue.consumers("default")}
    assert remaining == {"alive-idle", "gone-with-pending"}
    entry = next(e for e in logs if e["event"] == events.CONSUMER_PRUNED)
    assert (entry["consumer"], entry["discarded"], entry["log_level"]) == ("gone-empty", 0, "info")


# --- the scheduler tick ---------------------------------------------------------------------


def make_scheduler(
    queue: InMemoryQueue,
    liveness: FakeLivenessStore,
    sweeps: FakeSweepStore | None = None,
    **liveness_config: int,
) -> Scheduler:
    return Scheduler(
        SchedulerConfig(scheduler_id="s1", liveness=LivenessConfig(**liveness_config)),
        store=sweeps or FakeSweepStore(),
        queue=queue,
        liveness=liveness,
    )


def test_lease_expiry_runs_before_the_sweeps_and_dead_workers_after(
    queue: InMemoryQueue, liveness: FakeLivenessStore
) -> None:
    sweeps = FakeSweepStore()
    batches_seen: list[int] = []
    original = liveness.mark_dead_workers

    def spy(*, dead_after: timedelta) -> list[str]:
        batches_seen.append(sweeps.batches)
        return original(dead_after=dead_after)

    liveness.mark_dead_workers = spy  # type: ignore[method-assign]
    liveness.add_lease()
    scheduler = make_scheduler(queue, liveness, sweeps)

    results = scheduler.tick()

    assert liveness.calls[0] == "expired_batch"
    assert [r.sweep for r in results] == [Sweep.PENDING, Sweep.RETRY, Sweep.QUEUED_TIMEOUT]
    assert batches_seen == [3]  # after all three sweeps
    assert scheduler.last_liveness is not None
    assert scheduler.last_liveness.leases.retried == 1


def test_a_database_outage_at_lease_expiry_skips_the_tick(
    queue: InMemoryQueue, liveness: FakeLivenessStore
) -> None:
    sweeps = FakeSweepStore()
    liveness.outage = True
    scheduler = make_scheduler(queue, liveness, sweeps)

    with capture_logs() as logs:
        assert scheduler.tick() == []

    assert sweeps.batches == 0
    assert scheduler.last_liveness is None
    retry = [e for e in logs if e["event"] == events.DB_RETRY]
    assert [e["step"] for e in retry] == ["lease_expiry"]


def test_a_redis_outage_defers_only_reclaim_and_pruning(
    queue: InMemoryQueue, liveness: FakeLivenessStore
) -> None:
    liveness.stale_workers = ["w-1"]
    queue.unavailable = True
    scheduler = make_scheduler(queue, liveness)

    with capture_logs() as logs:
        scheduler.tick()

    assert scheduler.last_liveness is not None
    assert scheduler.last_liveness.reclaim is None
    assert scheduler.last_liveness.dead_workers == ("w-1",)
    deferred = [e["sweep"] for e in logs if e["event"] == events.SCHEDULER_SWEEP_DEFERRED]
    assert "reclaim" in deferred
    assert "prune_consumers" in deferred


def test_pruning_runs_on_the_first_tick_then_every_n(
    queue: InMemoryQueue, liveness: FakeLivenessStore
) -> None:
    scheduler = make_scheduler(queue, liveness, prune_every_ticks=3)

    pruned = []
    for _ in range(5):
        scheduler.tick()
        assert scheduler.last_liveness is not None
        pruned.append(scheduler.last_liveness.pruned is not None)

    assert pruned == [True, False, False, True, False]


def test_prune_cadence_must_be_positive(queue: InMemoryQueue, liveness: FakeLivenessStore) -> None:
    with pytest.raises(ValueError, match="prune_every_ticks"):
        make_scheduler(queue, liveness, prune_every_ticks=0)


def test_without_a_liveness_store_the_tick_is_unchanged(queue: InMemoryQueue) -> None:
    scheduler = Scheduler(SchedulerConfig(scheduler_id="s1"), store=FakeSweepStore(), queue=queue)

    assert len(scheduler.tick()) == 3
    assert scheduler.last_liveness is None
