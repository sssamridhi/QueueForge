"""M4 against live Postgres and Redis: leases, reclaim, dead workers, pruning, drain.

Each test names the race (R-number) or crash-matrix row from
docs/04-failure-and-retry-semantics.md and docs/06 M4 that it pins down.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import redis
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from structlog.testing import capture_logs
from tests.support.flow import (
    FAST_RETRY,
    expire_lease_now,
    load,
    lock_waiters,
    make_retry_due,
    names,
    pending,
    submit,
    wait_for,
    worker_row,
)

from queueforge import events
from queueforge.config import Settings
from queueforge.domain.errors import lease_expired_error
from queueforge.domain.job import AttemptOutcome, Job, JobStatus, WorkerStatus
from queueforge.domain.retry import FailureKind, decide_after_failure
from queueforge.domain.scheduling import Sweep
from queueforge.queue.protocol import GROUP, stream_key
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.scheduler.loop import LivenessConfig, Scheduler, SchedulerConfig
from queueforge.services.execution import SqlJobStore
from queueforge.services.liveness import (
    SqlLivenessStore,
    expire_leases,
    prune_consumers,
    reclaim_idle,
)
from queueforge.services.sweeps import SqlSweepStore, run_sweep
from queueforge.worker.context import JobContext
from queueforge.worker.loop import Worker
from queueforge.worker.registry import HandlerRegistry


@pytest.fixture
def liveness(factory: sessionmaker[Session]) -> SqlLivenessStore:
    return SqlLivenessStore(factory)


def claim(store: SqlJobStore, job: Job, worker_id: str, attempt: int = 1) -> Job:
    result = store.claim(job.id, attempt=attempt, worker_id=worker_id)
    assert result.job is not None
    return result.job


def sweep_leases(liveness: SqlLivenessStore) -> Any:
    return expire_leases(liveness, policy=FAST_RETRY, batch_size=100, max_batches=1)


def outcomes(factory: sessionmaker[Session], job_id: uuid.UUID) -> list[str]:
    return [attempt.outcome.value for attempt in load(factory, job_id)[1]]


def consumer_names(client: redis.Redis, queue: str = "default") -> set[str]:
    return {c["name"] for c in client.xinfo_consumers(stream_key(queue), GROUP)}


# --- lease extension: R7 and R15 --------------------------------------------------------


def test_extending_a_finished_job_is_refused(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, store: SqlJobStore
) -> None:
    """R7: an extension that fires after the outcome commit matches nothing."""
    job = claim(store, submit(factory, rq), "A")
    assert store.complete(job, worker_id="A", result={"ok": True})

    assert store.extend_lease(job, worker_id="A") is False


def test_an_expired_but_unswept_lease_is_revived_by_its_owner(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    """R15: deliberate. Nobody else holds the job, and its worker is alive."""
    job = claim(store, submit(factory, rq), "A")
    expire_lease_now(clean_db, job.id)

    assert store.extend_lease(job, worker_id="A") is True

    assert sweep_leases(liveness).found == 0
    current, _ = load(factory, job.id)
    assert current.status is JobStatus.RUNNING
    assert store.complete(job, worker_id="A", result={"ok": True})


# --- the lease sweep -----------------------------------------------------------------------


def test_the_lease_sweep_records_a_lost_attempt_and_schedules_a_retry(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    """Crash matrix row 4: the worker vanished mid-handler."""
    store.register_worker("A", hostname="h", pid=1, queues=["default"])
    job = claim(store, submit(factory, rq), "A")
    assert worker_row(factory, "A")["current_job_id"] == job.id
    expire_lease_now(clean_db, job.id)

    with capture_logs() as logs:
        result = sweep_leases(liveness)

    assert (result.found, result.retried, result.dead_lettered) == (1, 1, 0)
    current, attempts = load(factory, job.id)
    assert current.status is JobStatus.RETRYING
    assert current.locked_by is None
    assert current.lease_expires_at is None
    assert current.scheduled_at is not None
    assert current.last_error is not None
    assert current.last_error["type"] == "LeaseExpired"
    assert [a.outcome for a in attempts] == [AttemptOutcome.LOST]
    assert attempts[0].error is not None
    assert attempts[0].error["type"] == "LeaseExpired"
    assert attempts[0].finished_at is not None
    assert worker_row(factory, "A")["current_job_id"] is None
    assert events.JOB_LEASE_EXPIRED in names(logs)


def test_a_lost_last_attempt_is_dead_lettered(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    job = claim(store, submit(factory, rq, max_attempts=1), "A")
    expire_lease_now(clean_db, job.id)

    result = sweep_leases(liveness)

    assert result.dead_lettered == 1
    current, _ = load(factory, job.id)
    assert current.status is JobStatus.DEAD_LETTERED
    assert current.finished_at is not None
    with clean_db.connect() as conn:
        row = conn.execute(
            text("SELECT reason, attempts, final_error FROM dead_letters WHERE job_id = :id"),
            {"id": job.id},
        ).one()
    assert (row.reason, row.attempts) == ("max_attempts_exceeded", 1)
    assert row.final_error["type"] == "LeaseExpired"


def test_a_live_lease_is_left_alone(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    claim(store, submit(factory, rq), "A")

    assert sweep_leases(liveness).found == 0


def test_a_late_worker_can_neither_extend_nor_record_after_a_takeover(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    """R8 and crash matrix row 6: A stalls past its lease, B runs attempt 2."""
    job = submit(factory, rq)
    a_job = claim(store, job, "A")
    expire_lease_now(clean_db, job.id)
    assert sweep_leases(liveness).retried == 1
    make_retry_due(clean_db, job.id)
    published = run_sweep(make_sweep_store(), rq, Sweep.RETRY, batch_size=10, max_batches=1)
    assert published.published == 1
    b_job = claim(store, job, "B", attempt=2)

    assert store.extend_lease(a_job, worker_id="A") is False
    assert store.complete(a_job, worker_id="A", result={"by": "A"}) is False
    assert store.extend_lease(b_job, worker_id="B") is True
    assert store.complete(b_job, worker_id="B", result={"by": "B"}) is True

    current, _ = load(factory, job.id)
    assert (current.status, current.result, current.attempts) == (
        JobStatus.SUCCEEDED,
        {"by": "B"},
        2,
    )
    assert outcomes(factory, job.id) == ["lost", "succeeded"]


# --- R13: the lease sweep and the outcome write at the expiry instant ----------------------


def test_when_the_sweep_locks_first_the_late_outcome_is_discarded(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    job = claim(store, submit(factory, rq), "A")
    expire_lease_now(clean_db, job.id)
    recorded: list[bool] = []

    with liveness.expired_batch(limit=10) as batch:
        (lease,) = batch.leases
        writer = threading.Thread(
            target=lambda: recorded.append(store.complete(job, worker_id="A", result={}))
        )
        writer.start()
        wait_for(lambda: lock_waiters(clean_db) > 0, 10, interval=0.01)  # blocked on our lock
        decision = decide_after_failure(FailureKind.LOST, 1, job.max_attempts, FAST_RETRY)
        assert batch.expire(lease, decision=decision, error=lease_expired_error(1, "A"))
    writer.join(timeout=10)

    assert recorded == [False]
    assert load(factory, job.id)[0].status is JobStatus.RETRYING
    assert outcomes(factory, job.id) == ["lost"]


def test_when_the_worker_commits_first_the_sweep_finds_nothing(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    """The worker's transaction holds the row; ``SKIP LOCKED`` passes it by."""
    job = claim(store, submit(factory, rq), "A")
    expire_lease_now(clean_db, job.id)

    with factory() as session, session.begin():
        session.execute(text("SELECT 1 FROM jobs WHERE id = :id FOR UPDATE"), {"id": job.id})
        assert sweep_leases(liveness).found == 0
    assert store.complete(job, worker_id="A", result={"ok": True}) is True
    assert sweep_leases(liveness).found == 0

    assert outcomes(factory, job.id) == ["succeeded"]


# --- XAUTOCLAIM reclaim: crash matrix rows 3 and 5 ---------------------------------------------


def test_a_message_read_by_a_vanished_consumer_runs_exactly_once(
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    runs: Counter[uuid.UUID],
) -> None:
    """Row 3: the worker died after XREADGROUP, before the claim."""
    job = submit(factory, rq)
    assert len(rq.read(["default"], "ghost", 1)) == 1
    time.sleep(0.1)

    result = reclaim_idle(rq, consumer="scheduler:t", min_idle_ms=50)

    assert result.reclaimed == 1
    assert pending(clean_redis) == 0
    worker = make_worker()
    assert worker.run_once() == 1
    assert load(factory, job.id)[0].status is JobStatus.SUCCEEDED
    assert runs[job.id] == 1


def test_a_completed_but_unacked_message_does_not_run_again(
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    make_worker: Callable[..., Worker],
    runs: Counter[uuid.UUID],
) -> None:
    """Row 5: the outcome committed, then the worker died before XACK."""
    job = submit(factory, rq)
    (message,) = rq.read(["default"], "crashed", 1)
    claimed = claim(store, job, "crashed", attempt=message.attempt)
    assert store.complete(claimed, worker_id="crashed", result={"done": True})
    time.sleep(0.1)

    assert reclaim_idle(rq, consumer="scheduler:t", min_idle_ms=50).reclaimed == 1
    worker = make_worker()
    with capture_logs() as logs:
        assert worker.run_once() == 1

    assert events.JOB_STALE_DELIVERY in names(logs)
    assert runs[job.id] == 0
    assert pending(clean_redis) == 0
    assert load(factory, job.id)[0].result == {"done": True}


def test_reclaiming_a_long_running_job_is_a_harmless_duplicate(
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    runs: Counter[uuid.UUID],
    release: threading.Event,
) -> None:
    """The message of a job still running looks idle; the copy is fenced off."""
    job = submit(factory, rq, "hold")
    a = make_worker("A")
    running = threading.Thread(target=a.run_once)
    running.start()
    wait_for(lambda: load(factory, job.id)[0].status is JobStatus.RUNNING, 10)
    time.sleep(0.1)

    assert reclaim_idle(rq, consumer="scheduler:t", min_idle_ms=50).reclaimed == 1
    b = make_worker("B")
    with capture_logs() as logs:
        assert b.run_once() == 1
    release.set()
    running.join(timeout=10)

    assert events.JOB_DUPLICATE_DELIVERY in names(logs)
    current, _ = load(factory, job.id)
    assert (current.status, current.attempts) == (JobStatus.SUCCEEDED, 1)
    assert runs[job.id] == 1
    assert pending(clean_redis) == 0  # A's late XACK of the reclaimed id was a no-op


# --- dead workers and consumer pruning: R12 ----------------------------------------------------


def backdate_heartbeat(engine: Engine, worker_id: str, seconds: int) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE workers SET last_heartbeat_at = now() - make_interval(secs => :s)"
                " WHERE id = :id"
            ),
            {"id": worker_id, "s": seconds},
        )


def test_silent_workers_are_marked_dead_and_a_live_one_revives_itself(
    clean_db: Engine,
    factory: sessionmaker[Session],
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    for worker_id in ("stale", "fresh"):
        store.register_worker(worker_id, hostname="h", pid=1, queues=["default"])
    backdate_heartbeat(clean_db, "stale", 60)

    assert liveness.mark_dead_workers(dead_after=timedelta(seconds=30)) == ["stale"]

    stale = worker_row(factory, "stale")
    assert stale["status"] == WorkerStatus.DEAD.value
    assert stale["stopped_at"] is not None
    assert worker_row(factory, "fresh")["status"] == WorkerStatus.ALIVE.value

    assert store.heartbeat("stale") == "revived"
    revived = worker_row(factory, "stale")
    assert (revived["status"], revived["stopped_at"]) == (WorkerStatus.ALIVE.value, None)
    assert store.heartbeat("fresh") == "ok"
    assert store.heartbeat("never-registered") == "missing"


def test_the_dead_worker_sweep_never_touches_jobs(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    """A worker falsely declared dead keeps its job until its lease says otherwise."""
    store.register_worker("slow", hostname="h", pid=1, queues=["default"])
    job = claim(store, submit(factory, rq), "slow")
    backdate_heartbeat(clean_db, "slow", 60)

    assert liveness.mark_dead_workers(dead_after=timedelta(seconds=30)) == ["slow"]

    assert load(factory, job.id)[0].status is JobStatus.RUNNING
    assert store.complete(job, worker_id="slow", result={}) is True


def test_only_empty_idle_consumers_of_gone_workers_are_pruned(
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    liveness: SqlLivenessStore,
) -> None:
    rq.ensure_groups(["default"])
    rq.read(["default"], "gone", 1)
    store.register_worker("alive-1", hostname="h", pid=1, queues=["default"])
    rq.read(["default"], "alive-1", 1)
    submit(factory, rq)
    assert len(rq.read(["default"], "gone-with-pending", 1)) == 1
    time.sleep(0.05)

    with capture_logs() as logs:
        assert prune_consumers(rq, liveness, idle_ms=10) == 1

    assert consumer_names(clean_redis) == {"alive-1", "gone-with-pending"}
    assert pending(clean_redis) == 1
    assert names(logs) == [events.CONSUMER_PRUNED]


# --- graceful drain, in process ------------------------------------------------------------------


def test_stop_during_a_job_finishes_it_then_drains(
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    release: threading.Event,
) -> None:
    """Crash matrix row 12 handled gracefully: finish, record, ack, then leave cleanly."""
    worker = make_worker("D", start=False)
    thread = threading.Thread(target=worker.run)
    thread.start()
    job = submit(factory, rq, "hold")
    wait_for(lambda: load(factory, job.id)[0].status is JobStatus.RUNNING, 10)

    worker.stop.set()
    time.sleep(0.1)
    assert thread.is_alive()  # still inside the handler
    release.set()
    thread.join(timeout=10)

    assert not thread.is_alive()
    assert load(factory, job.id)[0].status is JobStatus.SUCCEEDED
    row = worker_row(factory, worker.config.worker_id)
    assert row["status"] == WorkerStatus.DEAD.value
    assert row["stopped_at"] is not None
    assert worker.config.worker_id not in consumer_names(clean_redis)
    assert pending(clean_redis) == 0


# --- real processes: SIGKILL everywhere, SIGTERM on POSIX ----------------------------------------


@pytest.fixture
def worker_process(
    live_services: Settings, clean_db: Engine, clean_redis: redis.Redis, tmp_path: Path
) -> Iterator[Callable[[], subprocess.Popen[bytes]]]:
    """Start ``queueforge-worker`` as a child process against the test services only."""
    procs: list[subprocess.Popen[bytes]] = []
    env = {
        **os.environ,
        "DATABASE_URL": live_services.database_url,
        "REDIS_URL": live_services.redis_url,
        "LEASE_SECONDS": "5",
        "WORKER_HEARTBEAT_SECONDS": "1",
        "WORKER_BLOCK_MS": "200",
        "WORKER_QUEUES": "default",
        "LOG_FORMAT": "json",
        "PYTHONUNBUFFERED": "1",
    }

    def start() -> subprocess.Popen[bytes]:
        log_file = (tmp_path / f"worker-{len(procs)}.log").open("wb")
        proc = subprocess.Popen(
            [sys.executable, "-m", "queueforge.worker.main"],
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )
        procs.append(proc)
        return proc

    yield start
    for proc in procs:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=10)


def test_a_killed_worker_s_job_is_recovered_by_another(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    liveness: SqlLivenessStore,
    make_sweep_store: Callable[..., SqlSweepStore],
    make_worker: Callable[..., Worker],
    registry: HandlerRegistry,
    runs: Counter[uuid.UUID],
    worker_process: Callable[[], subprocess.Popen[bytes]],
) -> None:
    """Crash matrix rows 4 and 13: SIGKILL mid-handler. The lease path recovers it."""
    proc = worker_process()
    job = submit(factory, rq, "sleep", seconds=60)
    wait_for(lambda: load(factory, job.id)[0].status is JobStatus.RUNNING, 60, interval=0.1)
    proc.kill()
    proc.wait(timeout=10)

    @registry.handler("sleep")
    def quick(payload: dict[str, Any], ctx: JobContext) -> Any:
        runs[ctx.job_id] += 1
        return {"slept_seconds": 0, "attempt": ctx.attempt}

    scheduler = Scheduler(
        SchedulerConfig(
            scheduler_id="s-test",
            tick_seconds=0.1,
            liveness=LivenessConfig(lease_seconds=5, retry_policy=FAST_RETRY),
        ),
        store=make_sweep_store(),
        queue=rq,
        liveness=liveness,
    )
    worker = make_worker("rescuer")
    threads = [
        threading.Thread(target=scheduler.run),
        threading.Thread(target=_drive, args=(worker,)),
    ]
    for thread in threads:
        thread.start()
    try:
        wait_for(lambda: load(factory, job.id)[0].status is JobStatus.SUCCEEDED, 30, 0.1)
    finally:
        scheduler.stop.set()
        worker.stop.set()
        for thread in threads:
            thread.join(timeout=10)

    current, attempts = load(factory, job.id)
    assert current.result == {"slept_seconds": 0, "attempt": 2}
    assert [a.outcome for a in attempts] == [AttemptOutcome.LOST, AttemptOutcome.SUCCEEDED]
    assert attempts[0].error is not None
    assert attempts[0].error["type"] == "LeaseExpired"
    assert runs[job.id] == 1


def _drive(worker: Worker) -> None:
    while not worker.stop.is_set():
        worker.run_once()


def _only_worker_id(factory: sessionmaker[Session]) -> str:
    with factory() as session:
        return str(session.execute(text("SELECT id FROM workers")).scalar_one())


@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot deliver SIGTERM to Python")
def test_sigterm_finishes_the_job_drains_and_exits_zero(
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    worker_process: Callable[[], subprocess.Popen[bytes]],
) -> None:
    proc = worker_process()
    job = submit(factory, rq, "sleep", seconds=3)
    wait_for(lambda: load(factory, job.id)[0].status is JobStatus.RUNNING, 60, interval=0.1)

    proc.send_signal(signal.SIGTERM)

    assert proc.wait(timeout=30) == 0
    current, _ = load(factory, job.id)
    assert (current.status, current.attempts) == (JobStatus.SUCCEEDED, 1)
    worker_id = _only_worker_id(factory)
    assert worker_row(factory, worker_id)["status"] == WorkerStatus.DEAD.value
    assert worker_id not in consumer_names(clean_redis)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows cannot deliver SIGTERM to Python")
def test_a_second_sigterm_exits_at_once_with_status_one(
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    worker_process: Callable[[], subprocess.Popen[bytes]],
) -> None:
    proc = worker_process()
    job = submit(factory, rq, "sleep", seconds=60)
    wait_for(lambda: load(factory, job.id)[0].status is JobStatus.RUNNING, 60, interval=0.1)

    proc.send_signal(signal.SIGTERM)
    time.sleep(0.2)
    proc.send_signal(signal.SIGTERM)

    assert proc.wait(timeout=10) == 1
    assert load(factory, job.id)[0].status is JobStatus.RUNNING  # the lease path recovers it
