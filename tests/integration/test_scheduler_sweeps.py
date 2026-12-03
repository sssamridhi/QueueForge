"""The scheduler's sweeps against real Postgres and Redis.

Each test names the race (docs/04 section 4.7) or crash-matrix row (section 4.6)
from the M3 analysis in docs/06 that it exercises.
"""

from __future__ import annotations

import contextlib
import threading
import uuid
from collections import Counter
from collections.abc import Callable, Sequence

import redis
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from structlog.testing import capture_logs
from tests.support.flow import (
    count_status,
    insert_jobs,
    load,
    names,
    run_until_stopped,
    stream_length,
    submit,
    wait_for,
)

from queueforge import events
from queueforge.domain.job import JobStatus
from queueforge.domain.scheduling import Sweep
from queueforge.queue.protocol import Message, QueueUnavailableError, stream_key
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.scheduler.loop import Scheduler, SchedulerConfig
from queueforge.services.sweeps import SqlSweepStore, SweepResult, run_sweep, sweep_batch
from queueforge.worker.loop import Worker


def drain(worker: Worker, client: redis.Redis) -> None:
    """Process every message in the stream, then stop."""
    while worker.run_once():
        pass


def statuses(engine: Engine, ids: Sequence[uuid.UUID]) -> Counter[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT status::text FROM jobs WHERE id = ANY(:ids)"), {"ids": list(ids)}
        ).scalars()
        return Counter(rows)


# --- R4: concurrent scheduler replicas -------------------------------------------------


def test_two_schedulers_publish_each_due_job_exactly_once(
    clean_db: Engine,
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    ids = insert_jobs(clean_db, 500, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=-1)
    barrier = threading.Barrier(2)
    results: list[SweepResult] = []

    def replica() -> None:
        store = make_sweep_store()
        barrier.wait()
        # Small batches so the two replicas interleave many times.
        results.append(run_sweep(store, rq, Sweep.RETRY, batch_size=20, max_batches=1000))

    threads = [threading.Thread(target=replica) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert sum(r.published for r in results) == 500
    assert all(r.published > 0 for r in results), "both replicas should have done work"
    entries = clean_redis.xrange(stream_key("default"))
    assert len(entries) == 500
    assert {fields["job_id"] for _, fields in entries} == {str(i) for i in ids}
    assert {fields["attempt"] for _, fields in entries} == {"2"}
    assert statuses(clean_db, ids) == Counter({"QUEUED": 500})


# --- R14: a worker reads the message before the sweep commits ------------------------------


class HandOffQueue:
    """Publishes, then has a worker process the message while the sweep's transaction
    is still open. Returns once the worker has finished or is blocked on a row lock,
    which is the worst interleaving for R14."""

    def __init__(self, inner: RedisStreamsQueue, worker: Worker, engine: Engine) -> None:
        self.inner = inner
        self.worker = worker
        self.engine = engine
        self.threads: list[threading.Thread] = []

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        message_id = self.inner.publish(queue, job_id, attempt)
        thread = threading.Thread(target=self.worker.run_once)
        thread.start()
        self.threads.append(thread)
        wait_for(lambda: not thread.is_alive() or self._lock_waiters() > 0, 10, interval=0.005)
        return message_id

    def _lock_waiters(self) -> int:
        with self.engine.connect() as conn:
            return int(
                conn.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity"
                        " WHERE wait_event_type = 'Lock' AND datname = current_database()"
                    )
                ).scalar_one()
            )

    def ensure_groups(self, queues: Sequence[str]) -> None:
        self.inner.ensure_groups(queues)

    def read(self, queues: Sequence[str], consumer: str, block_ms: int) -> list[Message]:
        return self.inner.read(queues, consumer, block_ms)

    def ack(self, message: Message) -> None:
        self.inner.ack(message)


def test_a_worker_that_reads_a_retry_before_the_sweep_commits_still_runs_it(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    runs: Counter[uuid.UUID],
) -> None:
    (job_id,) = insert_jobs(
        clean_db, 1, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=-1
    )
    hand_off = HandOffQueue(rq, make_worker("w1"), clean_db)

    with capture_logs() as logs:
        result = sweep_batch(make_sweep_store(), hand_off, Sweep.RETRY, batch_size=10)
        for thread in hand_off.threads:
            thread.join(timeout=10)

    assert result.requeued == 1
    assert events.JOB_STALE_DELIVERY not in names(logs)
    job, (attempt,) = load(factory, job_id)
    assert (job.status, job.attempts, runs[job_id]) == (JobStatus.SUCCEEDED, 2, 1)
    assert attempt.attempt_number == 2


def test_a_retry_published_without_its_status_change_is_claimed(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    """Crash matrix row 8: the scheduler died after XADD, before committing QUEUED."""
    (job_id,) = insert_jobs(
        clean_db, 1, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=-1
    )
    worker = make_worker("w1")
    rq.publish("default", job_id, 2)

    worker.run_once()

    assert load(factory, job_id)[0].status is JobStatus.SUCCEEDED
    after = run_sweep(make_sweep_store(), rq, Sweep.RETRY, batch_size=10, max_batches=1)
    assert after.found == 0


# --- crash matrix rows 1, 2 and 7 -----------------------------------------------------------


def test_a_pending_job_without_a_message_is_published_after_the_grace_period(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    """Crash matrix row 1: the API committed the insert and died before XADD."""
    fresh = insert_jobs(clean_db, 2, status=JobStatus.PENDING)
    stale = insert_jobs(clean_db, 3, status=JobStatus.PENDING, age_seconds=60)
    sweeps = make_sweep_store(pending_grace=10)

    result = run_sweep(sweeps, rq, Sweep.PENDING, batch_size=100, max_batches=1)

    assert (result.found, result.published) == (3, 3)
    assert statuses(clean_db, fresh) == Counter({"PENDING": 2})
    assert statuses(clean_db, stale) == Counter({"QUEUED": 3})
    drain(make_worker("w1"), clean_redis)
    assert count_status(clean_db, JobStatus.SUCCEEDED, stale) == 3


def test_a_pending_job_whose_message_is_already_out_runs_once(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    runs: Counter[uuid.UUID],
) -> None:
    """Crash matrix row 2: the API published and died before marking QUEUED; the
    pending sweep then publishes a second copy."""
    (job_id,) = insert_jobs(clean_db, 1, status=JobStatus.PENDING, age_seconds=60)
    rq.publish("default", job_id, 1)

    run_sweep(make_sweep_store(), rq, Sweep.PENDING, batch_size=10, max_batches=1)
    assert stream_length(clean_redis) == 2
    drain(make_worker("w1"), clean_redis)

    job, attempts = load(factory, job_id)
    assert (job.status, len(attempts), runs[job_id]) == (JobStatus.SUCCEEDED, 1, 1)


class CrashingQueue(RedisStreamsQueue):
    """Publishes ``succeed`` messages, then raises ``error``."""

    def __init__(self, client: redis.Redis, succeed: int, error: Exception) -> None:
        super().__init__(client)
        self.succeed = succeed
        self.error = error

    def publish(self, queue: str, job_id: uuid.UUID, attempt: int) -> str:
        if self.succeed <= 0:
            raise self.error
        self.succeed -= 1
        return super().publish(queue, job_id, attempt)


def test_a_scheduler_crash_mid_batch_rolls_back_and_the_next_tick_finishes(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    runs: Counter[uuid.UUID],
) -> None:
    """Crash matrix row 7."""
    ids = insert_jobs(clean_db, 10, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=-1)
    crashing = CrashingQueue(clean_redis, succeed=3, error=RuntimeError("process killed"))

    with contextlib.suppress(RuntimeError):
        sweep_batch(make_sweep_store(), crashing, Sweep.RETRY, batch_size=100)
    assert statuses(clean_db, ids) == Counter({"RETRYING": 10})  # rolled back

    run_sweep(make_sweep_store(), rq, Sweep.RETRY, batch_size=100, max_batches=1)
    assert stream_length(clean_redis) == 13  # 3 orphans from the crash, then all 10
    drain(make_worker("w1"), clean_redis)

    assert count_status(clean_db, JobStatus.SUCCEEDED, ids) == 10
    assert all(runs[i] == 1 for i in ids)


def test_a_redis_outage_mid_batch_keeps_the_published_part(
    clean_db: Engine,
    clean_redis: redis.Redis,
    rq: RedisStreamsQueue,
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    ids = insert_jobs(clean_db, 10, status=JobStatus.RETRYING, attempts=1, scheduled_in_seconds=-1)
    flaky_redis = CrashingQueue(clean_redis, succeed=4, error=QueueUnavailableError("down"))

    first = run_sweep(make_sweep_store(), flaky_redis, Sweep.RETRY, batch_size=100, max_batches=5)
    assert (first.published, first.requeued, first.deferred) == (4, 4, True)
    assert statuses(clean_db, ids) == Counter({"QUEUED": 4, "RETRYING": 6})

    second = run_sweep(make_sweep_store(), rq, Sweep.RETRY, batch_size=100, max_batches=5)
    assert second.published == 6
    assert statuses(clean_db, ids) == Counter({"QUEUED": 10})


# --- R10 and crash matrix row 10: the queued-timeout sweep ---------------------------------


def test_only_jobs_queued_longer_than_the_timeout_are_republished_once(
    clean_db: Engine,
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    """R10: a job merely waiting in a backlog may get one duplicate per timeout,
    never one per tick, because the sweep's update restarts the clock."""
    insert_jobs(clean_db, 3, status=JobStatus.QUEUED)
    old = insert_jobs(clean_db, 2, status=JobStatus.QUEUED, age_seconds=3600)
    sweeps = make_sweep_store(queued_timeout=600)

    first = run_sweep(sweeps, rq, Sweep.QUEUED_TIMEOUT, batch_size=100, max_batches=1)
    second = run_sweep(sweeps, rq, Sweep.QUEUED_TIMEOUT, batch_size=100, max_batches=1)

    assert (first.published, second.published) == (2, 0)
    entries = clean_redis.xrange(stream_key("default"))
    assert sorted(fields["job_id"] for _, fields in entries) == sorted(str(i) for i in old)
    # The re-published message carries the same attempt the job is queued for.
    assert {fields["attempt"] for _, fields in entries} == {"1"}


def test_jobs_stranded_by_a_redis_flush_are_recovered(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    clean_redis: redis.Redis,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
) -> None:
    """Crash matrix row 10: Redis restarted without its data while jobs were QUEUED."""
    worker = make_worker("w1")
    jobs = [submit(factory, rq, n=i) for i in range(20)]
    clean_redis.flushdb()
    assert worker.run_once() == 0
    sweeps = make_sweep_store(queued_timeout=1)
    republished = 0

    def sweep_all() -> bool:
        nonlocal republished
        result = run_sweep(sweeps, rq, Sweep.QUEUED_TIMEOUT, batch_size=100, max_batches=1)
        republished += result.published
        return republished == 20  # each crosses the timeout a few ms apart

    wait_for(sweep_all, 10, interval=0.1)
    drain(worker, clean_redis)

    assert count_status(clean_db, JobStatus.SUCCEEDED, [j.id for j in jobs]) == 20


# --- the whole loop: two schedulers, two workers ------------------------------------------


def test_two_schedulers_and_two_workers_carry_flaky_jobs_to_success(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
    make_sweep_store: Callable[..., SqlSweepStore],
    runs: Counter[uuid.UUID],
) -> None:
    """M3's done-when, in-process: retries become visible and finish, with every
    process duplicated."""
    workers = [make_worker(f"w{i}") for i in range(2)]
    schedulers = [
        Scheduler(
            SchedulerConfig(scheduler_id=f"s{i}", tick_seconds=0.05),
            store=make_sweep_store(),
            queue=rq,
        )
        for i in range(2)
    ]
    jobs = [submit(factory, rq, job_type="flaky", fail_times=2) for _ in range(10)]
    threads = [threading.Thread(target=run_until_stopped, args=(w,)) for w in workers]
    threads += [threading.Thread(target=s.run) for s in schedulers]
    for thread in threads:
        thread.start()
    try:
        wait_for(
            lambda: count_status(clean_db, JobStatus.SUCCEEDED, [j.id for j in jobs]) == 10, 30
        )
    finally:
        for process in [*workers, *schedulers]:
            process.stop.set()
        for thread in threads:
            thread.join(timeout=10)

    assert all(runs[j.id] == 3 for j in jobs)
    with clean_db.connect() as conn:
        attempts = conn.execute(text("SELECT count(*) FROM job_attempts")).scalar_one()
    assert attempts == 30
