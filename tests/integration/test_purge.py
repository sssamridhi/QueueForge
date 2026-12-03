"""M5 retention against live Postgres and Redis: `queueforge purge`.

Each test names the race (R16 to R20) or crash-matrix row (16) from
docs/04-failure-and-retry-semantics.md and docs/06 M5 that it pins down.
"""

from __future__ import annotations

import threading
import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
import redis
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker
from structlog.testing import capture_logs
from tests.support.flow import (
    backdate_finished,
    insert_finished_jobs,
    insert_jobs,
    load,
    lock_waiters,
    names,
    pending,
    submit,
    table_count,
    wait_for,
)

from queueforge import cli, events
from queueforge.config import Settings, get_settings
from queueforge.domain.job import JobStatus
from queueforge.persistence import repositories
from queueforge.queue.redis_streams import RedisStreamsQueue
from queueforge.services import jobs as job_service
from queueforge.services.execution import SqlJobStore
from queueforge.services.maintenance import PurgeRequest, purge
from queueforge.worker.loop import Worker

DAY = 86400.0
OLD = 2 * DAY  # comfortably past a one-day cutoff
ONE_DAY = timedelta(days=1)


def purge_one_day(factory: sessionmaker[Session], **options: Any) -> Any:
    return purge(factory, PurgeRequest(older_than=ONE_DAY, **options))


def exists(engine: Engine, job_id: uuid.UUID) -> bool:
    return table_count(engine, "jobs", "id = :id", id=job_id) == 1


def submit_with_key(
    factory: sessionmaker[Session], rq: RedisStreamsQueue, key: str
) -> job_service.SubmitResult:
    command = job_service.SubmitJobCommand(
        job_type="echo", payload={"k": key}, queue="default", max_attempts=None, idempotency_key=key
    )
    with factory() as session:
        return job_service.submit_job(session, rq, command, default_max_attempts=5)


# --- What is deleted, and what is kept -------------------------------------------------


def test_old_succeeded_and_failed_jobs_go_with_their_history(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    succeeded = insert_finished_jobs(
        clean_db, 2, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD
    )
    failed = insert_finished_jobs(clean_db, 1, status=JobStatus.FAILED, finished_ago_seconds=OLD)
    dead = insert_finished_jobs(
        clean_db, 1, status=JobStatus.DEAD_LETTERED, finished_ago_seconds=OLD
    )
    recent = insert_finished_jobs(clean_db, 1, status=JobStatus.SUCCEEDED, finished_ago_seconds=600)
    # Created long ago but never finished: purge never looks at unfinished jobs.
    queued = insert_jobs(clean_db, 1, status=JobStatus.QUEUED, age_seconds=OLD)

    with capture_logs() as logs:
        result = purge_one_day(factory)

    assert result.jobs == {JobStatus.SUCCEEDED: 2, JobStatus.FAILED: 1}
    for job_id in succeeded + failed:
        assert not exists(clean_db, job_id)
    for job_id in dead + recent + queued:
        assert exists(clean_db, job_id)
    # Attempts of the purged jobs went with them (ON DELETE CASCADE).
    assert table_count(clean_db, "job_attempts") == 2  # dead + recent
    assert table_count(clean_db, "dead_letters") == 1
    (completed,) = [entry for entry in logs if entry["event"] == events.PURGE_COMPLETED]
    assert completed["jobs"] == {"FAILED": 1, "SUCCEEDED": 2}
    assert completed["include_dead_letters"] is False


def test_dead_lettered_jobs_are_purged_only_when_asked(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    (dead,) = insert_finished_jobs(
        clean_db, 1, status=JobStatus.DEAD_LETTERED, finished_ago_seconds=OLD
    )

    assert purge_one_day(factory).total_jobs == 0
    result = purge_one_day(factory, include_dead_letters=True)

    assert result.jobs == {JobStatus.DEAD_LETTERED: 1}
    assert not exists(clean_db, dead)
    assert table_count(clean_db, "dead_letters") == 0


def test_a_dry_run_counts_and_deletes_nothing(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    insert_finished_jobs(clean_db, 3, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD)
    insert_finished_jobs(clean_db, 1, status=JobStatus.DEAD_LETTERED, finished_ago_seconds=OLD)
    _dead_worker(clean_db, "w-gone", silent_seconds=OLD)

    result = purge_one_day(factory, dry_run=True, include_dead_letters=True)

    assert result.dry_run
    assert result.jobs == {JobStatus.SUCCEEDED: 3, JobStatus.DEAD_LETTERED: 1}
    assert result.workers == 1
    assert table_count(clean_db, "jobs") == 4
    assert table_count(clean_db, "workers") == 1


def test_purge_works_through_every_batch_oldest_first(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    insert_finished_jobs(clean_db, 30, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD)

    result = purge_one_day(factory, batch_size=7)

    assert result.total_jobs == 30
    assert result.batches == 5  # 7 + 7 + 7 + 7 + 2
    assert table_count(clean_db, "jobs") == 0


def test_one_batch_deletes_at_most_its_limit(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    """Regression (docs/06 M5): as `DELETE ... WHERE id IN (SELECT ... LIMIT n FOR
    UPDATE SKIP LOCKED)` the planner re-ran the subquery per row and one "batch"
    deleted all 300 rows. Batches must stay bounded: that is what keeps lock time
    and WAL small and lets concurrent purges split the work (R20)."""
    insert_finished_jobs(clean_db, 300, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD)

    with factory() as session, session.begin():
        deleted = repositories.purge_jobs(
            session, statuses=[JobStatus.SUCCEEDED], older_than=ONE_DAY, limit=25
        )

    assert sum(deleted.values()) == 25
    assert table_count(clean_db, "jobs") == 275


def test_a_purge_stopped_between_batches_leaves_only_whole_jobs(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    """Crash matrix row 16: each batch commits on its own; a rerun continues."""
    insert_finished_jobs(clean_db, 25, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD)
    checks = iter([False, False, True])

    first = purge(
        factory, PurgeRequest(older_than=ONE_DAY, batch_size=10), should_stop=lambda: next(checks)
    )

    assert first.stopped
    assert first.total_jobs == 20
    # Every job left still has its attempt row: nothing is half-deleted.
    assert table_count(clean_db, "jobs") == 5
    assert table_count(clean_db, "job_attempts") == 5
    assert purge_one_day(factory, batch_size=10).total_jobs == 5


# --- R16: a late message for a purged job ------------------------------------------------


def test_a_late_message_for_a_purged_job_is_acked_and_recreates_nothing(
    clean_db: Engine,
    clean_redis: redis.Redis,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    make_worker: Callable[..., Worker],
) -> None:
    job = submit(factory, rq)
    worker = make_worker()
    worker.run_once()
    assert load(factory, job.id)[0].status is JobStatus.SUCCEEDED
    # A late copy, as the queued-timeout sweep or a reclaim would have published.
    rq.publish("default", job.id, 1)
    backdate_finished(clean_db, job.id, OLD)
    assert purge_one_day(factory).total_jobs == 1

    with capture_logs() as logs:
        worker.run_once()

    assert events.JOB_MISSING in names(logs)
    assert pending(clean_redis) == 0
    assert table_count(clean_db, "jobs") == 0
    assert table_count(clean_db, "job_attempts") == 0


# --- R17, R18: idempotency keys and purge ---------------------------------------------------


def test_an_idempotency_key_is_free_again_once_its_job_is_purged(
    clean_db: Engine, factory: sessionmaker[Session], rq: RedisStreamsQueue, store: SqlJobStore
) -> None:
    """R17: accepted and documented. The key is remembered while its job exists."""
    first = submit_with_key(factory, rq, "key-r17")
    claimed = store.claim(first.job.id, attempt=1, worker_id="w-1").job
    assert claimed is not None
    assert store.complete(claimed, worker_id="w-1", result=None)
    assert not submit_with_key(factory, rq, "key-r17").created  # still remembered

    backdate_finished(clean_db, first.job.id, OLD)
    purge_one_day(factory)
    again = submit_with_key(factory, rq, "key-r17")

    assert again.created
    assert again.job.id != first.job.id


def _finished_with_key(
    engine: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    key: str,
) -> uuid.UUID:
    job = submit_with_key(factory, rq, key).job
    claimed = store.claim(job.id, attempt=1, worker_id="w-1").job
    assert claimed is not None
    assert store.complete(claimed, worker_id="w-1", result=None)
    backdate_finished(engine, job.id, OLD)
    return job.id


def test_a_purge_between_the_key_conflict_and_the_re_read_creates_a_new_job(
    clean_db: Engine,
    factory: sessionmaker[Session],
    rq: RedisStreamsQueue,
    store: SqlJobStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R18, narrow window: the insert conflicted, then the winner was purged before
    the re-read. `insert_job` retries and the second insert succeeds."""
    old_id = _finished_with_key(clean_db, factory, rq, store, "key-r18")
    real_find = repositories.find_by_idempotency_key
    purged_first: list[int] = []

    def find_after_a_purge(session: Session, key: str) -> Any:
        if not purged_first:
            purged_first.append(purge_one_day(factory).total_jobs)
        return real_find(session, key)

    monkeypatch.setattr(repositories, "find_by_idempotency_key", find_after_a_purge)
    result = submit_with_key(factory, rq, "key-r18")

    assert purged_first == [1]
    assert result.created
    assert result.job.id != old_id
    assert not exists(clean_db, old_id)


def test_a_submit_waits_for_an_uncommitted_purge_then_creates_a_new_job(
    clean_db: Engine, factory: sessionmaker[Session], rq: RedisStreamsQueue, store: SqlJobStore
) -> None:
    """R18, wide window: the purge's DELETE is not committed yet. The insert waits on
    it (speculative insertion), then succeeds once the delete commits."""
    old_id = _finished_with_key(clean_db, factory, rq, store, "key-r18-wide")
    results: list[job_service.SubmitResult] = []

    with factory() as purging, purging.begin():
        deleted = repositories.purge_jobs(
            purging, statuses=[JobStatus.SUCCEEDED], older_than=ONE_DAY, limit=10
        )
        assert sum(deleted.values()) == 1
        submitter = threading.Thread(
            target=lambda: results.append(submit_with_key(factory, rq, "key-r18-wide"))
        )
        submitter.start()
        wait_for(lambda: lock_waiters(clean_db) >= 1, timeout=5)
        assert results == []  # still waiting on the purge
    submitter.join(timeout=10)

    (result,) = results
    assert result.created
    assert result.job.id != old_id


# --- R19: purge and a concurrent writer ------------------------------------------------------


def test_purge_skips_a_row_someone_holds_and_rechecks_its_status(
    clean_db: Engine, factory: sessionmaker[Session], migrated_engine: Engine
) -> None:
    """R19: a future DLQ replay moving a terminal job back to QUEUED. While it holds
    the row, purge passes over it without waiting; after it commits, the row is no
    longer terminal and stays."""
    (held,) = insert_finished_jobs(clean_db, 1, status=JobStatus.FAILED, finished_ago_seconds=OLD)
    (other,) = insert_finished_jobs(clean_db, 1, status=JobStatus.FAILED, finished_ago_seconds=OLD)

    with migrated_engine.connect() as replay:
        replay.begin()
        replay.execute(
            text(
                "UPDATE jobs SET status = 'QUEUED', finished_at = NULL"
                " WHERE id = :id AND status = 'FAILED'"
            ),
            {"id": held},
        )
        during = purge_one_day(factory)  # returns at once: SKIP LOCKED
        replay.commit()
    after = purge_one_day(factory)

    assert during.total_jobs == 1
    assert not exists(clean_db, other)
    assert after.total_jobs == 0
    assert load(factory, held)[0].status is JobStatus.QUEUED


def test_a_row_held_only_by_a_lock_is_purged_by_the_next_run(
    clean_db: Engine, factory: sessionmaker[Session], migrated_engine: Engine
) -> None:
    (held,) = insert_finished_jobs(
        clean_db, 1, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD
    )
    with migrated_engine.connect() as holder:
        holder.begin()
        holder.execute(text("SELECT 1 FROM jobs WHERE id = :id FOR UPDATE"), {"id": held})
        assert purge_one_day(factory).total_jobs == 0
        holder.rollback()
    assert purge_one_day(factory).total_jobs == 1


# --- R20: two purges at once -------------------------------------------------------------------


def test_concurrent_purges_take_disjoint_batches(
    clean_db: Engine, factory: sessionmaker[Session]
) -> None:
    """R20: while one purge holds a batch, another runs to completion around it
    without waiting; the counts add up to every eligible row."""
    insert_finished_jobs(clean_db, 300, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD)

    with factory() as first, first.begin():
        held = repositories.purge_jobs(
            first, statuses=[JobStatus.SUCCEEDED], older_than=ONE_DAY, limit=25
        )
        second = purge_one_day(factory, batch_size=25)  # would hang if it waited

    assert sum(held.values()) == 25
    assert second.total_jobs == 275
    assert table_count(clean_db, "jobs") == 0


# --- Dead worker rows ------------------------------------------------------------------------


def _dead_worker(engine: Engine, worker_id: str, *, silent_seconds: float) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO workers (id, hostname, pid, queues, status, started_at,
                                     last_heartbeat_at, stopped_at)
                VALUES (:id, 'host', 1, ARRAY['default'], 'dead',
                        now() - make_interval(secs => :age + 60),
                        now() - make_interval(secs => :age),
                        now() - make_interval(secs => :age))
                """
            ),
            {"id": worker_id, "age": float(silent_seconds)},
        )


def test_old_dead_workers_are_purged_and_a_still_running_one_registers_again(
    clean_db: Engine, factory: sessionmaker[Session], store: SqlJobStore
) -> None:
    _dead_worker(clean_db, "w-long-gone", silent_seconds=OLD)
    _dead_worker(clean_db, "w-recent", silent_seconds=600)
    store.register_worker("w-alive", hostname="host", pid=2, queues=["default"])
    with clean_db.begin() as conn:  # alive, however stale, is never purged
        conn.execute(
            text(
                "UPDATE workers SET last_heartbeat_at = now() - interval '3 days'"
                " WHERE id = 'w-alive'"
            )
        )

    result = purge_one_day(factory)

    assert result.workers == 1
    with clean_db.connect() as conn:
        ids = set(conn.execute(text("SELECT id FROM workers")).scalars())
    assert ids == {"w-recent", "w-alive"}
    # "w-long-gone" was only presumed dead and is in fact still running: its next
    # heartbeat finds no row and the worker registers again (M4).
    assert store.heartbeat("w-long-gone") == "missing"
    store.register_worker("w-long-gone", hostname="host", pid=1, queues=["default"])
    assert store.heartbeat("w-long-gone") == "ok"


# --- The command line ------------------------------------------------------------------------


def test_queueforge_purge_end_to_end(
    clean_db: Engine,
    live_services: Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    insert_finished_jobs(clean_db, 3, status=JobStatus.SUCCEEDED, finished_ago_seconds=OLD)
    insert_finished_jobs(clean_db, 1, status=JobStatus.DEAD_LETTERED, finished_ago_seconds=OLD)
    _dead_worker(clean_db, "w-gone", silent_seconds=OLD)
    monkeypatch.setenv("DATABASE_URL", live_services.database_url)  # the test database
    monkeypatch.setenv("LOG_LEVEL", "WARNING")  # keep log lines out of the captured output
    get_settings.cache_clear()
    try:
        assert cli.main(["purge", "--older-than", "1d", "--dry-run"]) == 0
        assert table_count(clean_db, "jobs") == 4
        assert cli.main(["purge", "--older-than", "1d"]) == 0
    finally:
        get_settings.cache_clear()

    out = capsys.readouterr().out.splitlines()
    assert out == [
        "would delete 3 jobs (SUCCEEDED 3) and 1 dead worker rows older than 1d",
        "deleted 3 jobs (SUCCEEDED 3) and 1 dead worker rows older than 1d in 2 batches",
    ]
    assert table_count(clean_db, "jobs") == 1  # the dead-lettered one


def test_purge_refuses_statuses_that_are_not_terminal(factory: sessionmaker[Session]) -> None:
    with factory() as session, pytest.raises(ValueError, match="terminal jobs only"):
        repositories.purge_jobs(
            session, statuses=[JobStatus.SUCCEEDED, JobStatus.QUEUED], older_than=ONE_DAY, limit=1
        )
