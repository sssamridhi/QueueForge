from __future__ import annotations

import uuid
from collections.abc import Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from queueforge.domain.job import JobStatus, NewJob
from queueforge.persistence import repositories
from queueforge.persistence.db import create_session_factory
from queueforge.persistence.repositories import JobFilter, KeysetPosition


@pytest.fixture
def session(clean_db: Engine) -> Iterator[Session]:
    with create_session_factory(clean_db)() as s:
        yield s


def _insert(session: Session, **kwargs: object) -> uuid.UUID:
    fields: dict[str, object] = {"job_type": "t", "payload": {}}
    fields.update(kwargs)
    with session.begin():
        job, _ = repositories.insert_job(session, NewJob(**fields))  # type: ignore[arg-type]
    return job.id


def _set_status(engine: Engine, job_id: uuid.UUID, status: JobStatus) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE jobs SET status = :s WHERE id = :id"), {"s": status.value, "id": job_id}
        )


def test_insert_returns_a_pending_job_with_database_defaults(session: Session) -> None:
    with session.begin():
        job, created = repositories.insert_job(
            session, NewJob(job_type="send_email", payload={"to": "a@example.com"})
        )
    assert created is True
    assert job.status is JobStatus.PENDING
    assert job.payload == {"to": "a@example.com"}
    assert job.queue == "default"
    assert (job.attempts, job.max_attempts, job.priority) == (0, 5, 0)
    assert job.result is None
    assert job.last_error is None
    assert job.created_at == job.updated_at
    assert job.created_at.tzinfo is not None
    assert job.started_at is job.finished_at is job.locked_by is None


def test_none_result_is_sql_null_not_json_null(clean_db: Engine, session: Session) -> None:
    job_id = _insert(session)
    with clean_db.connect() as conn:
        is_sql_null = conn.execute(
            text("SELECT result IS NULL AND last_error IS NULL FROM jobs WHERE id = :id"),
            {"id": job_id},
        ).scalar()
    assert is_sql_null is True


def test_get_job_round_trips_and_unknown_ids_are_none(session: Session) -> None:
    job_id = _insert(session, payload={"nested": {"list": [1, 2.5, "x", None, True]}})
    with session.begin():
        job = repositories.get_job(session, job_id)
        assert repositories.get_job(session, uuid.uuid4()) is None
    assert job is not None
    assert job.payload == {"nested": {"list": [1, 2.5, "x", None, True]}}


def test_second_insert_with_the_same_key_returns_the_first_job(session: Session) -> None:
    first = NewJob(
        job_type="t", payload={"a": 1}, idempotency_key="k1", request_fingerprint="f" * 64
    )
    second = NewJob(
        job_type="t", payload={"a": 2}, idempotency_key="k1", request_fingerprint="e" * 64
    )
    with session.begin():
        job1, created1 = repositories.insert_job(session, first)
    with session.begin():
        job2, created2 = repositories.insert_job(session, second)
    assert (created1, created2) == (True, False)
    assert job2.id == job1.id == first.id
    # The repository returns the stored job; comparing fingerprints is the service's job.
    assert job2.payload == {"a": 1}
    assert job2.request_fingerprint == "f" * 64


def test_jobs_without_keys_never_conflict(session: Session) -> None:
    assert _insert(session) != _insert(session)


def test_find_by_idempotency_key(session: Session) -> None:
    job_id = _insert(session, idempotency_key="abc", request_fingerprint="f" * 64)
    with session.begin():
        assert repositories.find_by_idempotency_key(session, "abc").id == job_id  # type: ignore[union-attr]
        assert repositories.find_by_idempotency_key(session, "other") is None


def test_list_is_newest_first_and_filters_combine(clean_db: Engine, session: Session) -> None:
    a = _insert(session, job_type="email", queue="default")
    b = _insert(session, job_type="email", queue="bulk")
    c = _insert(session, job_type="report", queue="default")
    _set_status(clean_db, b, JobStatus.QUEUED)

    def ids(job_filter: JobFilter) -> list[uuid.UUID]:
        with session.begin():
            page = repositories.list_jobs(session, job_filter, limit=50)
        return [job.id for job in page.items]

    assert ids(JobFilter()) == [c, b, a]
    assert ids(JobFilter(job_type="email")) == [b, a]
    assert ids(JobFilter(queue="default")) == [c, a]
    assert ids(JobFilter(statuses=(JobStatus.QUEUED,))) == [b]
    assert ids(JobFilter(statuses=(JobStatus.QUEUED, JobStatus.PENDING))) == [c, b, a]
    assert ids(JobFilter(job_type="email", queue="default")) == [a]
    assert ids(JobFilter(statuses=(JobStatus.RUNNING,))) == []


def test_pagination_visits_every_row_once_even_when_created_at_ties(session: Session) -> None:
    # One transaction: every row gets the same created_at (now() is the transaction start).
    with session.begin():
        expected = {
            repositories.insert_job(session, NewJob(job_type="t", payload={"i": i}))[0].id
            for i in range(7)
        }

    seen: list[uuid.UUID] = []
    after: KeysetPosition | None = None
    pages = 0
    while True:
        with session.begin():
            page = repositories.list_jobs(session, JobFilter(), limit=3, after=after)
        pages += 1
        seen.extend(job.id for job in page.items)
        if page.next_position is None:
            break
        after = page.next_position

    assert pages == 3
    assert len(seen) == len(set(seen)) == 7
    assert set(seen) == expected
    # Ties on created_at are broken by id, descending.
    assert seen == sorted(expected, key=lambda job_id: str(job_id), reverse=True)


def test_last_page_has_no_next_position(session: Session) -> None:
    _insert(session)
    _insert(session)
    with session.begin():
        page = repositories.list_jobs(session, JobFilter(), limit=2)
    assert len(page.items) == 2
    assert page.next_position is None


def test_limit_must_be_positive(session: Session) -> None:
    with pytest.raises(ValueError, match="limit"), session.begin():
        repositories.list_jobs(session, JobFilter(), limit=0)
