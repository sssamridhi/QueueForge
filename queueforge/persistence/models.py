"""SQLAlchemy ORM models. The schema of record is docs/02-database-model.md.

Class names end in ``Row`` to keep them apart from the domain entities in
``queueforge.domain.job``; repositories convert between the two.

Constraint and index names are explicit and match the migration exactly, so
a metadata-versus-database comparison (see the integration tests) is clean.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CHAR,
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, ENUM, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from queueforge.domain.job import AttemptOutcome, JobStatus, WorkerStatus

TIMESTAMPTZ = DateTime(timezone=True)


def _enum(enum_cls: type[Any], name: str) -> ENUM:
    return ENUM(
        enum_cls,
        name=name,
        values_callable=lambda members: [member.value for member in members],
        create_type=False,  # the migration owns the type
        validate_strings=True,
    )


JOB_STATUS = _enum(JobStatus, "job_status")
ATTEMPT_OUTCOME = _enum(AttemptOutcome, "attempt_outcome")
WORKER_STATUS = _enum(WorkerStatus, "worker_status")

# none_as_null: Python None becomes SQL NULL, not the JSON value null. Otherwise
# the column holds two kinds of "nothing" and WHERE result IS NULL misses one.
NULLABLE_JSONB = JSONB(none_as_null=True)


class Base(DeclarativeBase):
    pass


class JobRow(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    job_type: Mapped[str] = mapped_column(String(100))
    queue: Mapped[str] = mapped_column(String(100), server_default=text("'default'"))
    status: Mapped[JobStatus] = mapped_column(JOB_STATUS, server_default=text("'PENDING'"))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    result: Mapped[Any | None] = mapped_column(NULLABLE_JSONB)
    last_error: Mapped[dict[str, Any] | None] = mapped_column(NULLABLE_JSONB)
    attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    max_attempts: Mapped[int] = mapped_column(Integer, server_default=text("5"))
    priority: Mapped[int] = mapped_column(SmallInteger, server_default=text("0"))
    idempotency_key: Mapped[str | None] = mapped_column(String(255))
    request_fingerprint: Mapped[str | None] = mapped_column(CHAR(64))
    scheduled_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    locked_by: Mapped[str | None] = mapped_column(String(128))
    locked_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    lease_expires_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now())
    started_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    finished_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)

    __table_args__ = (
        CheckConstraint("max_attempts BETWEEN 1 AND 50", name="jobs_max_attempts_ck"),
        CheckConstraint("attempts >= 0 AND attempts <= max_attempts", name="jobs_attempts_ck"),
        CheckConstraint(
            "(status = 'RUNNING') = (locked_by IS NOT NULL AND locked_at IS NOT NULL "
            "AND lease_expires_at IS NOT NULL)",
            name="jobs_running_lock_ck",
        ),
        CheckConstraint(
            "status <> 'RETRYING' OR scheduled_at IS NOT NULL", name="jobs_retrying_sched_ck"
        ),
        CheckConstraint(
            "(status IN ('SUCCEEDED', 'FAILED', 'DEAD_LETTERED')) = (finished_at IS NOT NULL)",
            name="jobs_terminal_finished_ck",
        ),
        Index(
            "jobs_idempotency_key_uq",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        Index(
            "jobs_sweep_pending_idx",
            "updated_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "jobs_sweep_retry_idx",
            "scheduled_at",
            postgresql_where=text("status = 'RETRYING'"),
        ),
        Index(
            "jobs_sweep_lease_idx",
            "lease_expires_at",
            postgresql_where=text("status = 'RUNNING'"),
        ),
        Index(
            "jobs_sweep_queued_idx",
            "updated_at",
            postgresql_where=text("status = 'QUEUED'"),
        ),
        Index("jobs_list_idx", text("created_at DESC"), text("id DESC")),
        Index("jobs_status_list_idx", "status", text("created_at DESC"), text("id DESC")),
        Index("jobs_type_list_idx", "job_type", text("created_at DESC"), text("id DESC")),
        # Purge: terminal jobs oldest first (migration 0002).
        Index(
            "jobs_finished_idx",
            "finished_at",
            postgresql_where=text("finished_at IS NOT NULL"),
        ),
    )


class JobAttemptRow(Base):
    __tablename__ = "job_attempts"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("jobs.id", ondelete="CASCADE", name="job_attempts_job_id_fkey")
    )
    attempt_number: Mapped[int] = mapped_column(Integer)
    worker_id: Mapped[str] = mapped_column(String(128))
    outcome: Mapped[AttemptOutcome] = mapped_column(
        ATTEMPT_OUTCOME, server_default=text("'running'")
    )
    error: Mapped[dict[str, Any] | None] = mapped_column(NULLABLE_JSONB)
    started_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now())
    finished_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)

    __table_args__ = (UniqueConstraint("job_id", "attempt_number", name="job_attempts_unique"),)


class WorkerRow(Base):
    __tablename__ = "workers"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    hostname: Mapped[str] = mapped_column(String(255))
    pid: Mapped[int] = mapped_column(Integer)
    queues: Mapped[list[str]] = mapped_column(ARRAY(Text))
    status: Mapped[WorkerStatus] = mapped_column(WORKER_STATUS, server_default=text("'alive'"))
    current_job_id: Mapped[uuid.UUID | None] = mapped_column(Uuid)
    started_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now())
    last_heartbeat_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now())
    stopped_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    succeeded_count: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))
    failed_count: Mapped[int] = mapped_column(BigInteger, server_default=text("0"))

    __table_args__ = (
        Index(
            "workers_heartbeat_idx",
            "last_heartbeat_at",
            postgresql_where=text("status <> 'dead'"),
        ),
    )


class DeadLetterRow(Base):
    __tablename__ = "dead_letters"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    job_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("jobs.id", ondelete="CASCADE", name="dead_letters_job_id_fkey")
    )
    queue: Mapped[str] = mapped_column(String(100))
    job_type: Mapped[str] = mapped_column(String(100))
    reason: Mapped[str] = mapped_column(String(50))
    attempts: Mapped[int] = mapped_column(Integer)
    final_error: Mapped[dict[str, Any] | None] = mapped_column(NULLABLE_JSONB)
    dead_lettered_at: Mapped[datetime] = mapped_column(TIMESTAMPTZ, server_default=func.now())
    replayed_at: Mapped[datetime | None] = mapped_column(TIMESTAMPTZ)
    replayed_by: Mapped[str | None] = mapped_column(String(255))

    __table_args__ = (
        Index(
            "dead_letters_active_idx",
            text("dead_lettered_at DESC"),
            postgresql_where=text("replayed_at IS NULL"),
        ),
        Index("dead_letters_job_idx", "job_id"),
    )
