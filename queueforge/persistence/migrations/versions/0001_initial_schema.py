"""Initial schema: jobs, job_attempts, workers, dead_letters.

Hand-written to match docs/02-database-model.md exactly, including the CHECK
constraints, partial indexes and the updated_at trigger that autogenerate
cannot express.

Revision ID: 0001
Revises:
Create Date: 2026-12-03
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

JOB_STATUSES = (
    "PENDING",
    "QUEUED",
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "RETRYING",
    "DEAD_LETTERED",
)
ATTEMPT_OUTCOMES = ("running", "succeeded", "failed", "lost")
WORKER_STATUSES = ("alive", "draining", "dead")


def _enum(name: str) -> postgresql.ENUM:
    return postgresql.ENUM(name=name, create_type=False)


def _tstz() -> sa.DateTime:
    return sa.DateTime(timezone=True)


def upgrade() -> None:
    bind = op.get_bind()
    postgresql.ENUM(*JOB_STATUSES, name="job_status").create(bind)
    postgresql.ENUM(*ATTEMPT_OUTCOMES, name="attempt_outcome").create(bind)
    postgresql.ENUM(*WORKER_STATUSES, name="worker_status").create(bind)

    op.create_table(
        "jobs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("job_type", sa.String(100), nullable=False),
        sa.Column("queue", sa.String(100), nullable=False, server_default=sa.text("'default'")),
        sa.Column(
            "status", _enum("job_status"), nullable=False, server_default=sa.text("'PENDING'")
        ),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("result", postgresql.JSONB(), nullable=True),
        sa.Column("last_error", postgresql.JSONB(), nullable=True),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("max_attempts", sa.Integer(), nullable=False, server_default=sa.text("5")),
        sa.Column("priority", sa.SmallInteger(), nullable=False, server_default=sa.text("0")),
        sa.Column("idempotency_key", sa.String(255), nullable=True),
        sa.Column("request_fingerprint", sa.CHAR(64), nullable=True),
        sa.Column("scheduled_at", _tstz(), nullable=True),
        sa.Column("locked_by", sa.String(128), nullable=True),
        sa.Column("locked_at", _tstz(), nullable=True),
        sa.Column("lease_expires_at", _tstz(), nullable=True),
        sa.Column("created_at", _tstz(), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", _tstz(), nullable=False, server_default=sa.func.now()),
        sa.Column("started_at", _tstz(), nullable=True),
        sa.Column("finished_at", _tstz(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="jobs_pkey"),
        sa.CheckConstraint("max_attempts BETWEEN 1 AND 50", name="jobs_max_attempts_ck"),
        sa.CheckConstraint("attempts >= 0 AND attempts <= max_attempts", name="jobs_attempts_ck"),
        sa.CheckConstraint(
            "(status = 'RUNNING') = (locked_by IS NOT NULL AND locked_at IS NOT NULL "
            "AND lease_expires_at IS NOT NULL)",
            name="jobs_running_lock_ck",
        ),
        sa.CheckConstraint(
            "status <> 'RETRYING' OR scheduled_at IS NOT NULL", name="jobs_retrying_sched_ck"
        ),
        sa.CheckConstraint(
            "(status IN ('SUCCEEDED', 'FAILED', 'DEAD_LETTERED')) = (finished_at IS NOT NULL)",
            name="jobs_terminal_finished_ck",
        ),
    )
    op.create_index(
        "jobs_idempotency_key_uq",
        "jobs",
        ["idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_index(
        "jobs_sweep_pending_idx",
        "jobs",
        ["updated_at"],
        postgresql_where=sa.text("status = 'PENDING'"),
    )
    op.create_index(
        "jobs_sweep_retry_idx",
        "jobs",
        ["scheduled_at"],
        postgresql_where=sa.text("status = 'RETRYING'"),
    )
    op.create_index(
        "jobs_sweep_lease_idx",
        "jobs",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'RUNNING'"),
    )
    op.create_index(
        "jobs_sweep_queued_idx",
        "jobs",
        ["updated_at"],
        postgresql_where=sa.text("status = 'QUEUED'"),
    )
    op.create_index("jobs_list_idx", "jobs", [sa.text("created_at DESC"), sa.text("id DESC")])
    op.create_index(
        "jobs_status_list_idx",
        "jobs",
        ["status", sa.text("created_at DESC"), sa.text("id DESC")],
    )
    op.create_index(
        "jobs_type_list_idx",
        "jobs",
        ["job_type", sa.text("created_at DESC"), sa.text("id DESC")],
    )

    # updated_at is maintained by the database: the PENDING and QUEUED sweeps
    # depend on it, so it is not left to application code.
    op.execute(
        """
        CREATE FUNCTION set_updated_at() RETURNS trigger AS $$
        BEGIN
            NEW.updated_at := now();
            RETURN NEW;
        END
        $$ LANGUAGE plpgsql
        """
    )
    op.execute(
        """
        CREATE TRIGGER jobs_set_updated_at BEFORE UPDATE ON jobs
            FOR EACH ROW EXECUTE FUNCTION set_updated_at()
        """
    )

    op.create_table(
        "job_attempts",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),  # bigserial
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.String(128), nullable=False),
        sa.Column(
            "outcome",
            _enum("attempt_outcome"),
            nullable=False,
            server_default=sa.text("'running'"),
        ),
        sa.Column("error", postgresql.JSONB(), nullable=True),
        sa.Column("started_at", _tstz(), nullable=False, server_default=sa.func.now()),
        sa.Column("finished_at", _tstz(), nullable=True),
        sa.PrimaryKeyConstraint("id", name="job_attempts_pkey"),
        sa.ForeignKeyConstraint(
            ["job_id"], ["jobs.id"], name="job_attempts_job_id_fkey", ondelete="CASCADE"
        ),
        sa.UniqueConstraint("job_id", "attempt_number", name="job_attempts_unique"),
    )

    op.create_table(
        "workers",
        sa.Column("id", sa.String(128), nullable=False),
        sa.Column("hostname", sa.String(255), nullable=False),
        sa.Column("pid", sa.Integer(), nullable=False),
        sa.Column("queues", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column(
            "status", _enum("worker_status"), nullable=False, server_default=sa.text("'alive'")
        ),
        sa.Column("current_job_id", sa.Uuid(), nullable=True),
        sa.Column("started_at", _tstz(), nullable=False, server_default=sa.func.now()),
        sa.Column("last_heartbeat_at", _tstz(), nullable=False, server_default=sa.func.now()),
        sa.Column("stopped_at", _tstz(), nullable=True),
        sa.Column("succeeded_count", sa.BigInteger(), nullable=False, server_default=sa.text("0")),
        sa.Column("failed_count", sa.BigInteger(), nullable=False, server_default=sa.text("0")),
        sa.PrimaryKeyConstraint("id", name="workers_pkey"),
    )
    op.create_index(
        "workers_heartbeat_idx",
        "workers",
        ["last_heartbeat_at"],
        postgresql_where=sa.text("status <> 'dead'"),
    )

    op.create_table(
        "dead_letters",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),  # bigserial
        sa.Column("job_id", sa.Uuid(), nullable=False),
        sa.Column("queue", sa.String(100), nullable=False),
        sa.Column("job_type", sa.String(100), nullable=False),
        sa.Column("reason", sa.String(50), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("final_error", postgresql.JSONB(), nullable=True),
        sa.Column("dead_lettered_at", _tstz(), nullable=False, server_default=sa.func.now()),
        sa.Column("replayed_at", _tstz(), nullable=True),
        sa.Column("replayed_by", sa.String(255), nullable=True),
        sa.PrimaryKeyConstraint("id", name="dead_letters_pkey"),
        sa.ForeignKeyConstraint(
            ["job_id"], ["jobs.id"], name="dead_letters_job_id_fkey", ondelete="CASCADE"
        ),
    )
    op.create_index(
        "dead_letters_active_idx",
        "dead_letters",
        [sa.text("dead_lettered_at DESC")],
        postgresql_where=sa.text("replayed_at IS NULL"),
    )
    op.create_index("dead_letters_job_idx", "dead_letters", ["job_id"])


def downgrade() -> None:
    op.drop_table("dead_letters")
    op.drop_table("workers")
    op.drop_table("job_attempts")
    op.execute("DROP TRIGGER IF EXISTS jobs_set_updated_at ON jobs")
    op.drop_table("jobs")
    op.execute("DROP FUNCTION IF EXISTS set_updated_at()")
    bind = op.get_bind()
    for name in ("worker_status", "attempt_outcome", "job_status"):
        postgresql.ENUM(name=name).drop(bind, checkfirst=True)
