"""The migration builds exactly the schema in docs/02, and the constraints hold."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError

from queueforge.config import Settings
from queueforge.persistence import migrate
from queueforge.persistence.models import Base

TABLES = {"jobs", "job_attempts", "workers", "dead_letters"}
ENUM_TYPES = {"job_status", "attempt_outcome", "worker_status"}


def _enum_types(engine: Engine) -> set[str]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT typname FROM pg_type WHERE typname = ANY(:names)"),
            {"names": list(ENUM_TYPES)},
        )
        return set(rows.scalars())


def test_migrations_round_trip_from_an_empty_schema(
    live_services: Settings, migrated_engine: Engine
) -> None:
    migrate.downgrade(live_services.database_url, "base")
    migrated_engine.dispose()
    assert set(inspect(migrated_engine).get_table_names()) <= {"alembic_version"}
    assert _enum_types(migrated_engine) == set()

    migrate.upgrade(live_services.database_url)
    migrated_engine.dispose()
    assert set(inspect(migrated_engine).get_table_names()) >= TABLES
    assert _enum_types(migrated_engine) == ENUM_TYPES


def test_orm_models_match_the_migrated_schema(migrated_engine: Engine) -> None:
    with migrated_engine.connect() as conn:
        context = MigrationContext.configure(conn, opts={"compare_type": True})
        differences = compare_metadata(context, Base.metadata)
    assert differences == []


def test_indexes_named_in_the_design_exist(migrated_engine: Engine) -> None:
    expected = {
        "jobs": {
            "jobs_idempotency_key_uq",
            "jobs_sweep_pending_idx",
            "jobs_sweep_retry_idx",
            "jobs_sweep_lease_idx",
            "jobs_sweep_queued_idx",
            "jobs_list_idx",
            "jobs_status_list_idx",
            "jobs_type_list_idx",
            "jobs_finished_idx",
        },
        "workers": {"workers_heartbeat_idx"},
        "dead_letters": {"dead_letters_active_idx", "dead_letters_job_idx"},
    }
    inspector = inspect(migrated_engine)
    for table, names in expected.items():
        assert names <= {index["name"] for index in inspector.get_indexes(table)}, table


# --- CHECK constraints -----------------------------------------------------------

LOCKED = {"locked_by": "w-1", "locked_at": "now()", "lease_expires_at": "now()"}


def _insert(engine: Engine, **columns: Any) -> None:
    values: dict[str, Any] = {"id": f"'{uuid.uuid4()}'", "job_type": "'t'", "payload": "'{}'"}
    for name, value in columns.items():
        values[name] = value if value == "now()" or isinstance(value, int) else f"'{value}'"
    sql = f"INSERT INTO jobs ({', '.join(values)}) VALUES ({', '.join(map(str, values.values()))})"
    with engine.begin() as conn:
        conn.execute(text(sql))


@pytest.mark.parametrize(
    ("columns", "constraint"),
    [
        ({"max_attempts": 0}, "jobs_max_attempts_ck"),
        ({"max_attempts": 51}, "jobs_max_attempts_ck"),
        ({"attempts": 6, "max_attempts": 5}, "jobs_attempts_ck"),
        ({"attempts": -1}, "jobs_attempts_ck"),
        ({"status": "RUNNING"}, "jobs_running_lock_ck"),
        ({"status": "RUNNING", "locked_by": "w-1", "locked_at": "now()"}, "jobs_running_lock_ck"),
        ({"status": "QUEUED", **LOCKED}, "jobs_running_lock_ck"),
        ({"status": "RETRYING"}, "jobs_retrying_sched_ck"),
        ({"status": "SUCCEEDED"}, "jobs_terminal_finished_ck"),
        ({"status": "DEAD_LETTERED"}, "jobs_terminal_finished_ck"),
        ({"status": "PENDING", "finished_at": "now()"}, "jobs_terminal_finished_ck"),
    ],
)
def test_check_constraints_reject_invalid_rows(
    clean_db: Engine, columns: dict[str, Any], constraint: str
) -> None:
    with pytest.raises(IntegrityError) as info:
        _insert(clean_db, **columns)
    assert info.value.orig is not None
    assert info.value.orig.diag.constraint_name == constraint  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "columns",
    [
        {"status": "PENDING"},
        {"status": "QUEUED"},
        {"status": "RUNNING", "attempts": 1, **LOCKED},
        {"status": "RETRYING", "attempts": 1, "scheduled_at": "now()"},
        {"status": "SUCCEEDED", "attempts": 1, "finished_at": "now()"},
        {"status": "FAILED", "attempts": 1, "finished_at": "now()"},
        {"status": "DEAD_LETTERED", "attempts": 5, "finished_at": "now()"},
    ],
)
def test_valid_rows_for_every_status_are_accepted(
    clean_db: Engine, columns: dict[str, Any]
) -> None:
    _insert(clean_db, **columns)


def test_one_attempt_row_per_attempt_number(clean_db: Engine) -> None:
    job_id = uuid.uuid4()
    _insert(clean_db, id=str(job_id))
    attempt = text(
        "INSERT INTO job_attempts (job_id, attempt_number, worker_id) VALUES (:j, 1, 'w')"
    )
    with clean_db.begin() as conn:
        conn.execute(attempt, {"j": job_id})
    with pytest.raises(IntegrityError) as info, clean_db.begin() as conn:
        conn.execute(attempt, {"j": job_id})
    assert info.value.orig.diag.constraint_name == "job_attempts_unique"  # type: ignore[union-attr]


def test_updated_at_is_maintained_by_the_database(clean_db: Engine) -> None:
    job_id = uuid.uuid4()
    _insert(clean_db, id=str(job_id))
    read = text("SELECT created_at, updated_at FROM jobs WHERE id = :id")
    with clean_db.connect() as conn:
        created_at, updated_at = conn.execute(read, {"id": job_id}).one()
    assert updated_at == created_at

    with clean_db.begin() as conn:
        conn.execute(text("UPDATE jobs SET job_type = 'u' WHERE id = :id"), {"id": job_id})
    with clean_db.connect() as conn:
        _, touched = conn.execute(read, {"id": job_id}).one()
    assert touched > updated_at


def test_deleting_a_job_cascades_to_its_history(clean_db: Engine) -> None:
    job_id = uuid.uuid4()
    _insert(clean_db, id=str(job_id))
    with clean_db.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO job_attempts (job_id, attempt_number, worker_id) VALUES (:j, 1, 'w')"
            ),
            {"j": job_id},
        )
        conn.execute(
            text(
                "INSERT INTO dead_letters (job_id, queue, job_type, reason, attempts) "
                "VALUES (:j, 'default', 't', 'max_attempts_exceeded', 1)"
            ),
            {"j": job_id},
        )
        conn.execute(text("DELETE FROM jobs WHERE id = :j"), {"j": job_id})
    with clean_db.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM job_attempts")).scalar() == 0
        assert conn.execute(text("SELECT count(*) FROM dead_letters")).scalar() == 0
