from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import pytest
import redis
import structlog
from sqlalchemy import create_engine, make_url, text
from sqlalchemy.engine import Engine

from queueforge.config import Settings
from queueforge.persistence import db
from queueforge.persistence.db import create_engine_from_settings
from queueforge.queue import redis_client
from queueforge.queue.redis_client import create_redis_client

_SETTINGS_ENV_VARS = [name.upper() for name in Settings.model_fields]
_INTEGRATION_DIR = Path(__file__).parent / "integration"

# Integration tests never touch the development database or Redis keyspace.
TEST_DATABASE_SUFFIX = "_test"
TEST_REDIS_DB = 15
TABLES = ("dead_letters", "job_attempts", "workers", "jobs")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Everything under tests/integration is marked ``integration`` automatically."""
    for item in items:
        if _INTEGRATION_DIR in item.path.parents:
            item.add_marker(pytest.mark.integration)


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every QueueForge environment variable so defaults are observable."""
    for name in _SETTINGS_ENV_VARS:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def settings(clean_env: None) -> Settings:
    """Default settings, ignoring both the environment and any local .env file."""
    return Settings(_env_file=None)


@pytest.fixture(autouse=True)
def _clear_log_context() -> Iterator[None]:
    structlog.contextvars.clear_contextvars()
    yield
    structlog.contextvars.clear_contextvars()


def _unreachable(settings: Settings) -> list[str]:
    """Live services that do not answer. Short timeouts: this only decides whether to skip."""
    quick = settings.model_copy(
        update={"db_connect_timeout_seconds": 2, "redis_socket_timeout_seconds": 2.0}
    )
    problems: list[str] = []

    engine = create_engine_from_settings(quick)
    try:
        db.ping(engine)
    except Exception as exc:
        problems.append(f"postgres: {type(exc).__name__}")
    finally:
        engine.dispose()

    client = create_redis_client(quick)
    try:
        redis_client.ping(client)
    except Exception as exc:
        problems.append(f"redis: {type(exc).__name__}")
    finally:
        client.close()
    return problems


def _ensure_database(admin_url: str, name: str) -> None:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        with engine.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :name"), {"name": name}
            ).scalar()
            if not exists:
                conn.execute(text(f'CREATE DATABASE "{name}"'))
    finally:
        engine.dispose()


@pytest.fixture(scope="session")
def live_services() -> Settings:
    """Settings for a dedicated test database and Redis DB on the live services.

    The database is ``<configured name>_test``, created if missing; Redis uses DB
    15. Skips locally when Postgres or Redis is unreachable; fails in CI (``CI``
    is set) so a broken service container can never pass as "skipped".
    """
    base = Settings()
    problems = _unreachable(base)
    if problems:
        message = "live services unreachable: " + "; ".join(problems)
        if os.environ.get("CI"):
            pytest.fail(message)
        pytest.skip(message + ". Start them with: docker compose up -d postgres redis")

    base_url = make_url(base.database_url)
    test_db = f"{base_url.database}{TEST_DATABASE_SUFFIX}"
    _ensure_database(base.database_url, test_db)

    redis_url = make_url(base.redis_url).set(database=str(TEST_REDIS_DB))
    return base.model_copy(
        update={
            "database_url": base_url.set(database=test_db).render_as_string(hide_password=False),
            "redis_url": redis_url.render_as_string(hide_password=False),
        }
    )


@pytest.fixture(scope="session")
def migrated_engine(live_services: Settings) -> Iterator[Engine]:
    """Engine on the test database, migrated from an empty schema once per session."""
    from queueforge.persistence import migrate

    engine = create_engine_from_settings(live_services)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    migrate.upgrade(live_services.database_url)
    yield engine
    engine.dispose()


@pytest.fixture
def clean_db(migrated_engine: Engine) -> Engine:
    """Empty every table before the test. The schema itself is left alone."""
    with migrated_engine.begin() as conn:
        conn.execute(text(f"TRUNCATE {', '.join(TABLES)} RESTART IDENTITY CASCADE"))
    return migrated_engine


@pytest.fixture
def clean_redis(live_services: Settings) -> Iterator[redis.Redis]:
    """A client on the test Redis DB, flushed before the test."""
    client = create_redis_client(live_services)
    client.flushdb()
    yield client
    client.close()
