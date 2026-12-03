from __future__ import annotations

import os
from collections.abc import Iterator

import pytest
import structlog

from queueforge.config import Settings
from queueforge.persistence import db
from queueforge.persistence.db import create_engine_from_settings
from queueforge.queue import redis_client
from queueforge.queue.redis_client import create_redis_client

_SETTINGS_ENV_VARS = [name.upper() for name in Settings.model_fields]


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


@pytest.fixture(scope="session")
def live_settings() -> Settings:
    """Settings for the live services: environment (CI) or .env / defaults (local Compose)."""
    return Settings()


@pytest.fixture(scope="session")
def live_services(live_settings: Settings) -> Settings:
    """Skip locally when Postgres or Redis is unreachable; fail in CI (``CI`` env var set)."""
    problems: list[str] = []
    # Short timeouts only for this reachability check, so a local run without
    # Docker skips in a couple of seconds instead of waiting on default timeouts.
    probe_settings = live_settings.model_copy(
        update={"db_connect_timeout_seconds": 2, "redis_socket_timeout_seconds": 2.0}
    )

    engine = create_engine_from_settings(probe_settings)
    try:
        db.ping(engine)
    except Exception as exc:
        problems.append(f"postgres: {type(exc).__name__}")
    finally:
        engine.dispose()

    client = create_redis_client(probe_settings)
    try:
        redis_client.ping(client)
    except Exception as exc:
        problems.append(f"redis: {type(exc).__name__}")
    finally:
        client.close()

    if problems:
        message = "live services unreachable: " + "; ".join(problems)
        if os.environ.get("CI"):
            pytest.fail(message)
        pytest.skip(message + ". Start them with: docker compose up -d postgres redis")
    return live_settings
