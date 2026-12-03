from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from queueforge.config import Settings, get_settings


def test_defaults_work_against_local_compose(settings: Settings) -> None:
    assert (
        settings.database_url
        == "postgresql+psycopg://queueforge:queueforge@localhost:5432/queueforge"
    )
    assert settings.redis_url == "redis://localhost:6379/0"
    assert settings.health_probe_timeout_seconds == 2.0
    assert settings.log_level == "INFO"
    assert settings.log_format == "json"
    assert settings.default_max_attempts == 5
    assert settings.lease_seconds == 60
    assert settings.pending_grace_seconds == 10
    assert settings.queued_timeout_seconds == 600
    assert settings.backoff_base_seconds == 2.0
    assert settings.backoff_cap_seconds == 300.0


def test_environment_overrides_defaults(clean_env: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://u:p@db.internal:5433/qf")
    monkeypatch.setenv("REDIS_URL", "redis://cache.internal:6380/2")
    monkeypatch.setenv("LEASE_SECONDS", "120")
    monkeypatch.setenv("LOG_LEVEL", "debug")
    monkeypatch.setenv("LOG_FORMAT", "Console")

    settings = Settings(_env_file=None)

    assert settings.database_url == "postgresql+psycopg://u:p@db.internal:5433/qf"
    assert settings.redis_url == "redis://cache.internal:6380/2"
    assert settings.lease_seconds == 120
    assert settings.log_level == "DEBUG"
    assert settings.log_format == "console"


@pytest.mark.parametrize(
    "given",
    ["postgresql://u:p@h/db", "postgres://u:p@h/db", "postgresql+psycopg://u:p@h/db"],
)
def test_database_url_always_uses_psycopg3_driver(clean_env: None, given: str) -> None:
    settings = Settings(_env_file=None, database_url=given)
    assert settings.database_url == "postgresql+psycopg://u:p@h/db"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("LEASE_SECONDS", "abc"),
        ("LEASE_SECONDS", "1"),  # below the minimum of 5
        ("DEFAULT_MAX_ATTEMPTS", "0"),
        ("DEFAULT_MAX_ATTEMPTS", "51"),
        ("LOG_LEVEL", "LOUD"),
        ("LOG_FORMAT", "xml"),
        ("SCHEDULER_TICK_SECONDS", "0"),
        ("HEALTH_PROBE_TIMEOUT_SECONDS", "0"),
    ],
)
def test_invalid_values_are_rejected(
    clean_env: None, monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_backoff_cap_must_not_be_below_base(clean_env: None) -> None:
    with pytest.raises(ValidationError, match="BACKOFF_CAP_SECONDS"):
        Settings(_env_file=None, backoff_base_seconds=10, backoff_cap_seconds=5)


def test_dotenv_file_is_read_from_working_directory(
    clean_env: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / ".env").write_text("LEASE_SECONDS=90\nLOG_FORMAT=console\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    settings = Settings()

    assert settings.lease_seconds == 90
    assert settings.log_format == "console"


def test_get_settings_is_cached(clean_env: None) -> None:
    get_settings.cache_clear()
    try:
        assert get_settings() is get_settings()
    finally:
        get_settings.cache_clear()


def test_liveness_defaults(settings: Settings) -> None:
    assert settings.worker_dead_after_seconds == 30
    assert settings.consumer_prune_idle_seconds == 86400


def test_dead_after_must_cover_two_heartbeats(clean_env: None) -> None:
    with pytest.raises(ValidationError, match="WORKER_DEAD_AFTER_SECONDS"):
        Settings(_env_file=None, worker_heartbeat_seconds=10, worker_dead_after_seconds=15)


ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("document", [".env.example", "docs/configuration.md"])
def test_every_setting_is_documented(document: str) -> None:
    text = (ROOT / document).read_text(encoding="utf-8")
    missing = [name.upper() for name in Settings.model_fields if name.upper() not in text]
    assert missing == [], f"{document} does not mention {missing}"
