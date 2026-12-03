"""Environment configuration.

Every setting is read from an environment variable of the same name in upper
case (``DATABASE_URL``, ``LEASE_SECONDS``, ...) or from a local ``.env`` file.
Every value has a default that works against the Docker Compose services on
localhost. ``.env.example`` at the repository root documents them all.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
LogFormat = Literal["json", "console"]

_PLAIN_SCHEMES = ("postgresql://", "postgres://")
_PSYCOPG_SCHEME = "postgresql+psycopg://"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # --- Connections -----------------------------------------------------------
    database_url: str = Field(
        default="postgresql+psycopg://queueforge:queueforge@localhost:5432/queueforge",
        description="SQLAlchemy URL. A plain postgresql:// scheme is rewritten to psycopg 3.",
    )
    redis_url: str = "redis://localhost:6379/0"
    db_pool_size: int = Field(default=5, ge=1)
    db_connect_timeout_seconds: int = Field(default=5, ge=1)
    redis_socket_timeout_seconds: float = Field(default=5.0, gt=0)
    health_probe_timeout_seconds: float = Field(default=2.0, gt=0)

    # --- Logging ---------------------------------------------------------------
    log_level: LogLevel = "INFO"
    log_format: LogFormat = "json"

    # --- Job processing (docs/03-queue-semantics.md, docs/04-failure-and-retry-semantics.md)
    default_max_attempts: int = Field(default=5, ge=1, le=50)
    backoff_base_seconds: float = Field(default=2.0, gt=0)
    backoff_cap_seconds: float = Field(default=300.0, gt=0)
    lease_seconds: int = Field(default=60, ge=5)
    worker_heartbeat_seconds: int = Field(default=5, ge=1)
    pending_grace_seconds: int = Field(default=10, ge=1)
    queued_timeout_seconds: int = Field(default=600, ge=1)
    worker_dead_after_seconds: int = Field(
        default=30,
        ge=2,
        description="A worker whose heartbeat is older than this is marked dead (rows only).",
    )
    consumer_prune_idle_seconds: int = Field(
        default=86400,
        ge=60,
        description="Empty consumers idle this long, whose worker is gone, are deleted.",
    )
    scheduler_tick_seconds: float = Field(default=1.0, gt=0)
    scheduler_batch_size: int = Field(
        default=100,
        ge=1,
        le=1000,
        description="Jobs locked per sweep transaction; workers claiming them wait for it.",
    )

    # --- Worker -----------------------------------------------------------------
    worker_queues: str = Field(
        default="default", description="Comma-separated queue names this worker consumes."
    )
    worker_block_ms: int = Field(
        default=2000,
        ge=100,
        description="XREADGROUP BLOCK time; also how long shutdown waits for an idle worker.",
    )
    worker_handler_modules: str = Field(
        default="queueforge.worker.builtin_handlers",
        description="Comma-separated modules imported at worker start to register handlers.",
    )

    # --- Health checks (docs/06 M5) ------------------------------------------------
    liveness_file: str | None = Field(
        default=None,
        description="Touched after every worker heartbeat and scheduler tick, for "
        "`python -m queueforge.healthcheck`. Unset: no file.",
    )

    @field_validator("database_url")
    @classmethod
    def _force_psycopg_driver(cls, value: str) -> str:
        """SQLAlchemy's bare ``postgresql://`` means psycopg2, which we do not ship."""
        for scheme in _PLAIN_SCHEMES:
            if value.startswith(scheme):
                return _PSYCOPG_SCHEME + value[len(scheme) :]
        return value

    @field_validator("log_level", "log_format", mode="before")
    @classmethod
    def _normalise_case(cls, value: object, info: object) -> object:
        if not isinstance(value, str):
            return value
        field = getattr(info, "field_name", "")
        return value.upper() if field == "log_level" else value.lower()

    @model_validator(mode="after")
    def _check_backoff_bounds(self) -> Settings:
        if self.backoff_cap_seconds < self.backoff_base_seconds:
            raise ValueError("BACKOFF_CAP_SECONDS must be >= BACKOFF_BASE_SECONDS")
        return self

    @model_validator(mode="after")
    def _check_liveness_intervals(self) -> Settings:
        # At least two missed heartbeats before a worker is called dead (docs/06 M4).
        if self.worker_dead_after_seconds < 2 * self.worker_heartbeat_seconds:
            raise ValueError("WORKER_DEAD_AFTER_SECONDS must be >= 2 * WORKER_HEARTBEAT_SECONDS")
        return self

    @model_validator(mode="after")
    def _check_block_fits_in_socket_timeout(self) -> Settings:
        # A blocking XREADGROUP keeps the socket silent for the whole block time;
        # a shorter socket timeout would turn every idle poll into an error.
        if self.worker_block_ms / 1000 >= self.redis_socket_timeout_seconds:
            raise ValueError("WORKER_BLOCK_MS must be below REDIS_SOCKET_TIMEOUT_SECONDS")
        return self

    @property
    def worker_queue_list(self) -> list[str]:
        return _split_csv(self.worker_queues)

    @property
    def worker_handler_module_list(self) -> list[str]:
        return _split_csv(self.worker_handler_modules)


def _split_csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Process-wide settings, read once. Tests build ``Settings(...)`` directly."""
    return Settings()
