"""Database engine and session construction, and a liveness probe."""

from __future__ import annotations

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from queueforge.config import Settings


def create_engine_from_settings(settings: Settings) -> Engine:
    """Build the process-wide engine. Connections are opened lazily on first use."""
    return create_engine(
        settings.database_url,
        pool_size=settings.db_pool_size,
        pool_pre_ping=True,
        connect_args={"connect_timeout": settings.db_connect_timeout_seconds},
    )


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Sessions never auto-begin work the caller did not ask for: use ``session.begin()``.

    ``expire_on_commit=False`` because repositories convert rows to domain objects
    inside the transaction and nothing touches ORM instances after commit.
    """
    return sessionmaker(bind=engine, expire_on_commit=False)


def ping(engine: Engine) -> None:
    """Raise if the database cannot answer a trivial query."""
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
