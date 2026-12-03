"""FastAPI dependencies that hand out process-wide resources from ``app.state``.

Tests override these with ``app.dependency_overrides`` to substitute fakes at
the client boundary.

The accessors only read ``app.state``, so they are ``async def``: FastAPI runs a
plain ``def`` dependency in its thread pool, a thread handoff per dependency per
request for an attribute read. ``get_session`` stays ``def``: closing a session
can talk to the database.
"""

from __future__ import annotations

from collections.abc import Iterator

import redis
from fastapi import Request
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from queueforge.config import Settings
from queueforge.queue.protocol import Queue


async def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


async def get_engine(request: Request) -> Engine:
    engine: Engine = request.app.state.engine
    return engine


async def get_redis(request: Request) -> redis.Redis:
    client: redis.Redis = request.app.state.redis
    return client


def get_session(request: Request) -> Iterator[Session]:
    """One session per request. Services open their own transactions with ``begin()``."""
    factory: sessionmaker[Session] = request.app.state.session_factory
    with factory() as session:
        yield session


async def get_queue(request: Request) -> Queue:
    queue: Queue = request.app.state.queue
    return queue
