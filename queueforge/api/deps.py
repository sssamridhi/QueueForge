"""FastAPI dependencies that hand out process-wide resources from ``app.state``.

Tests override these with ``app.dependency_overrides`` to substitute fakes at
the client boundary.
"""

from __future__ import annotations

import redis
from fastapi import Request
from sqlalchemy.engine import Engine

from queueforge.config import Settings


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_engine(request: Request) -> Engine:
    engine: Engine = request.app.state.engine
    return engine


def get_redis(request: Request) -> redis.Redis:
    client: redis.Redis = request.app.state.redis
    return client
