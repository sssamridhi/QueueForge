"""FastAPI application factory.

Run with::

    uvicorn queueforge.api.app:create_app --factory --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from queueforge import __version__, events
from queueforge.api.errors import install_error_handlers
from queueforge.api.routes import dead_letters, health, jobs
from queueforge.config import Settings, get_settings
from queueforge.logging import configure_logging
from queueforge.persistence.db import create_engine_from_settings, create_session_factory
from queueforge.queue.redis_client import create_redis_client
from queueforge.queue.redis_streams import RedisStreamsQueue

log = structlog.get_logger("queueforge.api")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings if settings is not None else get_settings()
    configure_logging(settings.log_level, settings.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = settings
        app.state.engine = create_engine_from_settings(settings)
        app.state.session_factory = create_session_factory(app.state.engine)
        app.state.redis = create_redis_client(settings)
        app.state.queue = RedisStreamsQueue(app.state.redis)
        log.info(events.API_STARTED, version=__version__, log_format=settings.log_format)
        try:
            yield
        finally:
            app.state.engine.dispose()
            app.state.redis.close()
            log.info(events.API_STOPPED)

    app = FastAPI(
        title="QueueForge",
        version=__version__,
        description="Distributed background-job processing platform.",
        lifespan=lifespan,
    )
    install_error_handlers(app)
    app.include_router(health.router)
    app.include_router(jobs.router)
    app.include_router(dead_letters.router)
    return app
