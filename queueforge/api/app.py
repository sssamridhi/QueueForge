"""FastAPI application factory.

Run with::

    uvicorn queueforge.api.app:create_app --factory --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from queueforge import __version__
from queueforge.api.routes import health
from queueforge.config import Settings, get_settings
from queueforge.logging import configure_logging
from queueforge.persistence.db import create_engine_from_settings
from queueforge.queue.redis_client import create_redis_client

log = structlog.get_logger("queueforge.api")


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings if settings is not None else get_settings()
    configure_logging(settings.log_level, settings.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = settings
        app.state.engine = create_engine_from_settings(settings)
        app.state.redis = create_redis_client(settings)
        log.info("api.started", version=__version__, log_format=settings.log_format)
        try:
            yield
        finally:
            app.state.engine.dispose()
            app.state.redis.close()
            log.info("api.stopped")

    app = FastAPI(
        title="QueueForge",
        version=__version__,
        description="Distributed background-job processing platform.",
        lifespan=lifespan,
    )
    app.include_router(health.router)
    return app
