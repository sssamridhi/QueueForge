from __future__ import annotations

from typing import Annotated

import redis
from fastapi import APIRouter, Depends, Response
from sqlalchemy.engine import Engine

from queueforge.api.deps import get_engine, get_redis, get_settings
from queueforge.api.health import HealthReport, build_report
from queueforge.config import Settings

router = APIRouter(tags=["operations"])


@router.get(
    "/health",
    response_model=HealthReport,
    responses={503: {"model": HealthReport, "description": "PostgreSQL unreachable"}},
    summary="Liveness of the API and its dependencies",
)
def health(
    response: Response,
    engine: Annotated[Engine, Depends(get_engine)],
    client: Annotated[redis.Redis, Depends(get_redis)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> HealthReport:
    report = build_report(engine, client, settings.health_probe_timeout_seconds)
    response.status_code = report.http_status
    return report
