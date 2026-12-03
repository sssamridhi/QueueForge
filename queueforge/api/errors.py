"""Application errors and their JSON envelope: ``{"error": {"code", "message", "details"}}``.

Request validation failures keep FastAPI's standard 422 shape (``{"detail": [...]}``),
which clients and generated SDKs already understand, but without echoing the
submitted input back. FastAPI's default handler includes it, which both bloats
responses for 64 KiB payloads and turns a payload containing NaN (rejected by
validation) into a 500, because NaN cannot be encoded in the JSON error body.

A database that cannot be reached, or a pool that cannot hand out a connection
in time, is a ``503`` with ``Retry-After`` (docs/04 crash matrix row 11), not a
``500``: the request did not happen, or (for ``POST /jobs``) happened exactly
once, so a client retrying with the same ``Idempotency-Key`` is always safe.
"""

from __future__ import annotations

from typing import Any

import structlog
from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from queueforge import events
from queueforge.api.schemas import ErrorBody, ErrorOut

log = structlog.get_logger("queueforge.api")

DATABASE_RETRY_AFTER_SECONDS = 1


class ApiError(Exception):
    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.details = details


async def _handle_api_error(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, ApiError)
    body = ErrorOut(error=ErrorBody(code=exc.code, message=exc.message, details=exc.details))
    return JSONResponse(status_code=exc.status_code, content=body.model_dump(mode="json"))


async def _handle_validation_error(_: Request, exc: Exception) -> JSONResponse:
    assert isinstance(exc, RequestValidationError)
    detail = [
        {"type": error["type"], "loc": list(error["loc"]), "msg": error["msg"]}
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, content={"detail": detail}
    )


async def _handle_database_unavailable(request: Request, exc: Exception) -> JSONResponse:
    # The driver's message can carry host names and SQL; log it, never return it.
    log.warning(
        events.API_DATABASE_UNAVAILABLE,
        path=request.url.path,
        method=request.method,
        error_type=type(exc).__name__,
        error=str(exc).splitlines()[0][:500] if str(exc) else "",
    )
    body = ErrorOut(
        error=ErrorBody(
            code="database_unavailable",
            message=(
                "The database is unavailable. Retry shortly; resubmitting a job with the "
                "same Idempotency-Key cannot create a duplicate."
            ),
            details=None,
        )
    )
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content=body.model_dump(mode="json"),
        headers={"Retry-After": str(DATABASE_RETRY_AFTER_SECONDS)},
    )


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ApiError, _handle_api_error)
    app.add_exception_handler(RequestValidationError, _handle_validation_error)
    for exc_type in (OperationalError, InterfaceError, PoolTimeoutError):
        app.add_exception_handler(exc_type, _handle_database_unavailable)
