from __future__ import annotations

import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query, Response, status
from sqlalchemy.orm import Session

from queueforge.api.deps import get_queue, get_session, get_settings
from queueforge.api.errors import ApiError
from queueforge.api.pagination import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    InvalidCursorError,
    decode_cursor,
    encode_cursor,
)
from queueforge.api.schemas import (
    ErrorOut,
    JobCreate,
    JobDetailOut,
    JobListOut,
    JobOut,
)
from queueforge.config import Settings
from queueforge.domain.job import JobStatus
from queueforge.persistence.repositories import JobFilter
from queueforge.queue.protocol import Queue
from queueforge.services import jobs as job_service

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=JobOut,
    summary="Submit a job",
    responses={
        200: {
            "model": JobOut,
            "description": "Idempotent replay: this `Idempotency-Key` already created this job. "
            "Header `Idempotent-Replayed: true`.",
        },
        422: {
            "model": ErrorOut,
            "description": "`idempotency_key_reused`: the key was used for a different request "
            "(or the body failed validation).",
        },
    },
)
def submit_job(
    body: JobCreate,
    response: Response,
    session: Annotated[Session, Depends(get_session)],
    queue: Annotated[Queue, Depends(get_queue)],
    settings: Annotated[Settings, Depends(get_settings)],
    idempotency_key: Annotated[
        str | None,
        Header(
            alias="Idempotency-Key",
            min_length=1,
            max_length=255,
            description="Makes retries of this request safe: the same key and the same body "
            "return the original job instead of creating another.",
        ),
    ] = None,
) -> JobOut:
    command = job_service.SubmitJobCommand(
        job_type=body.job_type,
        payload=body.payload,
        queue=body.queue,
        max_attempts=body.max_attempts,
        idempotency_key=idempotency_key,
    )
    try:
        result = job_service.submit_job(
            session, queue, command, default_max_attempts=settings.default_max_attempts
        )
    except job_service.IdempotencyKeyReusedError as exc:
        raise ApiError(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "idempotency_key_reused",
            "This Idempotency-Key was already used for a request with a different body.",
            {"existing_job_id": str(exc.existing_job_id)},
        ) from exc

    response.headers["Location"] = f"/jobs/{result.job.id}"
    if not result.created:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotent-Replayed"] = "true"
    return JobOut.from_domain(result.job)


@router.get(
    "/{job_id}",
    response_model=JobDetailOut,
    summary="Get a job and its attempt history",
    responses={404: {"model": ErrorOut, "description": "`job_not_found`"}},
)
def get_job(job_id: uuid.UUID, session: Annotated[Session, Depends(get_session)]) -> JobDetailOut:
    found = job_service.get_job(session, job_id)
    if found is None:
        raise ApiError(status.HTTP_404_NOT_FOUND, "job_not_found", f"No job with id {job_id}.")
    job, attempts = found
    return JobDetailOut.from_domain_with_attempts(job, attempts)


@router.get(
    "",
    response_model=JobListOut,
    summary="List jobs, newest first",
    responses={400: {"model": ErrorOut, "description": "`invalid_cursor`"}},
)
def list_jobs(
    session: Annotated[Session, Depends(get_session)],
    status_filter: Annotated[
        list[JobStatus] | None,
        Query(alias="status", description="Repeat to match any of several statuses."),
    ] = None,
    job_type: Annotated[str | None, Query(max_length=100)] = None,
    queue: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    cursor: Annotated[str | None, Query(max_length=512)] = None,
) -> JobListOut:
    try:
        after = decode_cursor(cursor) if cursor else None
    except InvalidCursorError as exc:
        raise ApiError(status.HTTP_400_BAD_REQUEST, "invalid_cursor", str(exc)) from exc

    page = job_service.list_jobs(
        session,
        JobFilter(statuses=tuple(status_filter or ()), job_type=job_type, queue=queue),
        limit=limit,
        after=after,
    )
    return JobListOut(
        items=[JobOut.from_domain(job) for job in page.items],
        next_cursor=encode_cursor(page.next_position) if page.next_position else None,
    )
