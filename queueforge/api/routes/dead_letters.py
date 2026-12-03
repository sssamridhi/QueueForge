"""``GET /dead-letters``: jobs that exhausted their retries (docs/04 section 4.5)."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy.orm import Session

from queueforge.api.deps import get_session
from queueforge.api.errors import ApiError
from queueforge.api.pagination import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    InvalidCursorError,
    decode_dead_letter_cursor,
    encode_dead_letter_cursor,
)
from queueforge.api.schemas import DeadLetterListOut, DeadLetterOut, ErrorOut
from queueforge.persistence.repositories import DeadLetterFilter
from queueforge.services import jobs as job_service

router = APIRouter(prefix="/dead-letters", tags=["dead letters"])


@router.get(
    "",
    response_model=DeadLetterListOut,
    summary="List active dead-letter entries, newest first",
    description=(
        "Jobs whose retryable failures used up `max_attempts`. Each entry carries the "
        "final error; `GET /jobs/{job_id}` has the full attempt history. Jobs that "
        "failed with a non-retryable error are `FAILED`, not dead-lettered."
    ),
    responses={400: {"model": ErrorOut, "description": "`invalid_cursor`"}},
)
def list_dead_letters(
    session: Annotated[Session, Depends(get_session)],
    job_type: Annotated[str | None, Query(max_length=100)] = None,
    queue: Annotated[str | None, Query(max_length=100)] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
    cursor: Annotated[str | None, Query(max_length=512)] = None,
) -> DeadLetterListOut:
    try:
        after = decode_dead_letter_cursor(cursor) if cursor else None
    except InvalidCursorError as exc:
        raise ApiError(status.HTTP_400_BAD_REQUEST, "invalid_cursor", str(exc)) from exc

    page = job_service.list_dead_letters(
        session, DeadLetterFilter(job_type=job_type, queue=queue), limit=limit, after=after
    )
    return DeadLetterListOut(
        items=[DeadLetterOut.from_domain(entry) for entry in page.items],
        next_cursor=(encode_dead_letter_cursor(page.next_position) if page.next_position else None),
    )
