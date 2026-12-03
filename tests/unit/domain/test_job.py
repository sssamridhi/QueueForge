from __future__ import annotations

import pytest

from queueforge.domain.job import JobStatus, NewJob


@pytest.mark.parametrize("max_attempts", [0, 51, -1])
def test_new_job_rejects_out_of_range_attempts(max_attempts: int) -> None:
    with pytest.raises(ValueError, match="max_attempts"):
        NewJob(job_type="t", payload={}, max_attempts=max_attempts)


@pytest.mark.parametrize(("key", "fingerprint"), [("k", None), (None, "f" * 64)])
def test_idempotency_key_and_fingerprint_come_together(
    key: str | None, fingerprint: str | None
) -> None:
    with pytest.raises(ValueError, match="together"):
        NewJob(job_type="t", payload={}, idempotency_key=key, request_fingerprint=fingerprint)


def test_new_jobs_get_distinct_ids() -> None:
    assert NewJob(job_type="t", payload={}).id != NewJob(job_type="t", payload={}).id


def test_status_values_match_the_database_enum() -> None:
    assert [s.value for s in JobStatus] == [
        "PENDING",
        "QUEUED",
        "RUNNING",
        "SUCCEEDED",
        "FAILED",
        "RETRYING",
        "DEAD_LETTERED",
    ]
