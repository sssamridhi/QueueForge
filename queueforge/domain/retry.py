"""Retry policy: backoff schedule and the decision after a failed attempt.

See docs/04-failure-and-retry-semantics.md sections 4.3 and 4.4.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from enum import Enum

from queueforge.domain.job import JobStatus

DEAD_LETTER_REASON_MAX_ATTEMPTS = "max_attempts_exceeded"

# 2**62 already dwarfs any sane cap; stop exponentiating there to keep floats finite.
_MAX_EXPONENT = 62


@dataclass(frozen=True)
class BackoffPolicy:
    """Exponential backoff with equal jitter.

    ``raw(n) = min(cap, base * 2**(n-1))`` for ``n`` failed attempts so far, and
    the delay is drawn uniformly from ``[raw/2, raw]``. The floor prevents an
    immediate hammer-retry; the spread breaks up thundering herds.
    """

    base_seconds: float = 2.0
    cap_seconds: float = 300.0

    def __post_init__(self) -> None:
        if self.base_seconds <= 0:
            raise ValueError("base_seconds must be positive")
        if self.cap_seconds < self.base_seconds:
            raise ValueError("cap_seconds must be >= base_seconds")

    def raw_delay(self, failed_attempts: int) -> float:
        if failed_attempts < 1:
            raise ValueError(f"failed_attempts must be >= 1, got {failed_attempts}")
        exponent = min(failed_attempts - 1, _MAX_EXPONENT)
        return float(min(self.cap_seconds, self.base_seconds * 2**exponent))

    def delay(self, failed_attempts: int, rng: random.Random | None = None) -> float:
        raw = self.raw_delay(failed_attempts)
        uniform = (rng or random).uniform
        return uniform(raw / 2, raw)


class FailureKind(str, Enum):
    RETRYABLE = "retryable"
    NON_RETRYABLE = "non_retryable"
    # The lease expired without an outcome: worker crash, SIGKILL, starved lease
    # thread. Retried like a retryable error; the attempt row records "lost".
    LOST = "lost"


@dataclass(frozen=True)
class RetryDecision:
    status: JobStatus
    delay_seconds: float | None = None
    dead_letter_reason: str | None = None


def decide_after_failure(
    kind: FailureKind,
    attempts: int,
    max_attempts: int,
    policy: BackoffPolicy,
    rng: random.Random | None = None,
) -> RetryDecision:
    """What happens to a job whose attempt number ``attempts`` just failed.

    ``attempts`` counts attempts *started*, lost ones included, so a job that
    keeps losing its lease still runs out of budget.
    """
    if attempts < 1:
        raise ValueError(f"attempts must be >= 1, got {attempts}")
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")

    if kind is FailureKind.NON_RETRYABLE:
        return RetryDecision(status=JobStatus.FAILED)
    if attempts >= max_attempts:
        return RetryDecision(
            status=JobStatus.DEAD_LETTERED, dead_letter_reason=DEAD_LETTER_REASON_MAX_ATTEMPTS
        )
    return RetryDecision(status=JobStatus.RETRYING, delay_seconds=policy.delay(attempts, rng))
