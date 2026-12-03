from __future__ import annotations

import random

import pytest

from queueforge.domain.job import JobStatus
from queueforge.domain.retry import (
    DEAD_LETTER_REASON_MAX_ATTEMPTS,
    BackoffPolicy,
    FailureKind,
    decide_after_failure,
)


class FixedRng(random.Random):
    """``uniform(lo, hi)`` returns lo, hi or the midpoint, so bounds are observable."""

    def __init__(self, pick: str) -> None:
        super().__init__(0)
        self.pick = pick

    def uniform(self, a: float, b: float) -> float:
        return {"low": a, "high": b, "mid": (a + b) / 2}[self.pick]


DEFAULT = BackoffPolicy(base_seconds=2.0, cap_seconds=300.0)

# docs/04 section 4.3: raw(n) = min(300, 2 * 2**(n-1)).
EXPECTED_RAW = {
    1: 2,
    2: 4,
    3: 8,
    4: 16,
    5: 32,
    6: 64,
    7: 128,
    8: 256,
    9: 300,
    10: 300,
    11: 300,
    12: 300,
}


@pytest.mark.parametrize(("attempt", "raw"), sorted(EXPECTED_RAW.items()))
def test_raw_delay_doubles_then_caps(attempt: int, raw: float) -> None:
    assert DEFAULT.raw_delay(attempt) == raw


@pytest.mark.parametrize("attempt", range(1, 13))
def test_delay_has_equal_jitter_bounds(attempt: int) -> None:
    raw = EXPECTED_RAW[attempt]
    assert DEFAULT.delay(attempt, FixedRng("low")) == raw / 2
    assert DEFAULT.delay(attempt, FixedRng("high")) == raw


@pytest.mark.parametrize("attempt", range(1, 13))
def test_real_random_delays_stay_in_bounds(attempt: int) -> None:
    rng = random.Random(attempt)
    raw = EXPECTED_RAW[attempt]
    for _ in range(200):
        assert raw / 2 <= DEFAULT.delay(attempt, rng) <= raw


def test_huge_attempt_numbers_do_not_overflow() -> None:
    assert DEFAULT.raw_delay(10_000) == 300.0


@pytest.mark.parametrize("attempt", [0, -1])
def test_attempts_start_at_one(attempt: int) -> None:
    with pytest.raises(ValueError, match="failed_attempts"):
        DEFAULT.raw_delay(attempt)


@pytest.mark.parametrize(
    ("base", "cap", "message"),
    [(0, 10, "base_seconds"), (-1, 10, "base_seconds"), (10, 5, "cap_seconds")],
)
def test_policy_validates_its_bounds(base: float, cap: float, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        BackoffPolicy(base_seconds=base, cap_seconds=cap)


# --- decide_after_failure: the four branches of docs/04 section 4.4 ------------


def test_non_retryable_fails_immediately_even_with_budget_left() -> None:
    decision = decide_after_failure(FailureKind.NON_RETRYABLE, 1, 5, DEFAULT)
    assert decision.status is JobStatus.FAILED
    assert decision.delay_seconds is None
    assert decision.dead_letter_reason is None


def test_retryable_with_budget_left_is_retried_after_backoff() -> None:
    decision = decide_after_failure(FailureKind.RETRYABLE, 3, 5, DEFAULT, FixedRng("high"))
    assert decision.status is JobStatus.RETRYING
    assert decision.delay_seconds == 8.0
    assert decision.dead_letter_reason is None


def test_lost_attempt_with_budget_left_is_retried_like_a_retryable_error() -> None:
    decision = decide_after_failure(FailureKind.LOST, 1, 5, DEFAULT, FixedRng("low"))
    assert decision.status is JobStatus.RETRYING
    assert decision.delay_seconds == 1.0


@pytest.mark.parametrize("kind", [FailureKind.RETRYABLE, FailureKind.LOST])
def test_exhausted_budget_dead_letters(kind: FailureKind) -> None:
    decision = decide_after_failure(kind, 5, 5, DEFAULT)
    assert decision.status is JobStatus.DEAD_LETTERED
    assert decision.dead_letter_reason == DEAD_LETTER_REASON_MAX_ATTEMPTS
    assert decision.delay_seconds is None


def test_single_attempt_jobs_dead_letter_on_first_retryable_failure() -> None:
    decision = decide_after_failure(FailureKind.RETRYABLE, 1, 1, DEFAULT)
    assert decision.status is JobStatus.DEAD_LETTERED


def test_non_retryable_wins_over_an_exhausted_budget() -> None:
    decision = decide_after_failure(FailureKind.NON_RETRYABLE, 5, 5, DEFAULT)
    assert decision.status is JobStatus.FAILED


@pytest.mark.parametrize(("attempts", "max_attempts"), [(0, 5), (1, 0)])
def test_decision_inputs_are_validated(attempts: int, max_attempts: int) -> None:
    with pytest.raises(ValueError, match="attempts"):
        decide_after_failure(FailureKind.RETRYABLE, attempts, max_attempts, DEFAULT)
