from __future__ import annotations

import itertools

import pytest

from queueforge.domain.job import TERMINAL_STATUSES, JobStatus
from queueforge.domain.state_machine import (
    ALLOWED_TRANSITIONS,
    CLAIMABLE_STATUSES,
    InvalidTransitionError,
    can_transition,
    sources_of,
    transition,
)

S = JobStatus

# The table in docs/02-database-model.md section 2.3, written out independently
# of the implementation so a change to either one is caught here.
EXPECTED_LEGAL = {
    (S.PENDING, S.QUEUED),
    (S.PENDING, S.RUNNING),
    (S.QUEUED, S.RUNNING),
    (S.QUEUED, S.QUEUED),
    (S.RUNNING, S.SUCCEEDED),
    (S.RUNNING, S.FAILED),
    (S.RUNNING, S.RETRYING),
    (S.RUNNING, S.DEAD_LETTERED),
    (S.RETRYING, S.QUEUED),
    (S.RETRYING, S.RUNNING),
    (S.DEAD_LETTERED, S.QUEUED),
}
ALL_PAIRS = list(itertools.product(JobStatus, JobStatus))


def test_every_status_has_an_entry() -> None:
    assert set(ALLOWED_TRANSITIONS) == set(JobStatus)


@pytest.mark.parametrize(("current", "target"), sorted(EXPECTED_LEGAL))
def test_legal_transitions_are_allowed(current: JobStatus, target: JobStatus) -> None:
    assert can_transition(current, target)
    assert transition(current, target) is target


@pytest.mark.parametrize(
    ("current", "target"), [pair for pair in ALL_PAIRS if pair not in EXPECTED_LEGAL]
)
def test_illegal_transitions_raise(current: JobStatus, target: JobStatus) -> None:
    assert not can_transition(current, target)
    with pytest.raises(InvalidTransitionError) as info:
        transition(current, target)
    assert info.value.current is current
    assert info.value.target is target
    assert f"{current.value} -> {target.value}" in str(info.value)


def test_terminal_statuses_have_no_way_out_except_replay_from_dead_letter() -> None:
    assert ALLOWED_TRANSITIONS[S.SUCCEEDED] == frozenset()
    assert ALLOWED_TRANSITIONS[S.FAILED] == frozenset()
    assert ALLOWED_TRANSITIONS[S.DEAD_LETTERED] == frozenset({S.QUEUED})
    assert {s for s in JobStatus if s.is_terminal} == TERMINAL_STATUSES


def test_every_status_a_publisher_leaves_behind_is_claimable() -> None:
    """Publishers publish before committing QUEUED, so the claim must also accept the
    status they publish from: PENDING (API, pending sweep) and RETRYING (retry sweep)."""
    assert sources_of(S.RUNNING) == CLAIMABLE_STATUSES == {S.PENDING, S.QUEUED, S.RETRYING}


def test_sources_of_matches_the_sql_guards_in_the_design() -> None:
    assert sources_of(S.QUEUED) == {S.PENDING, S.QUEUED, S.RETRYING, S.DEAD_LETTERED}
    assert sources_of(S.SUCCEEDED) == {S.RUNNING}
    assert sources_of(S.PENDING) == frozenset()
