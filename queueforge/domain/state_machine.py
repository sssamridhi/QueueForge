"""The job state machine (docs/02-database-model.md section 2.3).

Every repository function that changes a job's status checks its intended
transition here first, so an illegal transition fails loudly in a unit test
instead of quietly corrupting a row. The SQL ``WHERE`` guards are the runtime
enforcement; this table is the specification they must agree with.
"""

from __future__ import annotations

from collections.abc import Mapping

from queueforge.domain.job import JobStatus

S = JobStatus

ALLOWED_TRANSITIONS: Mapping[JobStatus, frozenset[JobStatus]] = {
    # The API marks QUEUED after publishing. A worker may claim straight from
    # PENDING: a delivered message proves the job is in the stream even if the
    # API died before writing QUEUED (crash matrix row 2).
    S.PENDING: frozenset({S.QUEUED, S.RUNNING}),
    # QUEUED -> QUEUED is the scheduler re-publishing a job whose message may
    # have been lost (docs/03 section 3.7); it refreshes updated_at only.
    S.QUEUED: frozenset({S.RUNNING, S.QUEUED}),
    S.RUNNING: frozenset({S.SUCCEEDED, S.FAILED, S.RETRYING, S.DEAD_LETTERED}),
    # RETRYING -> RUNNING for the same reason as PENDING -> RUNNING: the retry
    # sweep publishes before it commits QUEUED, and a fast worker must be able to
    # claim in between (R14). The attempt fence keeps it from starting early.
    S.RETRYING: frozenset({S.QUEUED, S.RUNNING}),
    # Operator replay (later milestone).
    S.DEAD_LETTERED: frozenset({S.QUEUED}),
    S.SUCCEEDED: frozenset(),
    S.FAILED: frozenset(),
}

CLAIMABLE_STATUSES: frozenset[JobStatus] = frozenset({S.PENDING, S.QUEUED, S.RETRYING})


class InvalidTransitionError(Exception):
    def __init__(self, current: JobStatus, target: JobStatus) -> None:
        super().__init__(f"illegal job transition {current.value} -> {target.value}")
        self.current = current
        self.target = target


def can_transition(current: JobStatus, target: JobStatus) -> bool:
    return target in ALLOWED_TRANSITIONS[current]


def transition(current: JobStatus, target: JobStatus) -> JobStatus:
    """Return ``target`` if the move is legal, otherwise raise ``InvalidTransitionError``."""
    if not can_transition(current, target):
        raise InvalidTransitionError(current, target)
    return target


def sources_of(target: JobStatus) -> frozenset[JobStatus]:
    """Every status from which ``target`` may be reached: the SQL ``WHERE status IN`` set."""
    return frozenset(src for src, targets in ALLOWED_TRANSITIONS.items() if target in targets)
