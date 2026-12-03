"""Background liveness for a worker: the heartbeat and per-job lease extension.

Both run in daemon threads with their own database sessions, and both treat a
database outage as "try again next interval", never as a verdict. Only a fenced
update that matches nothing is a verdict: the lease is gone (docs/06 M4).
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from types import TracebackType
from typing import Any

from queueforge import events
from queueforge.domain.job import Job
from queueforge.services.execution import JobStore, StoreUnavailableError


class HeartbeatThread:
    """Refreshes ``workers.last_heartbeat_at`` every ``interval`` seconds."""

    def __init__(
        self,
        store: JobStore,
        worker_id: str,
        *,
        interval: float,
        log: Any,
        on_missing: Callable[[], None] | None = None,
        on_beat: Callable[[], None] | None = None,
    ) -> None:
        self._store = store
        self._worker_id = worker_id
        self._interval = interval
        self._log = log
        self._on_missing = on_missing
        self._on_beat = on_beat
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name=f"heartbeat-{worker_id}", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()

    def beat(self) -> None:
        try:
            result = self._store.heartbeat(self._worker_id)
        except StoreUnavailableError as exc:
            self._log.warning(events.DB_RETRY, step="heartbeat", error=str(exc))
            return
        if result == "revived":
            # The dead-worker sweep gave up on us during a stall; we are back.
            self._log.warning(events.WORKER_REVIVED)
        elif result == "missing":
            self._log.error(events.WORKER_ROW_MISSING)
            if self._on_missing is not None:
                self._on_missing()
        else:
            self._log.debug(events.WORKER_HEARTBEAT)

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            self.beat()
            if self._on_beat is not None:
                # After every beat, whatever the database said: the health check
                # asks whether this thread still runs, not whether Postgres is up.
                self._on_beat()


class LeaseKeeper:
    """Extends one job's lease every ``interval`` seconds while the handler runs.

    Used as a context manager around the handler call. Leaving the block stops
    and joins the thread, so no extension can run after the outcome is written
    (R7). A refused extension sets ``lost`` (the handler sees ``ctx.lease_lost``)
    and ends the thread (R8).
    """

    def __init__(
        self,
        store: JobStore,
        job: Job,
        worker_id: str,
        *,
        interval: float,
        lost: threading.Event,
        log: Any,
    ) -> None:
        self._store = store
        self._job = job
        self._worker_id = worker_id
        self._interval = interval
        self.lost = lost
        self._log = log
        self._stop = threading.Event()
        self.extensions = 0
        self._thread = threading.Thread(target=self._run, name=f"lease-{job.id}", daemon=True)

    def __enter__(self) -> LeaseKeeper:
        self._thread.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.stop()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()

    def extend(self) -> bool | None:
        """One extension: True if extended, False if the lease is gone, None on outage."""
        try:
            kept = self._store.extend_lease(self._job, worker_id=self._worker_id)
        except StoreUnavailableError as exc:
            self._log.warning(events.DB_RETRY, step="extend_lease", error=str(exc))
            return None
        if kept:
            self.extensions += 1
        else:
            self.lost.set()
            self._log.warning(events.JOB_LEASE_LOST, step="extend_lease")
        return kept

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            if self.extend() is False:
                return
