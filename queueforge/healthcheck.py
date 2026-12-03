"""Health checks for processes without a port: a liveness file (docs/06 M5).

Workers and schedulers serve no HTTP. Instead, the worker's heartbeat thread
calls :func:`touch` after every beat and the scheduler after every tick,
whatever the database answered. The question is whether the loop is still
turning, not whether its dependencies are up: a Postgres outage should not
make every worker unhealthy at once.

    python -m queueforge.healthcheck FILE MAX_AGE_SECONDS

exits 0 if FILE was touched within the last MAX_AGE_SECONDS, 1 if it is older or
missing, 2 on a usage error. This module imports nothing else from the project,
so the check costs a bare interpreter start. The file's mtime and the check's
clock are the same container's clock, so there is no cross-host skew to worry
about (contrast R9).
"""

from __future__ import annotations

import os
import sys
import time
from collections.abc import Sequence


def touch(path: str | None) -> None:
    """Refresh ``path``'s mtime, creating it if needed. A no-op without a path.

    Never raises: the health signal must not break the process it reports on.
    A path that cannot be written shows up as a failing check instead.
    """
    if not path:
        return
    try:
        with open(path, "a"):
            pass
        os.utime(path)
    except OSError:
        pass


def age_seconds(path: str, now: float | None = None) -> float | None:
    """Seconds since ``path`` was last touched, or None if it does not exist."""
    try:
        modified = os.stat(path).st_mtime
    except FileNotFoundError:
        return None
    return (time.time() if now is None else now) - modified


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    try:
        path, limit = args[0], float(args[1])
        if len(args) != 2:
            raise ValueError
    except (IndexError, ValueError):
        sys.stderr.write("usage: python -m queueforge.healthcheck FILE MAX_AGE_SECONDS\n")
        return 2
    age = age_seconds(path)
    if age is None:
        sys.stderr.write(f"{path}: not written yet\n")
        return 1
    if age > limit:
        sys.stderr.write(f"{path}: last touched {age:.0f}s ago, limit {limit:.0f}s\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
