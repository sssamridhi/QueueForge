"""``queueforge``: one command for every process and maintenance task.

    queueforge worker [--queues a,b] [--handlers mod1,mod2]
    queueforge scheduler
    queueforge migrate [upgrade|downgrade|current] [revision]
    queueforge purge --older-than 30d [--include-dead-letters] [--batch-size N] [--dry-run]

``queueforge COMMAND --help`` describes each one. The API is served by uvicorn
(``uvicorn queueforge.api.app:create_app --factory``), so it has no command here.
Configuration comes from the environment (README, "Configuration").

This module is the top import layer: it may import every entry point, and
nothing imports it (docs/01 section 1.4, docs/06 M5).
"""

from __future__ import annotations

import argparse
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from types import FrameType

from queueforge import __version__
from queueforge.config import get_settings
from queueforge.logging import configure_logging
from queueforge.persistence import migrate
from queueforge.persistence.db import create_engine_from_settings, create_session_factory
from queueforge.scheduler import main as scheduler_main
from queueforge.services.maintenance import MIN_RETENTION, PurgeRequest, parse_age, purge
from queueforge.worker import main as worker_main

Command = Callable[[Sequence[str]], int]


def purge_command(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="queueforge purge",
        description="Delete SUCCEEDED and FAILED jobs (with their attempts) that finished "
        "longer ago than --older-than, and dead worker rows silent that long. "
        "Dead-lettered jobs are kept unless --include-dead-letters is given. "
        "Deletes in batches, each its own transaction; safe to run from cron, "
        "and safe to run twice at once.",
    )
    parser.add_argument(
        "--older-than",
        required=True,
        metavar="AGE",
        help=f"for example 30d, 12h or 90m; at least {int(MIN_RETENTION.total_seconds() // 3600)}h",
    )
    parser.add_argument(
        "--include-dead-letters",
        action="store_true",
        help="also delete DEAD_LETTERED jobs and their dead-letter records",
    )
    parser.add_argument("--batch-size", type=int, default=500, metavar="N")
    parser.add_argument("--dry-run", action="store_true", help="count, delete nothing")
    args = parser.parse_args(argv)
    try:
        request = PurgeRequest(
            older_than=parse_age(args.older_than),
            include_dead_letters=args.include_dead_letters,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )
    except ValueError as exc:
        parser.error(str(exc))

    stop = threading.Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()  # finish the batch in hand, then stop

    previous = {sig: signal.signal(sig, request_stop) for sig in (signal.SIGTERM, signal.SIGINT)}
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    engine = create_engine_from_settings(settings)
    try:
        result = purge(create_session_factory(engine), request, should_stop=stop.is_set)
    finally:
        engine.dispose()
        for sig, handler in previous.items():
            signal.signal(sig, handler)

    verb = "would delete" if result.dry_run else "deleted"
    counts = sorted(result.jobs.items())
    by_status = ", ".join(f"{status.value} {count}" for status, count in counts)
    sys.stdout.write(
        f"{verb} {result.total_jobs} jobs ({by_status or 'none'}) and {result.workers} dead "
        f"worker rows older than {args.older_than}"
        + ("" if result.dry_run else f" in {result.batches} batches")
        + ("; stopped early by a signal\n" if result.stopped else "\n")
    )
    return 1 if result.stopped else 0


COMMANDS: dict[str, tuple[str, Command]] = {
    "worker": ("run a worker: claim and execute jobs until SIGTERM, then drain", worker_main.main),
    "scheduler": ("run the scheduler: retries, sweeps, lease expiry, reclaim", scheduler_main.main),
    "migrate": ("apply database migrations (default: upgrade to head)", migrate.main),
    "purge": ("delete finished jobs and dead worker rows older than a cutoff", purge_command),
}


def _usage() -> str:
    width = max(len(name) for name in COMMANDS)
    lines = [f"  {name.ljust(width)}  {summary}" for name, (summary, _) in COMMANDS.items()]
    return (
        "usage: queueforge COMMAND [ARGS...]\n\ncommands:\n"
        + "\n".join(lines)
        + "\n\nRun 'queueforge COMMAND --help' for a command's options.\n"
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("-h", "--help", "help"):
        sys.stdout.write(_usage())
        return 0
    if args[0] == "--version":
        sys.stdout.write(f"queueforge {__version__}\n")
        return 0
    entry = COMMANDS.get(args[0])
    if entry is None:
        sys.stderr.write(f"queueforge: unknown command {args[0]!r}\n\n{_usage()}")
        return 2
    return entry[1](args[1:])


if __name__ == "__main__":
    sys.exit(main())
