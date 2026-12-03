"""Apply database migrations: ``queueforge-migrate [upgrade|downgrade|current] [revision]``.

Alembic is configured in code with the migrations shipped inside the package,
so the installed Docker image needs no ``alembic.ini``. Compose runs this as a
one-shot service before the API starts.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

import structlog
from alembic import command
from alembic.config import Config

from queueforge import events
from queueforge.config import get_settings
from queueforge.logging import configure_logging

SCRIPT_LOCATION = "queueforge.persistence:migrations"

log = structlog.get_logger("queueforge.migrate")


def alembic_config(database_url: str) -> Config:
    config = Config()
    config.set_main_option("script_location", SCRIPT_LOCATION)
    # ConfigParser interpolation treats % specially (URL-encoded passwords).
    config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    return config


def upgrade(database_url: str, revision: str = "head") -> None:
    command.upgrade(alembic_config(database_url), revision)


def downgrade(database_url: str, revision: str) -> None:
    command.downgrade(alembic_config(database_url), revision)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="queueforge-migrate", description=__doc__)
    parser.add_argument(
        "action", nargs="?", default="upgrade", choices=["upgrade", "downgrade", "current"]
    )
    parser.add_argument("revision", nargs="?", default=None)
    args = parser.parse_args(argv)

    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    config = alembic_config(settings.database_url)

    if args.action == "upgrade":
        target = args.revision or "head"
        command.upgrade(config, target)
        log.info(events.MIGRATIONS_APPLIED, revision=target)
    elif args.action == "downgrade":
        if args.revision is None:
            parser.error("downgrade needs an explicit revision, for example: base or 0001")
        command.downgrade(config, args.revision)
        log.info(events.MIGRATIONS_APPLIED, revision=args.revision, direction="down")
    else:
        command.current(config, verbose=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
