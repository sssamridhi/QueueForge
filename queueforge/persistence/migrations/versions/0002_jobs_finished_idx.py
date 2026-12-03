"""Partial index on jobs.finished_at for `queueforge purge`.

Purge deletes terminal jobs oldest-first in batches (docs/02 section 2.5). Without
this index every batch scans the whole table. Partial, because only terminal
jobs have ``finished_at`` (``jobs_terminal_finished_ck``).

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-03
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "jobs_finished_idx",
        "jobs",
        ["finished_at"],
        postgresql_where=sa.text("finished_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("jobs_finished_idx", table_name="jobs")
