"""Add leased_until column to sources for race-free multi-replica polling."""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0003_source_leased_until"
down_revision: str | Sequence[str] | None = "0002_domain_emit_recent_hours"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "sources",
        sa.Column("leased_until", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "ix_sources_due_poll",
        "sources",
        ["status", "next_poll_at", "leased_until"],
    )


def downgrade() -> None:
    op.drop_index("ix_sources_due_poll", table_name="sources")
    op.drop_column("sources", "leased_until")
