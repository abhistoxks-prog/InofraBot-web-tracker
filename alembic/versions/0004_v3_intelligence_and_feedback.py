"""Add v3 SiteDNA, source bandit stats, topic prototypes, and idempotent feedback origin.

Revision ID: 0004_v3_intelligence_and_feedback
Revises: 0003_source_leased_until
Create Date: 2026-12-15
"""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0004_v3_intelligence_and_feedback"
down_revision = "0003_source_leased_until"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("topics", sa.Column("intent_hypothesis", sa.Text(), nullable=True))
    op.add_column("topics", sa.Column("positive_centroid", sa.LargeBinary(), nullable=True))
    op.add_column("topics", sa.Column("negative_centroid", sa.LargeBinary(), nullable=True))
    op.add_column(
        "topics",
        sa.Column("positive_feedback_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "topics",
        sa.Column("negative_feedback_count", sa.Integer(), nullable=False, server_default="0"),
    )

    op.add_column(
        "sources",
        sa.Column("site_dna", sa.String(length=32), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "sources",
        sa.Column("bandit_alpha", sa.Double(), nullable=False, server_default="2.0"),
    )
    op.add_column(
        "sources",
        sa.Column("bandit_beta", sa.Double(), nullable=False, server_default="2.0"),
    )
    op.add_column(
        "sources",
        sa.Column("useful_events_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "sources",
        sa.Column("noise_events_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "sources",
        sa.Column(
            "publish_hour_histogram",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )

    op.add_column(
        "alert_feedback",
        sa.Column(
            "origin", sa.String(length=24), nullable=False, server_default="PIPELINE_AUTO"
        ),
    )
    op.add_column("alert_feedback", sa.Column("reason", sa.Text(), nullable=True))
    op.create_unique_constraint(
        "uq_alert_feedback_event_origin",
        "alert_feedback",
        ["event_id", "origin"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_alert_feedback_event_origin", "alert_feedback", type_="unique")
    op.drop_column("alert_feedback", "reason")
    op.drop_column("alert_feedback", "origin")

    for col in (
        "publish_hour_histogram",
        "noise_events_count",
        "useful_events_count",
        "bandit_beta",
        "bandit_alpha",
        "site_dna",
    ):
        op.drop_column("sources", col)

    for col in (
        "negative_feedback_count",
        "positive_feedback_count",
        "negative_centroid",
        "positive_centroid",
        "intent_hypothesis",
    ):
        op.drop_column("topics", col)
