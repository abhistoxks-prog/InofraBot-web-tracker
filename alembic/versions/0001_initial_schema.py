"""Initial Inofra Postgres 16 schema (Section 3.4)."""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0001_initial_schema"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "tenants",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("role", sa.String(length=16), server_default="tenant", nullable=False),
        sa.Column("llm_daily_quota", sa.Integer(), server_default="100", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )

    op.create_table(
        "api_keys",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("key_hash", sa.CHAR(length=64), nullable=False),
        sa.Column("role", sa.String(length=16), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("key_hash"),
    )

    op.create_table(
        "topics",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("prompt", sa.Text(), nullable=False),
        sa.Column(
            "keywords",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column(
            "must_contain",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column(
            "negative_keywords",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column("complex_rule", sa.Text(), nullable=True),
        sa.Column("sensitivity", sa.String(length=16), server_default="balanced", nullable=False),
        sa.Column("status", sa.String(length=16), server_default="ACTIVE", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )

    op.create_table(
        "domains",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("root_domain", sa.Text(), nullable=False),
        sa.Column("scope", sa.String(length=32), server_default="DOMAIN_RADAR", nullable=False),
        sa.Column(
            "mapping_status", sa.String(length=16), server_default="UNMAPPED", nullable=False
        ),
        sa.Column("max_depth", sa.Integer(), server_default="3", nullable=False),
        sa.Column("max_pages", sa.Integer(), server_default="500", nullable=False),
        sa.Column(
            "allow_patterns",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column(
            "deny_patterns",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column(
            "discovered_subdomains",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column(
            "robots_policy", sa.String(length=32), server_default="RESPECT", nullable=False
        ),
        sa.Column("politeness_rpm", sa.Integer(), server_default="30", nullable=False),
        sa.Column("reliability_score", sa.Double(), server_default="1.0", nullable=False),
        sa.Column("last_mapped_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("remap_interval_hours", sa.Integer(), server_default="168", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("root_domain"),
    )

    op.create_table(
        "domain_sections",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("parent_url", sa.Text(), nullable=False),
        sa.Column("url_prefix", sa.Text(), nullable=False),
        sa.Column("section_title", sa.Text(), nullable=False),
        sa.Column("category", sa.String(length=64), server_default="general", nullable=False),
        sa.Column(
            "discovery_origin", sa.String(length=32), server_default="sitemap", nullable=False
        ),
        sa.Column(
            "sample_child_titles",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column("semantic_summary", sa.Text(), server_default="", nullable=False),
        sa.Column(
            "activation_state", sa.String(length=16), server_default="DORMANT", nullable=False
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("domain_id", "parent_url", name="uq_domain_sections_domain_parent_url"),
    )

    op.create_table(
        "sources",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("section_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("owner_tenant_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("canonical_base_url", sa.Text(), nullable=False),
        sa.Column("domain", sa.Text(), nullable=False),
        sa.Column("surface_type", sa.String(length=32), server_default="web", nullable=False),
        sa.Column(
            "tracking_mode", sa.String(length=32), server_default="FEED_DISCOVERY", nullable=False
        ),
        sa.Column(
            "tracking_mode_hint", sa.String(length=32), server_default="AUTO", nullable=False
        ),
        sa.Column(
            "active_method", sa.String(length=32), server_default="L6_HTML_DIFF", nullable=False
        ),
        sa.Column(
            "method_config",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "discovered_methods_history",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("etag", sa.Text(), nullable=True),
        sa.Column("last_modified", sa.Text(), nullable=True),
        sa.Column("last_content_hash", sa.CHAR(length=64), nullable=True),
        sa.Column("last_text_snapshot", sa.LargeBinary(), nullable=True),
        sa.Column("emit_recent_hours", sa.Integer(), server_default="0", nullable=False),
        sa.Column("websub_hub_url", sa.Text(), nullable=True),
        sa.Column("websub_lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("ingest_secret_encrypted", sa.Text(), nullable=True),
        sa.Column("stream_cursor", sa.Text(), nullable=True),
        sa.Column("avg_update_cadence_sec", sa.Double(), nullable=True),
        sa.Column("cache_304_ratio", sa.Double(), server_default="0.0", nullable=False),
        sa.Column("heat_score", sa.Double(), server_default="0.5", nullable=False),
        sa.Column("poll_interval_sec", sa.Integer(), server_default="300", nullable=False),
        sa.Column("min_interval_sec", sa.Integer(), server_default="60", nullable=False),
        sa.Column("max_interval_sec", sa.Integer(), server_default="3600", nullable=False),
        sa.Column("next_poll_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", sa.String(length=16), server_default="PROBING", nullable=False),
        sa.Column("consecutive_failures", sa.Integer(), server_default="0", nullable=False),
        sa.Column("baselined_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["owner_tenant_id"], ["tenants.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["section_id"], ["domain_sections.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("canonical_base_url"),
        sa.UniqueConstraint("section_id"),
    )
    op.create_index("ix_sources_status_next_poll_at", "sources", ["status", "next_poll_at"])

    op.create_table(
        "crawl_frontier_pages",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("depth", sa.Integer(), server_default="0", nullable=False),
        sa.Column("discovered_from_url", sa.Text(), nullable=True),
        sa.Column("etag", sa.Text(), nullable=True),
        sa.Column("last_modified", sa.Text(), nullable=True),
        sa.Column("content_hash", sa.CHAR(length=64), nullable=True),
        sa.Column("last_text_snapshot", sa.LargeBinary(), nullable=True),
        sa.Column("heat_score", sa.Double(), server_default="0.5", nullable=False),
        sa.Column("change_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("leased_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "next_check_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=16), server_default="PENDING", nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("domain_id", "canonical_url", name="uq_frontier_domain_url"),
    )
    op.create_index(
        "ix_frontier_claim",
        "crawl_frontier_pages",
        ["domain_id", "status", "next_check_at", "leased_until"],
    )

    op.create_table(
        "source_packs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("description", sa.Text(), server_default="", nullable=False),
        sa.Column("is_global", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )

    op.create_table(
        "source_pack_items",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("pack_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "(domain_id IS NOT NULL) <> (source_id IS NOT NULL)",
            name="ck_source_pack_items_xor",
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["pack_id"], ["source_packs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )

    op.create_table(
        "topic_source_links",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("topic_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("section_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("pack_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["pack_id"], ["source_packs.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["section_id"], ["domain_sections.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["topic_id"], ["topics.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "uq_tsl_topic_source",
        "topic_source_links",
        ["topic_id", "source_id"],
        unique=True,
        postgresql_where=sa.text("source_id IS NOT NULL"),
    )
    op.create_index(
        "uq_tsl_topic_domain_section",
        "topic_source_links",
        ["topic_id", "domain_id", "section_id"],
        unique=True,
        postgresql_where=sa.text("domain_id IS NOT NULL AND section_id IS NOT NULL"),
    )
    op.create_index(
        "uq_tsl_topic_domain",
        "topic_source_links",
        ["topic_id", "domain_id"],
        unique=True,
        postgresql_where=sa.text(
            "domain_id IS NOT NULL AND section_id IS NULL AND pack_id IS NULL"
        ),
    )
    op.create_index(
        "uq_tsl_topic_pack",
        "topic_source_links",
        ["topic_id", "pack_id"],
        unique=True,
        postgresql_where=sa.text(
            "pack_id IS NOT NULL AND source_id IS NULL "
            "AND domain_id IS NULL AND section_id IS NULL"
        ),
    )
    op.create_index("ix_tsl_source_id", "topic_source_links", ["source_id"])
    op.create_index("ix_tsl_domain_id", "topic_source_links", ["domain_id"])
    op.create_index("ix_tsl_section_id", "topic_source_links", ["section_id"])
    op.create_index("ix_tsl_pack_id", "topic_source_links", ["pack_id"])

    op.create_table(
        "seen_items",
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("content_hash", sa.CHAR(length=64), nullable=False),
        sa.Column("last_lastmod_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_text_snapshot", sa.LargeBinary(), nullable=True),
        sa.Column(
            "first_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("source_id", "canonical_url"),
    )

    op.create_table(
        "story_clusters",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("topic_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("primary_canonical_url", sa.Text(), nullable=False),
        sa.Column(
            "canonical_urls",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column("representative_title", sa.Text(), nullable=False),
        sa.Column("centroid_embedding", sa.LargeBinary(), nullable=False),
        sa.Column(
            "entities",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column("source_count", sa.Integer(), server_default="1", nullable=False),
        sa.Column(
            "first_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "last_seen_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["topic_id"], ["topics.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "topic_id", "primary_canonical_url", name="uq_story_clusters_topic_primary_url"
        ),
    )
    op.create_index(
        "ix_story_clusters_topic_last_seen", "story_clusters", ["topic_id", "last_seen_at"]
    )

    op.create_table(
        "websub_pending_intents",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("hub_url", sa.Text(), nullable=False),
        sa.Column("topic_url", sa.Text(), nullable=False),
        sa.Column("verify_token_hash", sa.CHAR(length=64), nullable=False),
        sa.Column("secret_encrypted", sa.Text(), nullable=True),
        sa.Column("lease_seconds", sa.Integer(), server_default="86400", nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("verified_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )

    op.create_table(
        "webhook_subscriptions",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("target_url", sa.Text(), nullable=False),
        sa.Column("secret_encrypted", sa.Text(), nullable=False),
        sa.Column("event_types", postgresql.ARRAY(sa.Text()), nullable=False),
        sa.Column(
            "topic_ids",
            postgresql.ARRAY(postgresql.UUID(as_uuid=True)),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column("status", sa.String(length=16), server_default="ACTIVE", nullable=False),
        sa.Column("consecutive_failures", sa.Integer(), server_default="0", nullable=False),
        sa.Column("circuit_opened_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )

    op.create_table(
        "scrape_triggers",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("dedup_key", sa.CHAR(length=64), nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("trigger_reason", sa.String(length=32), nullable=False),
        sa.Column("content_hash", sa.CHAR(length=64), nullable=True),
        sa.Column("diff_summary", sa.Text(), nullable=True),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "source_id IS NOT NULL OR domain_id IS NOT NULL",
            name="ck_scrape_triggers_origin",
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("dedup_key"),
    )

    op.create_table(
        "verified_match_events",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("topic_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("domain_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("section_id", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("story_cluster_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("scrape_trigger_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("canonical_url", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("snippet", sa.Text(), server_default="", nullable=False),
        sa.Column("diff_summary", sa.Text(), nullable=True),
        sa.Column("confidence", sa.Double(), nullable=False),
        sa.Column("matched_tier", sa.Integer(), nullable=False),
        sa.Column(
            "matched_keywords",
            postgresql.ARRAY(sa.Text()),
            server_default=sa.text("'{}'"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "source_id IS NOT NULL OR domain_id IS NOT NULL",
            name="ck_verified_match_events_origin",
        ),
        sa.ForeignKeyConstraint(["domain_id"], ["domains.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["scrape_trigger_id"], ["scrape_triggers.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["section_id"], ["domain_sections.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["source_id"], ["sources.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["story_cluster_id"], ["story_clusters.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["topic_id"], ["topics.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_verified_match_events_tenant_created",
        "verified_match_events",
        ["tenant_id", sa.text("created_at DESC")],
    )

    op.create_table(
        "alert_feedback",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("topic_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("feedback_type", sa.String(length=16), nullable=False),
        sa.Column("added_negative_keyword", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["event_id"], ["verified_match_events.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["tenant_id"], ["tenants.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["topic_id"], ["topics.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )


def downgrade() -> None:
    op.drop_table("alert_feedback")
    op.drop_index("ix_verified_match_events_tenant_created", table_name="verified_match_events")
    op.drop_table("verified_match_events")
    op.drop_table("scrape_triggers")
    op.drop_table("webhook_subscriptions")
    op.drop_table("websub_pending_intents")
    op.drop_index("ix_story_clusters_topic_last_seen", table_name="story_clusters")
    op.drop_table("story_clusters")
    op.drop_table("seen_items")
    op.drop_index("ix_tsl_pack_id", table_name="topic_source_links")
    op.drop_index("ix_tsl_section_id", table_name="topic_source_links")
    op.drop_index("ix_tsl_domain_id", table_name="topic_source_links")
    op.drop_index("ix_tsl_source_id", table_name="topic_source_links")
    op.drop_index("uq_tsl_topic_pack", table_name="topic_source_links")
    op.drop_index("uq_tsl_topic_domain", table_name="topic_source_links")
    op.drop_index("uq_tsl_topic_domain_section", table_name="topic_source_links")
    op.drop_index("uq_tsl_topic_source", table_name="topic_source_links")
    op.drop_table("topic_source_links")
    op.drop_table("source_pack_items")
    op.drop_table("source_packs")
    op.drop_index("ix_frontier_claim", table_name="crawl_frontier_pages")
    op.drop_table("crawl_frontier_pages")
    op.drop_index("ix_sources_status_next_poll_at", table_name="sources")
    op.drop_table("sources")
    op.drop_table("domain_sections")
    op.drop_table("domains")
    op.drop_table("topics")
    op.drop_table("api_keys")
    op.drop_table("tenants")
