"""SQLAlchemy 2.0 ORM models for Postgres 16 persistence."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Double,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base for all Inofra Postgres tables."""


class TenantRow(Base):
    __tablename__ = "tenants"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False, server_default="tenant")
    llm_daily_quota: Mapped[int] = mapped_column(Integer, nullable=False, server_default="100")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ApiKeyRow(Base):
    __tablename__ = "api_keys"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    key_hash: Mapped[str] = mapped_column(sa.CHAR(64), unique=True, nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class TopicRow(Base):
    __tablename__ = "topics"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    prompt: Mapped[str] = mapped_column(Text, nullable=False)
    keywords: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    must_contain: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    negative_keywords: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    complex_rule: Mapped[str | None] = mapped_column(Text, nullable=True)
    intent_hypothesis: Mapped[str | None] = mapped_column(Text, nullable=True)
    positive_centroid: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    negative_centroid: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    positive_feedback_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0"
    )
    negative_feedback_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0"
    )
    sensitivity: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default="balanced"
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default="ACTIVE")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class DomainRow(Base):
    __tablename__ = "domains"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    root_domain: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    scope: Mapped[str] = mapped_column(String(32), nullable=False, server_default="DOMAIN_RADAR")
    mapping_status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default="UNMAPPED"
    )
    max_depth: Mapped[int] = mapped_column(Integer, nullable=False, server_default="3")
    max_pages: Mapped[int] = mapped_column(Integer, nullable=False, server_default="500")
    allow_patterns: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    deny_patterns: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    discovered_subdomains: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    robots_policy: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="RESPECT"
    )
    politeness_rpm: Mapped[int] = mapped_column(Integer, nullable=False, server_default="30")
    reliability_score: Mapped[float] = mapped_column(Double, nullable=False, server_default="1.0")
    last_mapped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    remap_interval_hours: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="168"
    )
    emit_recent_hours: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="24"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class DomainSectionRow(Base):
    __tablename__ = "domain_sections"
    __table_args__ = (
        UniqueConstraint("domain_id", "parent_url", name="uq_domain_sections_domain_parent_url"),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    domain_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="CASCADE"),
        nullable=False,
    )
    parent_url: Mapped[str] = mapped_column(Text, nullable=False)
    url_prefix: Mapped[str] = mapped_column(Text, nullable=False)
    section_title: Mapped[str] = mapped_column(Text, nullable=False)
    category: Mapped[str] = mapped_column(String(64), nullable=False, server_default="general")
    discovery_origin: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="sitemap"
    )
    sample_child_titles: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    semantic_summary: Mapped[str] = mapped_column(Text, nullable=False, server_default="")
    activation_state: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default="DORMANT"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class SourceRow(Base):
    __tablename__ = "sources"
    __table_args__ = (Index("ix_sources_status_next_poll_at", "status", "next_poll_at"),)

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    domain_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="SET NULL"),
        nullable=True,
    )
    section_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domain_sections.id", ondelete="SET NULL"),
        unique=True,
        nullable=True,
    )
    owner_tenant_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="SET NULL"),
        nullable=True,
    )
    name: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_base_url: Mapped[str] = mapped_column(Text, unique=True, nullable=False)
    domain: Mapped[str] = mapped_column(Text, nullable=False)
    surface_type: Mapped[str] = mapped_column(String(32), nullable=False, server_default="web")
    site_dna: Mapped[str] = mapped_column(String(32), nullable=False, server_default="UNKNOWN")
    bandit_alpha: Mapped[float] = mapped_column(Double, nullable=False, server_default="2.0")
    bandit_beta: Mapped[float] = mapped_column(Double, nullable=False, server_default="2.0")
    useful_events_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    noise_events_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    publish_hour_histogram: Mapped[dict[str, int]] = mapped_column(
        postgresql.JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    tracking_mode: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="FEED_DISCOVERY"
    )
    tracking_mode_hint: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="AUTO"
    )
    active_method: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default="L6_HTML_DIFF"
    )
    method_config: Mapped[dict[str, Any]] = mapped_column(
        postgresql.JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    discovered_methods_history: Mapped[list[dict[str, Any]]] = mapped_column(
        postgresql.JSONB, nullable=False, server_default=text("'[]'::jsonb")
    )
    etag: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_modified: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_content_hash: Mapped[str | None] = mapped_column(sa.CHAR(64), nullable=True)
    last_text_snapshot: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    emit_recent_hours: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    websub_hub_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    websub_lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    ingest_secret_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)
    stream_cursor: Mapped[str | None] = mapped_column(Text, nullable=True)
    avg_update_cadence_sec: Mapped[float | None] = mapped_column(Double, nullable=True)
    cache_304_ratio: Mapped[float] = mapped_column(Double, nullable=False, server_default="0.0")
    heat_score: Mapped[float] = mapped_column(Double, nullable=False, server_default="0.5")
    poll_interval_sec: Mapped[int] = mapped_column(Integer, nullable=False, server_default="300")
    min_interval_sec: Mapped[int] = mapped_column(Integer, nullable=False, server_default="60")
    max_interval_sec: Mapped[int] = mapped_column(Integer, nullable=False, server_default="3600")
    next_poll_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    leased_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default="PROBING")
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    baselined_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class CrawlFrontierPageRow(Base):
    __tablename__ = "crawl_frontier_pages"
    __table_args__ = (
        UniqueConstraint("domain_id", "canonical_url", name="uq_frontier_domain_url"),
        Index(
            "ix_frontier_claim",
            "domain_id",
            "status",
            "next_check_at",
            "leased_until",
        ),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    domain_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="CASCADE"),
        nullable=False,
    )
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    depth: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    discovered_from_url: Mapped[str | None] = mapped_column(Text, nullable=True)
    etag: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_modified: Mapped[str | None] = mapped_column(Text, nullable=True)
    content_hash: Mapped[str | None] = mapped_column(sa.CHAR(64), nullable=True)
    last_text_snapshot: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    heat_score: Mapped[float] = mapped_column(Double, nullable=False, server_default="0.5")
    change_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    leased_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    next_check_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default="PENDING")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class SourcePackRow(Base):
    __tablename__ = "source_packs"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, server_default="")
    is_global: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    tenant_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class SourcePackItemRow(Base):
    __tablename__ = "source_pack_items"
    __table_args__ = (
        CheckConstraint(
            "(domain_id IS NOT NULL) <> (source_id IS NOT NULL)",
            name="ck_source_pack_items_xor",
        ),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    pack_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("source_packs.id", ondelete="CASCADE"),
        nullable=False,
    )
    domain_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="CASCADE"),
        nullable=True,
    )
    source_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("sources.id", ondelete="CASCADE"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class TopicSourceLinkRow(Base):
    __tablename__ = "topic_source_links"
    __table_args__ = (
        Index(
            "uq_tsl_topic_source",
            "topic_id",
            "source_id",
            unique=True,
            postgresql_where=text("source_id IS NOT NULL"),
        ),
        Index(
            "uq_tsl_topic_domain_section",
            "topic_id",
            "domain_id",
            "section_id",
            unique=True,
            postgresql_where=text("domain_id IS NOT NULL AND section_id IS NOT NULL"),
        ),
        Index(
            "uq_tsl_topic_domain",
            "topic_id",
            "domain_id",
            unique=True,
            postgresql_where=text(
                "domain_id IS NOT NULL AND section_id IS NULL AND pack_id IS NULL"
            ),
        ),
        Index(
            "uq_tsl_topic_pack",
            "topic_id",
            "pack_id",
            unique=True,
            postgresql_where=text(
                "pack_id IS NOT NULL AND source_id IS NULL "
                "AND domain_id IS NULL AND section_id IS NULL"
            ),
        ),
        Index("ix_tsl_source_id", "source_id"),
        Index("ix_tsl_domain_id", "domain_id"),
        Index("ix_tsl_section_id", "section_id"),
        Index("ix_tsl_pack_id", "pack_id"),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    topic_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("topics.id", ondelete="CASCADE"),
        nullable=False,
    )
    source_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("sources.id", ondelete="CASCADE"),
        nullable=True,
    )
    domain_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="CASCADE"),
        nullable=True,
    )
    section_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domain_sections.id", ondelete="CASCADE"),
        nullable=True,
    )
    pack_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("source_packs.id", ondelete="CASCADE"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class SeenItemRow(Base):
    __tablename__ = "seen_items"

    source_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("sources.id", ondelete="CASCADE"),
        primary_key=True,
    )
    canonical_url: Mapped[str] = mapped_column(Text, primary_key=True)
    content_hash: Mapped[str] = mapped_column(sa.CHAR(64), nullable=False)
    last_lastmod_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_text_snapshot: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class StoryClusterRow(Base):
    __tablename__ = "story_clusters"
    __table_args__ = (
        UniqueConstraint(
            "topic_id", "primary_canonical_url", name="uq_story_clusters_topic_primary_url"
        ),
        Index("ix_story_clusters_topic_last_seen", "topic_id", "last_seen_at"),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    topic_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("topics.id", ondelete="CASCADE"),
        nullable=False,
    )
    primary_canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    canonical_urls: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    representative_title: Mapped[str] = mapped_column(Text, nullable=False)
    centroid_embedding: Mapped[bytes] = mapped_column(LargeBinary, nullable=False)
    entities: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    source_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="1")
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class WebSubPendingIntentRow(Base):
    __tablename__ = "websub_pending_intents"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    source_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("sources.id", ondelete="CASCADE"),
        nullable=False,
    )
    hub_url: Mapped[str] = mapped_column(Text, nullable=False)
    topic_url: Mapped[str] = mapped_column(Text, nullable=False)
    verify_token_hash: Mapped[str] = mapped_column(sa.CHAR(64), nullable=False)
    secret_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)
    lease_seconds: Mapped[int] = mapped_column(Integer, nullable=False, server_default="86400")
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class WebhookSubscriptionRow(Base):
    __tablename__ = "webhook_subscriptions"

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
    )
    target_url: Mapped[str] = mapped_column(Text, nullable=False)
    secret_encrypted: Mapped[str] = mapped_column(Text, nullable=False)
    event_types: Mapped[list[str]] = mapped_column(postgresql.ARRAY(Text), nullable=False)
    topic_ids: Mapped[list[UUID]] = mapped_column(
        postgresql.ARRAY(postgresql.UUID(as_uuid=True)),
        nullable=False,
        server_default=text("'{}'"),
    )
    status: Mapped[str] = mapped_column(String(16), nullable=False, server_default="ACTIVE")
    consecutive_failures: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    circuit_opened_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ScrapeTriggerRow(Base):
    __tablename__ = "scrape_triggers"
    __table_args__ = (
        CheckConstraint(
            "source_id IS NOT NULL OR domain_id IS NOT NULL",
            name="ck_scrape_triggers_origin",
        ),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    dedup_key: Mapped[str] = mapped_column(sa.CHAR(64), unique=True, nullable=False)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    trigger_reason: Mapped[str] = mapped_column(String(32), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(sa.CHAR(64), nullable=True)
    diff_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    source_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("sources.id", ondelete="SET NULL"),
        nullable=True,
    )
    domain_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="SET NULL"),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class VerifiedMatchEventRow(Base):
    __tablename__ = "verified_match_events"
    __table_args__ = (
        CheckConstraint(
            "source_id IS NOT NULL OR domain_id IS NOT NULL",
            name="ck_verified_match_events_origin",
        ),
        Index("ix_verified_match_events_tenant_created", "tenant_id", text("created_at DESC")),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    tenant_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
    )
    topic_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("topics.id", ondelete="CASCADE"),
        nullable=False,
    )
    source_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("sources.id", ondelete="SET NULL"),
        nullable=True,
    )
    domain_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domains.id", ondelete="SET NULL"),
        nullable=True,
    )
    section_id: Mapped[UUID | None] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("domain_sections.id", ondelete="SET NULL"),
        nullable=True,
    )
    story_cluster_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("story_clusters.id", ondelete="CASCADE"),
        nullable=False,
    )
    scrape_trigger_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("scrape_triggers.id", ondelete="CASCADE"),
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    canonical_url: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    snippet: Mapped[str] = mapped_column(Text, nullable=False, server_default="")
    diff_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    confidence: Mapped[float] = mapped_column(Double, nullable=False)
    matched_tier: Mapped[int] = mapped_column(Integer, nullable=False)
    matched_keywords: Mapped[list[str]] = mapped_column(
        postgresql.ARRAY(Text), nullable=False, server_default=text("'{}'")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class AlertFeedbackRow(Base):
    __tablename__ = "alert_feedback"
    __table_args__ = (
        UniqueConstraint("event_id", "origin", name="uq_alert_feedback_event_origin"),
    )

    id: Mapped[UUID] = mapped_column(postgresql.UUID(as_uuid=True), primary_key=True)
    event_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("verified_match_events.id", ondelete="CASCADE"),
        nullable=False,
    )
    tenant_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
    )
    topic_id: Mapped[UUID] = mapped_column(
        postgresql.UUID(as_uuid=True),
        ForeignKey("topics.id", ondelete="CASCADE"),
        nullable=False,
    )
    feedback_type: Mapped[str] = mapped_column(String(16), nullable=False)
    origin: Mapped[str] = mapped_column(
        String(24), nullable=False, server_default="PIPELINE_AUTO"
    )
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    added_negative_keyword: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
