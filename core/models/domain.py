"""Canonical enums and Pydantic v2 domain models for Inofra Web-Tracker."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

CENTROID_DIM = 384
CENTROID_BYTES_LEN = CENTROID_DIM * 4  # 1536 bytes (float32 little-endian)


class InofraModel(BaseModel):
    """Base Pydantic v2 model enforcing strict attributes and binary JSON roundtrips."""

    model_config = ConfigDict(
        from_attributes=True,
        extra="forbid",
        ser_json_bytes="base64",
        val_json_bytes="base64",
    )


# ---------------------------------------------------------------------------
# Canonical Enums
# ---------------------------------------------------------------------------


class TrackingMode(StrEnum):
    FEED_DISCOVERY = "FEED_DISCOVERY"
    PAGE_DIFF = "PAGE_DIFF"


class TrackingModeHint(StrEnum):
    AUTO = "AUTO"
    FEED_DISCOVERY = "FEED_DISCOVERY"
    PAGE_DIFF = "PAGE_DIFF"


class DetectionLayer(StrEnum):
    L1_WEBHOOK = "L1_WEBHOOK"
    L1_WEBSUB = "L1_WEBSUB"
    L1_STREAM = "L1_STREAM"
    L2_PUBLIC_API = "L2_PUBLIC_API"
    L3_FEED = "L3_FEED"
    L4_SITEMAP = "L4_SITEMAP"
    L5_HIDDEN_API = "L5_HIDDEN_API"
    L6_HTML_DIFF = "L6_HTML_DIFF"
    L7_BROWSER = "L7_BROWSER"


class SourceStatus(StrEnum):
    DORMANT = "DORMANT"
    PROBING = "PROBING"
    HEALTHY = "HEALTHY"
    DEGRADED = "DEGRADED"
    RESTRICTED = "RESTRICTED"


class DomainScope(StrEnum):
    DOMAIN_RADAR = "DOMAIN_RADAR"
    DEEP_CRAWL = "DEEP_CRAWL"


class MappingStatus(StrEnum):
    UNMAPPED = "UNMAPPED"
    MAPPING = "MAPPING"
    MAPPED = "MAPPED"
    FAILED = "FAILED"


class ActivationState(StrEnum):
    DORMANT = "DORMANT"
    ACTIVE = "ACTIVE"


class TopicSensitivity(StrEnum):
    STRICT = "strict"
    BALANCED = "balanced"
    BROAD = "broad"


class TopicStatus(StrEnum):
    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    ARCHIVED = "ARCHIVED"


class TenantRole(StrEnum):
    TENANT = "tenant"
    ADMIN = "admin"


class WebhookStatus(StrEnum):
    ACTIVE = "ACTIVE"
    CIRCUIT_OPEN = "CIRCUIT_OPEN"
    DISABLED = "DISABLED"


class StoryEventType(StrEnum):
    NEW_STORY = "NEW_STORY"
    STORY_CORROBORATED = "STORY_CORROBORATED"
    PAGE_CHANGED = "PAGE_CHANGED"


class FrontierPageStatus(StrEnum):
    PENDING = "PENDING"
    FETCHED = "FETCHED"
    RESTRICTED = "RESTRICTED"
    FAILED = "FAILED"


class PeekStatus(StrEnum):
    NOT_NEEDED = "NOT_NEEDED"
    PEEKED = "PEEKED"
    FAILED_FALLBACK = "FAILED_FALLBACK"
    SKIPPED_CACHE = "SKIPPED_CACHE"


class RobotsPolicy(StrEnum):
    RESPECT = "RESPECT"
    ADMIN_ALLOW_OVERRIDE = "ADMIN_ALLOW_OVERRIDE"


class SiteDnaType(StrEnum):
    REGULATORY_FILING = "REGULATORY_FILING"
    RESEARCH_PREPRINT = "RESEARCH_PREPRINT"
    OFFICIAL_CHANGELOG = "OFFICIAL_CHANGELOG"
    NEWSROOM = "NEWSROOM"
    AGGREGATOR = "AGGREGATOR"
    BLOG = "BLOG"
    UNKNOWN = "UNKNOWN"


class AlertFeedbackType(StrEnum):
    FALSE_ALARM = "FALSE_ALARM"
    USEFUL = "USEFUL"
    NOISE = "NOISE"
    DUPLICATE = "DUPLICATE"
    MISSED = "MISSED"


class FeedbackOrigin(StrEnum):
    PIPELINE_AUTO = "PIPELINE_AUTO"
    USER_EXPLICIT = "USER_EXPLICIT"


class SelfHealAction(StrEnum):
    HEALTHY = "HEALTHY"
    RETRY_BACKOFF = "RETRY_BACKOFF"
    REPROBE = "REPROBE"
    RESTRICTED = "RESTRICTED"


# ---------------------------------------------------------------------------
# Canonical Domain Entities
# ---------------------------------------------------------------------------


class Tenant(InofraModel):
    id: UUID
    name: str
    role: TenantRole = TenantRole.TENANT
    llm_daily_quota: int = 100
    created_at: datetime


class ApiKey(InofraModel):
    id: UUID
    tenant_id: UUID
    name: str
    key_hash: str
    role: TenantRole
    created_at: datetime
    revoked_at: datetime | None = None


class AuthContext(InofraModel):
    tenant_id: UUID
    role: TenantRole
    llm_daily_quota: int
    auth_method: Literal["standalone_key", "gateway_hmac"]


class Topic(InofraModel):
    id: UUID
    tenant_id: UUID
    name: str
    prompt: str
    keywords: list[str] = Field(default_factory=list)
    must_contain: list[str] = Field(default_factory=list)
    negative_keywords: list[str] = Field(default_factory=list)
    complex_rule: str | None = None
    intent_hypothesis: str | None = None
    positive_centroid: bytes | None = None
    negative_centroid: bytes | None = None
    positive_feedback_count: int = 0
    negative_feedback_count: int = 0
    sensitivity: TopicSensitivity = TopicSensitivity.BALANCED
    status: TopicStatus = TopicStatus.ACTIVE
    created_at: datetime


class Domain(InofraModel):
    id: UUID
    root_domain: str
    scope: DomainScope = DomainScope.DOMAIN_RADAR
    mapping_status: MappingStatus = MappingStatus.UNMAPPED
    max_depth: int = 3
    max_pages: int = 500
    allow_patterns: list[str] = Field(default_factory=list)
    deny_patterns: list[str] = Field(default_factory=list)
    discovered_subdomains: list[str] = Field(default_factory=list)
    robots_policy: RobotsPolicy = RobotsPolicy.RESPECT
    politeness_rpm: int = 30
    reliability_score: float = 1.0
    last_mapped_at: datetime | None = None
    remap_interval_hours: int = 168
    emit_recent_hours: int = 24
    created_at: datetime


class DomainSection(InofraModel):
    """Parent section discovered under a Domain (non-circular: no source_id)."""

    id: UUID
    domain_id: UUID
    parent_url: str
    url_prefix: str
    section_title: str
    category: str = "general"
    discovery_origin: str = "sitemap"
    sample_child_titles: list[str] = Field(default_factory=list)
    semantic_summary: str = ""
    activation_state: ActivationState = ActivationState.DORMANT
    created_at: datetime


class Source(InofraModel):
    """WatchSurface entity in the Global Source Registry."""

    id: UUID
    domain_id: UUID | None = None
    section_id: UUID | None = None
    owner_tenant_id: UUID | None = None
    name: str
    canonical_base_url: str
    domain: str
    surface_type: str = "web"
    site_dna: SiteDnaType = SiteDnaType.UNKNOWN
    bandit_alpha: float = 2.0
    bandit_beta: float = 2.0
    useful_events_count: int = 0
    noise_events_count: int = 0
    publish_hour_histogram: dict[str, int] = Field(default_factory=dict)
    tracking_mode: TrackingMode = TrackingMode.FEED_DISCOVERY
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO
    active_method: DetectionLayer = DetectionLayer.L6_HTML_DIFF
    method_config: dict[str, Any] = Field(default_factory=dict)
    discovered_methods_history: list[dict[str, Any]] = Field(default_factory=list)
    etag: str | None = None
    last_modified: str | None = None
    last_content_hash: str | None = None
    last_text_snapshot: bytes | None = None
    emit_recent_hours: int = 0
    websub_hub_url: str | None = None
    websub_lease_expires_at: datetime | None = None
    ingest_secret_encrypted: str | None = None
    stream_cursor: str | None = None
    avg_update_cadence_sec: float | None = None
    cache_304_ratio: float = 0.0
    heat_score: float = 0.5
    poll_interval_sec: int = 300
    min_interval_sec: int = 60
    max_interval_sec: int = 3600
    next_poll_at: datetime | None = None
    leased_until: datetime | None = None
    status: SourceStatus = SourceStatus.PROBING
    consecutive_failures: int = 0
    baselined_at: datetime | None = None
    created_at: datetime


class CrawlFrontierPage(InofraModel):
    id: UUID
    domain_id: UUID
    canonical_url: str
    depth: int = 0
    discovered_from_url: str | None = None
    etag: str | None = None
    last_modified: str | None = None
    content_hash: str | None = None
    last_text_snapshot: bytes | None = None
    heat_score: float = 0.5
    change_count: int = 0
    leased_until: datetime | None = None
    next_check_at: datetime
    status: FrontierPageStatus = FrontierPageStatus.PENDING
    created_at: datetime


class SourcePack(InofraModel):
    id: UUID
    name: str
    description: str = ""
    is_global: bool = False
    tenant_id: UUID | None = None
    created_at: datetime


class SourcePackItem(InofraModel):
    id: UUID
    pack_id: UUID
    domain_id: UUID | None = None
    source_id: UUID | None = None
    created_at: datetime

    @model_validator(mode="after")
    def _validate_xor_target(self) -> SourcePackItem:
        if (self.domain_id is None) == (self.source_id is None):
            raise ValueError("SourcePackItem must specify exactly one of domain_id or source_id")
        return self


class TopicSourceLink(InofraModel):
    id: UUID
    topic_id: UUID
    source_id: UUID | None = None
    domain_id: UUID | None = None
    section_id: UUID | None = None
    pack_id: UUID | None = None
    created_at: datetime

    @model_validator(mode="after")
    def _validate_at_least_one_target(self) -> TopicSourceLink:
        if (
            self.source_id is None
            and self.domain_id is None
            and self.section_id is None
            and self.pack_id is None
        ):
            raise ValueError(
                "TopicSourceLink must specify at least one of source_id, domain_id, "
                "section_id, or pack_id"
            )
        return self


class SeenItem(InofraModel):
    source_id: UUID
    canonical_url: str
    content_hash: str
    last_lastmod_at: datetime | None = None
    last_text_snapshot: bytes | None = None
    first_seen_at: datetime


class StoryCluster(InofraModel):
    id: UUID
    topic_id: UUID
    primary_canonical_url: str
    canonical_urls: list[str]
    representative_title: str
    centroid_embedding: bytes
    entities: list[str] = Field(default_factory=list)
    source_count: int = 1
    first_seen_at: datetime
    last_seen_at: datetime

    @field_validator("centroid_embedding")
    @classmethod
    def _validate_centroid_bytes(cls, value: bytes) -> bytes:
        if len(value) != CENTROID_BYTES_LEN:
            raise ValueError(
                f"centroid_embedding must be {CENTROID_BYTES_LEN} bytes (384 float32 values)"
            )
        return value


class WebSubPendingIntent(InofraModel):
    id: UUID
    source_id: UUID
    hub_url: str
    topic_url: str
    verify_token_hash: str
    secret_encrypted: str | None = None
    lease_seconds: int = 86400
    expires_at: datetime
    verified_at: datetime | None = None
    created_at: datetime


class WebhookSubscription(InofraModel):
    id: UUID
    tenant_id: UUID
    target_url: str
    secret_encrypted: str
    event_types: list[StoryEventType]
    topic_ids: list[UUID] = Field(default_factory=list)
    status: WebhookStatus = WebhookStatus.ACTIVE
    consecutive_failures: int = 0
    circuit_opened_at: datetime | None = None
    created_at: datetime


class ScrapeTrigger(InofraModel):
    id: UUID
    dedup_key: str
    canonical_url: str
    trigger_reason: Literal["NEW_URL", "PAGE_CHANGED"]
    content_hash: str | None = None
    diff_summary: str | None = None
    source_id: UUID | None = None
    domain_id: UUID | None = None
    created_at: datetime

    @model_validator(mode="after")
    def _validate_origin_present(self) -> ScrapeTrigger:
        if self.source_id is None and self.domain_id is None:
            raise ValueError("ScrapeTrigger requires source_id or domain_id")
        return self


class VerifiedMatchEvent(InofraModel):
    id: UUID
    tenant_id: UUID
    topic_id: UUID
    source_id: UUID | None = None
    domain_id: UUID | None = None
    section_id: UUID | None = None
    story_cluster_id: UUID
    scrape_trigger_id: UUID
    event_type: StoryEventType
    canonical_url: str
    title: str
    snippet: str = ""
    diff_summary: str | None = None
    confidence: float
    matched_tier: int
    matched_keywords: list[str] = Field(default_factory=list)
    created_at: datetime

    @model_validator(mode="after")
    def _validate_origin_present(self) -> VerifiedMatchEvent:
        if self.source_id is None and self.domain_id is None:
            raise ValueError("VerifiedMatchEvent requires source_id or domain_id")
        return self


class AlertFeedback(InofraModel):
    id: UUID
    event_id: UUID
    tenant_id: UUID
    topic_id: UUID
    feedback_type: AlertFeedbackType
    origin: FeedbackOrigin = FeedbackOrigin.PIPELINE_AUTO
    reason: str | None = None
    added_negative_keyword: str | None = None
    created_at: datetime
