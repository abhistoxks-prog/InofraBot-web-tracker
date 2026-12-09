"""Pipeline stream event models."""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import Field, model_validator

from core.models.domain import (
    InofraModel,
    PeekStatus,
    StoryEventType,
    TrackingMode,
    TrackingModeHint,
)


class RawSighting(InofraModel):
    sighting_id: UUID
    source_id: UUID | None = None
    domain_id: UUID | None = None
    section_id: UUID | None = None
    tracking_mode: TrackingMode
    canonical_url: str
    raw_url: str
    title: str
    snippet: str = ""
    content_hash: str
    diff_summary: str | None = None
    peeked_text: str | None = None
    peek_status: PeekStatus = PeekStatus.NOT_NEEDED
    published_at: datetime | None = None
    sighted_at: datetime
    entities: list[str] = Field(default_factory=list)
    is_frontier_page: bool = False
    bypass_dedup: bool = False

    @model_validator(mode="after")
    def _validate_origin_present(self) -> RawSighting:
        if self.source_id is None and self.domain_id is None:
            raise ValueError("RawSighting requires source_id or domain_id")
        return self


class ProbeJobEvent(InofraModel):
    job_id: UUID
    job_type: Literal["PROBE_SOURCE", "MAP_DOMAIN", "REPROBE_SOURCE"]
    source_id: UUID | None = None
    domain_id: UUID | None = None
    target_url: str | None = None
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO
    requested_by_tenant_id: UUID | None = None
    created_at: datetime


class ScrapeTriggerEvent(InofraModel):
    trigger_id: UUID
    dedup_key: str
    canonical_url: str
    trigger_reason: Literal["NEW_URL", "PAGE_CHANGED"]
    content_hash: str | None = None
    diff_summary: str | None = None
    source_id: UUID | None = None
    domain_id: UUID | None = None
    created_at: datetime

    @model_validator(mode="after")
    def _validate_origin_present(self) -> ScrapeTriggerEvent:
        if self.source_id is None and self.domain_id is None:
            raise ValueError("ScrapeTriggerEvent requires source_id or domain_id")
        return self


class MatchEventMessage(InofraModel):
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
    def _validate_origin_present(self) -> MatchEventMessage:
        if self.source_id is None and self.domain_id is None:
            raise ValueError("MatchEventMessage requires source_id or domain_id")
        return self
