"""Probing and raw-item extraction models."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import Field

from core.models.domain import DetectionLayer, InofraModel, SourceStatus, TrackingMode


class ProbeAttempt(InofraModel):
    layer: DetectionLayer
    succeeded: bool
    latency_ms: int
    status_code: int | None = None
    reason: str = ""
    candidate_config: dict[str, Any] = Field(default_factory=dict)


class ProbeResult(InofraModel):
    canonical_base_url: str
    selected_layer: DetectionLayer | None = None
    tracking_mode: TrackingMode
    method_config: dict[str, Any] = Field(default_factory=dict)
    status: SourceStatus
    attempts: list[ProbeAttempt] = Field(default_factory=list)
    sample_items_count: int = 0


class RawItem(InofraModel):
    canonical_url: str
    raw_url: str
    title: str
    snippet: str = ""
    published_at: datetime | None = None
    lastmod_at: datetime | None = None
    content_hash: str
    text_snapshot: bytes | None = None
    diff_summary: str | None = None
    entities: list[str] = Field(default_factory=list)
    extra: dict[str, Any] = Field(default_factory=dict)
