"""Source adapter, sitemap entry, and Certificate Transparency discovery ports."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol

from core.models.domain import DetectionLayer, InofraModel, Source, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem


class SitemapEntry(InofraModel):
    loc: str
    lastmod: datetime | None = None
    changefreq: str | None = None
    priority: float | None = None


class SourceAdapterProtocol(Protocol):
    layer: DetectionLayer

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt: ...

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]: ...


class CTSubdomainPort(Protocol):
    async def discover_subdomains(self, root_domain: str) -> list[str]: ...
