"""L7 Playwright headless browser fallback adapter."""

from __future__ import annotations

import asyncio
import time
from typing import Any
from urllib.parse import urlsplit

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url
from core.ports.http import BrowserPort
from core.probing.engine import SourceFetchError, detect_captcha
from integrations.source_adapters.l6_html_diff import (
    extract_clean_text_and_diff_sync,
    extract_json_ld_items_sync,
    extract_link_density_cards_sync,
)


def _analyze_rendered_html_sync(
    html: str,
    url: str,
    tracking_mode_hint: TrackingModeHint,
    max_items: int,
) -> tuple[bool, str, dict[str, Any]]:
    if tracking_mode_hint == TrackingModeHint.PAGE_DIFF:
        title, _h, snap, _diff = extract_clean_text_and_diff_sync(
            html, url, prev_hash=None, prev_text=None
        )
        if not snap.strip():
            return False, "Browser rendered empty page text", {}
        return (
            True,
            f"Browser PAGE_DIFF ready ({title})",
            {
                "tracking_mode": TrackingMode.PAGE_DIFF.value,
                "extraction_strategy": "page_diff",
                "sample_items_count": 1,
            },
        )

    ld_items = extract_json_ld_items_sync(html, url, max_items=max_items)
    if ld_items:
        return (
            True,
            f"Browser extracted {len(ld_items)} JSON-LD items",
            {
                "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                "extraction_strategy": "json_ld",
                "sample_items_count": len(ld_items),
            },
        )

    card_items = extract_link_density_cards_sync(html, url, max_items=max_items)
    if card_items:
        return (
            True,
            f"Browser extracted {len(card_items)} link-density cards",
            {
                "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                "extraction_strategy": "cards",
                "sample_items_count": len(card_items),
            },
        )

    if tracking_mode_hint == TrackingModeHint.AUTO:
        title, _h, snap, _diff = extract_clean_text_and_diff_sync(
            html, url, prev_hash=None, prev_text=None
        )
        if snap.strip():
            return (
                True,
                f"Browser fallback to PAGE_DIFF ({title})",
                {
                    "tracking_mode": TrackingMode.PAGE_DIFF.value,
                    "extraction_strategy": "page_diff",
                    "sample_items_count": 1,
                },
            )

    return False, "No extractable content after browser rendering", {}


class L7BrowserAdapter:
    """Headless Chromium fallback adapter using BrowserPort."""

    layer = DetectionLayer.L7_BROWSER

    def __init__(self, browser: BrowserPort, *, max_items: int = 50) -> None:
        self._browser = browser
        self._max_items = max(1, int(max_items))

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        start = time.monotonic()
        if urlsplit(url).scheme.lower() not in {"http", "https"}:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason="L7 browser probe requires http/https URL",
            )

        try:
            html = await self._browser.render_html(url)
        except Exception as exc:  # noqa: BLE001
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                reason=f"Browser render error: {exc}",
            )

        elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
        if detect_captcha(html):
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=403,
                reason="CAPTCHA challenge detected in rendered HTML",
            )

        succeeded, reason, config = await asyncio.to_thread(
            _analyze_rendered_html_sync,
            html,
            url,
            tracking_mode_hint,
            self._max_items,
        )
        return ProbeAttempt(
            layer=self.layer,
            succeeded=succeeded,
            latency_ms=max(0, int((time.monotonic() - start) * 1000)),
            status_code=200 if succeeded else None,
            reason=reason,
            candidate_config=config,
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        try:
            html = await self._browser.render_html(source.canonical_base_url)
        except Exception as exc:  # noqa: BLE001
            raise SourceFetchError(f"Browser render failed: {exc}") from exc

        if detect_captcha(html):
            raise SourceFetchError(
                "CAPTCHA wall encountered during browser render",
                status_code=403,
                body_sample=html[:500],
                captcha_detected=True,
            )

        if source.tracking_mode == TrackingMode.PAGE_DIFF:
            title, content_hash, text_snapshot, diff_summary = await asyncio.to_thread(
                extract_clean_text_and_diff_sync,
                html,
                source.canonical_base_url,
                prev_hash=source.last_content_hash,
                prev_text=source.last_text_snapshot,
            )
            try:
                canon = canonicalize_url(source.canonical_base_url)
            except ValueError:
                canon = source.canonical_base_url
            item = RawItem(
                canonical_url=canon,
                raw_url=source.canonical_base_url,
                title=title,
                snippet=text_snapshot.decode("utf-8", errors="replace")[:300],
                content_hash=content_hash,
                text_snapshot=text_snapshot,
                diff_summary=diff_summary,
            )
            return [item], {
                "status_code": 200,
                "not_modified": False,
                "last_content_hash": content_hash,
                "last_text_snapshot": text_snapshot,
            }

        items = await asyncio.to_thread(
            extract_json_ld_items_sync, html, source.canonical_base_url, self._max_items
        )
        if not items:
            items = await asyncio.to_thread(
                extract_link_density_cards_sync,
                html,
                source.canonical_base_url,
                self._max_items,
            )
        return items, {"status_code": 200, "not_modified": False}
