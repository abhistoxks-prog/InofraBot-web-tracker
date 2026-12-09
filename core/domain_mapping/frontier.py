"""Change-Graph frontier stepping, diffing, and sitemap <lastmod> diff triggering."""

from __future__ import annotations

import asyncio
import difflib
import hashlib
from datetime import UTC, datetime
from urllib.parse import urljoin
from uuid import UUID, uuid4

from bs4 import BeautifulSoup

from core.domain_mapping.traps import is_crawler_trap
from core.models.domain import (
    CrawlFrontierPage,
    Domain,
    FrontierPageStatus,
    InofraModel,
)
from core.normalization.url import canonicalize_url
from core.ports.discovery import SitemapEntry
from core.ports.storage import StoragePort

MAX_LASTMOD_DIFFS_PER_POLL = 25
_MAX_DIFF_CHARS = 4000


def _normalize_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


class FrontierStepResult(InofraModel):
    """Outcome of processing a single Change-Graph / Deep-Crawl frontier page."""

    new_linked_urls: list[str]
    page_changed: bool
    new_hash: str
    new_text_snapshot: bytes
    diff_summary: str | None = None
    updated_heat_score: float
    next_check_sec: int


def _extract_and_diff_sync(
    html: str,
    page_url: str,
    *,
    allow_patterns: list[str],
    deny_patterns: list[str],
    root_domain: str,
    prev_hash: str | None,
    prev_text: bytes | None,
) -> tuple[list[str], bool, str, bytes, str | None]:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")

    try:
        self_canon = canonicalize_url(page_url)
    except ValueError:
        self_canon = page_url

    linked_urls: list[str] = []
    seen_urls: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith("#"):
            continue
        resolved = urljoin(page_url, href)
        try:
            canon = canonicalize_url(resolved)
        except ValueError:
            continue
        if canon == self_canon or canon in seen_urls:
            continue
        if is_crawler_trap(
            canon,
            allow_patterns=allow_patterns,
            deny_patterns=deny_patterns,
            root_domain=root_domain,
        ):
            continue
        seen_urls.add(canon)
        linked_urls.append(canon)

    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()

    raw_text = soup.get_text(separator="\n")
    lines = [line.strip() for line in raw_text.splitlines() if line.strip()]
    normalized_text = "\n".join(lines)
    new_snapshot = normalized_text.encode("utf-8")
    new_hash = hashlib.sha256(new_snapshot).hexdigest()

    is_baseline = prev_hash is None and prev_text is None
    if is_baseline:
        return linked_urls, False, new_hash, new_snapshot, None

    page_changed = (prev_hash is not None and new_hash != prev_hash) or (
        prev_hash is None
        and prev_text is not None
        and hashlib.sha256(prev_text).hexdigest() != new_hash
    )
    if not page_changed:
        return linked_urls, False, new_hash, new_snapshot, None

    diff_summary: str | None = None
    if prev_text is not None:
        prev_lines = prev_text.decode("utf-8", errors="replace").splitlines()
        diff_lines = list(
            difflib.unified_diff(
                prev_lines,
                lines,
                fromfile="previous",
                tofile="current",
                lineterm="",
                n=2,
            )
        )
        if diff_lines:
            joined = "\n".join(diff_lines)
            diff_summary = joined[:_MAX_DIFF_CHARS]

    return linked_urls, True, new_hash, new_snapshot, diff_summary


class ChangeGraphFrontier:
    """Extracts links, computes line-level diffs, and adapts frontier heat/intervals."""

    def __init__(self, *, min_check_sec: int = 300, max_check_sec: int = 86_400) -> None:
        self._min_check_sec = min_check_sec
        self._max_check_sec = max_check_sec

    def _compute_schedule(self, current_heat: float, changed: bool) -> tuple[float, int]:
        clamped = max(0.0, min(1.0, current_heat))
        if changed:
            updated_heat = min(1.0, clamped * 0.6 + 0.4)
        else:
            updated_heat = max(0.05, clamped * 0.8)
        span = max(0, self._max_check_sec - self._min_check_sec)
        next_sec = int(round(self._max_check_sec - updated_heat * span))
        next_sec = max(self._min_check_sec, min(self._max_check_sec, next_sec))
        return round(updated_heat, 4), next_sec

    async def step(
        self,
        domain: Domain,
        page_url: str,
        html: str,
        prev_hash: str | None = None,
        prev_text: bytes | None = None,
        *,
        current_heat_score: float = 0.5,
    ) -> FrontierStepResult:
        """Process fetched HTML for a frontier page without blocking the event loop."""
        (
            new_linked_urls,
            page_changed,
            new_hash,
            new_text_snapshot,
            diff_summary,
        ) = await asyncio.to_thread(
            _extract_and_diff_sync,
            html,
            page_url,
            allow_patterns=domain.allow_patterns,
            deny_patterns=domain.deny_patterns,
            root_domain=domain.root_domain,
            prev_hash=prev_hash,
            prev_text=prev_text,
        )
        updated_heat, next_check_sec = self._compute_schedule(current_heat_score, page_changed)
        return FrontierStepResult(
            new_linked_urls=new_linked_urls,
            page_changed=page_changed,
            new_hash=new_hash,
            new_text_snapshot=new_text_snapshot,
            diff_summary=diff_summary,
            updated_heat_score=updated_heat,
            next_check_sec=next_check_sec,
        )


class SitemapLastmodDiffTrigger:
    """Enqueues up to MAX_LASTMOD_DIFFS_PER_POLL pages when sitemap <lastmod> advances."""

    def __init__(
        self,
        storage: StoragePort,
        *,
        max_diffs_per_poll: int = MAX_LASTMOD_DIFFS_PER_POLL,
    ) -> None:
        self._storage = storage
        self._max_diffs_per_poll = max_diffs_per_poll

    async def enqueue_lastmod_diffs(
        self,
        domain: Domain,
        source_id: UUID,
        entries: list[SitemapEntry],
        *,
        now: datetime | None = None,
    ) -> int:
        """Identify existing URLs whose <lastmod> advanced and enqueue frontier checks."""
        ts = _normalize_utc(now or datetime.now(UTC))
        candidates: list[tuple[datetime, str]] = []
        seen_urls: set[str] = set()

        for entry in entries:
            if entry.lastmod is None:
                continue
            entry_lastmod = _normalize_utc(entry.lastmod)
            try:
                canon = canonicalize_url(entry.loc)
            except ValueError:
                continue
            if canon in seen_urls:
                continue
            seen_urls.add(canon)
            if is_crawler_trap(
                canon,
                allow_patterns=domain.allow_patterns,
                deny_patterns=domain.deny_patterns,
                root_domain=domain.root_domain,
            ):
                continue

            seen_item = await self._storage.get_seen_item(source_id, canon)
            if seen_item is None:
                continue
            seen_lastmod = (
                _normalize_utc(seen_item.last_lastmod_at)
                if seen_item.last_lastmod_at is not None
                else None
            )
            if seen_lastmod is None or entry_lastmod > seen_lastmod:
                candidates.append((entry_lastmod, canon))

        # Prioritize most recently modified pages and enforce per-poll cap
        candidates.sort(key=lambda pair: pair[0], reverse=True)
        capped = candidates[: self._max_diffs_per_poll]
        if not capped:
            return 0

        pages = [
            CrawlFrontierPage(
                id=uuid4(),
                domain_id=domain.id,
                canonical_url=canon,
                depth=1,
                discovered_from_url=None,
                heat_score=0.9,
                next_check_at=ts,
                status=FrontierPageStatus.PENDING,
                created_at=ts,
            )
            for _lastmod, canon in capped
        ]
        return await self._storage.enqueue_frontier_pages(pages, requeue_existing=True)
