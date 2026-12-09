"""L4 streaming XML/gzip sitemap adapter with bounded memory & same-domain guard."""

from __future__ import annotations

import asyncio
import hashlib
import queue
import threading
import time
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.sitemap import (
    DEFAULT_MAX_DECOMPRESSED_BYTES as _DEFAULT_MAX_DECOMPRESSED_BYTES,
)
from core.normalization.sitemap import (
    extract_robots_sitemaps as _extract_robots_sitemaps,
)
from core.normalization.sitemap import (
    iterparse_sitemap_queue_stream as _iterparse_sitemap_stream_sync,
)
from core.normalization.url import registrable_domain
from core.ports.discovery import SitemapEntry
from core.ports.http import HttpClientPort, HttpResponse
from core.probing.engine import SourceFetchError

_DEFAULT_MAX_ENTRIES = 5000
_DEFAULT_MAX_COMPRESSED_BYTES = 52_428_800  # 50 MB
_DEFAULT_MAX_AGE_DAYS: int | None = None
_DEFAULT_MAX_CHILD_SITEMAPS = 5


def _humanize_url_title(url: str) -> str:
    path = urlsplit(url).path.strip("/")
    if not path:
        return url
    slug = path.split("/")[-1]
    cleaned = slug.replace("-", " ").replace("_", " ").strip()
    return cleaned.title() if cleaned else url


def _extract_html_sitemap_links(html: str, base_url: str, root_domain: str) -> list[str]:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")
    urls: list[str] = []
    for tag in soup.find_all("link", href=True):
        raw_rel = tag.get("rel")
        rels = (
            {str(r).strip().lower() for r in raw_rel}
            if isinstance(raw_rel, list)
            else {r.strip().lower() for r in str(raw_rel or "").split()}
        )
        if "sitemap" in rels:
            resolved = urljoin(base_url, str(tag["href"]).strip())
            if registrable_domain(resolved) == root_domain:
                urls.append(resolved)
    return urls


def _put_chunk_sync(
    q: queue.Queue[bytes | BaseException | None],
    item: bytes | BaseException | None,
    stop_event: threading.Event,
) -> bool:
    while not stop_event.is_set():
        try:
            q.put(item, timeout=0.05)
            return True
        except queue.Full:
            continue
    return False


class L4SitemapAdapter:
    """Streaming XML & gzipped sitemap adapter enforcing domain & resource caps."""

    layer = DetectionLayer.L4_SITEMAP

    def __init__(
        self,
        http_client: HttpClientPort,
        *,
        max_entries: int = _DEFAULT_MAX_ENTRIES,
        max_compressed_bytes: int = _DEFAULT_MAX_COMPRESSED_BYTES,
        max_decompressed_bytes: int = _DEFAULT_MAX_DECOMPRESSED_BYTES,
        max_age_days: int | None = _DEFAULT_MAX_AGE_DAYS,
        max_child_sitemaps: int = _DEFAULT_MAX_CHILD_SITEMAPS,
    ) -> None:
        self._http = http_client
        self._max_entries = max(1, int(max_entries))
        self._max_compressed_bytes = max(1024, int(max_compressed_bytes))
        self._max_decompressed_bytes = max(1024, int(max_decompressed_bytes))
        self._max_age_days = max_age_days
        self._max_child_sitemaps = max(1, int(max_child_sitemaps))

    async def _stream_parse_one(
        self,
        sitemap_url: str,
        *,
        source_root_domain: str,
        remaining_entries: int,
    ) -> tuple[list[str], list[SitemapEntry]]:
        chunk_queue: queue.Queue[bytes | BaseException | None] = queue.Queue(maxsize=16)
        stop_event = threading.Event()
        force_gzip = sitemap_url.lower().endswith(".gz")

        async def _producer() -> None:
            try:
                async for chunk in self._http.stream_bytes(
                    sitemap_url,
                    max_bytes=self._max_compressed_bytes,
                    timeout_sec=30.0,
                ):
                    if stop_event.is_set():
                        break
                    if not await asyncio.to_thread(
                        _put_chunk_sync, chunk_queue, chunk, stop_event
                    ):
                        break
            except BaseException as exc:  # noqa: BLE001
                if not isinstance(exc, asyncio.CancelledError) and not stop_event.is_set():
                    await asyncio.to_thread(
                        _put_chunk_sync, chunk_queue, exc, stop_event
                    )
            finally:
                if not stop_event.is_set():
                    await asyncio.to_thread(
                        _put_chunk_sync, chunk_queue, None, stop_event
                    )

        producer_task = asyncio.create_task(_producer())
        try:
            children, entries, err = await asyncio.to_thread(
                _iterparse_sitemap_stream_sync,
                chunk_queue,
                stop_event,
                source_root_domain=source_root_domain,
                max_entries=remaining_entries,
                max_decompressed_bytes=self._max_decompressed_bytes,
                max_age_days=self._max_age_days,
                force_gzip=force_gzip,
                now=datetime.now(UTC),
            )
        finally:
            stop_event.set()
            while True:
                try:
                    chunk_queue.get_nowait()
                except queue.Empty:
                    break
            with suppress(queue.Full):
                chunk_queue.put_nowait(None)
            await producer_task

        if err is not None and not entries and not children:
            raise SourceFetchError(f"Sitemap stream failed for {sitemap_url}: {err}")
        return children, entries

    async def _fetch_sitemap_entries(
        self,
        sitemap_url: str,
        *,
        source_root_domain: str,
        max_entries: int,
    ) -> list[SitemapEntry]:
        queue_urls = [sitemap_url]
        visited: set[str] = set()
        all_entries: list[SitemapEntry] = []
        seen_locs: set[str] = set()
        fetched = 0

        while (
            queue_urls
            and fetched < self._max_child_sitemaps + 1
            and len(all_entries) < max_entries
        ):
            current = queue_urls.pop(0)
            if current in visited or registrable_domain(current) != source_root_domain:
                continue
            visited.add(current)
            fetched += 1
            children, entries = await self._stream_parse_one(
                current,
                source_root_domain=source_root_domain,
                remaining_entries=max_entries - len(all_entries),
            )
            for child in children:
                if child not in visited and registrable_domain(child) == source_root_domain:
                    queue_urls.append(child)
            for entry in entries:
                if entry.loc not in seen_locs:
                    seen_locs.add(entry.loc)
                    all_entries.append(entry)
                    if len(all_entries) >= max_entries:
                        break
        return all_entries

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        start = time.monotonic()
        parts = urlsplit(url.strip())
        if parts.scheme.lower() not in {"http", "https"} or not parts.netloc:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason="L4 sitemap requires http/https URL",
            )

        root_domain = registrable_domain(url)
        origin = f"{parts.scheme.lower()}://{parts.netloc.lower()}"
        candidates: list[str] = []

        path_lower = parts.path.lower()
        if "sitemap" in path_lower or path_lower.endswith((".xml", ".xml.gz")):
            candidates.append(url.strip())

        ctx = extra_context if extra_context is not None else {}
        initial: HttpResponse | None = ctx.get("_initial_response")
        if initial is not None and initial.body:
            html = initial.body.decode("utf-8", errors="replace")
            candidates.extend(_extract_html_sitemap_links(html, initial.url, root_domain))

        try:
            robots_resp = await self._http.request(
                "GET", f"{origin}/robots.txt", timeout_sec=5.0
            )
            if robots_resp.status_code == 200 and robots_resp.body:
                candidates.extend(
                    _extract_robots_sitemaps(
                        robots_resp.body.decode("utf-8", errors="replace"), root_domain
                    )
                )
        except Exception:  # noqa: BLE001
            pass

        candidates.extend(
            [
                f"{origin}/sitemap.xml",
                f"{origin}/sitemap.xml.gz",
                f"{origin}/sitemap_index.xml",
            ]
        )

        deduped_candidates = list(dict.fromkeys(candidates))
        for candidate in deduped_candidates[:5]:
            if registrable_domain(candidate) != root_domain:
                continue
            try:
                entries = await self._fetch_sitemap_entries(
                    candidate,
                    source_root_domain=root_domain,
                    max_entries=min(self._max_entries, 50),
                )
            except Exception:  # noqa: BLE001
                continue
            if entries:
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=True,
                    latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                    status_code=200,
                    reason=f"Sitemap discovered at {candidate}",
                    candidate_config={
                        "sitemap_url": candidate,
                        "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                        "sample_items_count": len(entries),
                    },
                )

        return ProbeAttempt(
            layer=self.layer,
            succeeded=False,
            latency_ms=max(0, int((time.monotonic() - start) * 1000)),
            reason="No valid same-domain sitemap entries found",
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        sitemap_url = str(source.method_config.get("sitemap_url") or source.canonical_base_url)
        root_domain = registrable_domain(source.domain or source.canonical_base_url)
        entries = await self._fetch_sitemap_entries(
            sitemap_url,
            source_root_domain=root_domain,
            max_entries=self._max_entries,
        )

        items: list[RawItem] = []
        for entry in entries:
            lastmod_iso = entry.lastmod.isoformat() if entry.lastmod else ""
            digest = hashlib.sha256(f"{entry.loc}|{lastmod_iso}".encode()).hexdigest()
            items.append(
                RawItem(
                    canonical_url=entry.loc,
                    raw_url=entry.loc,
                    title=_humanize_url_title(entry.loc),
                    snippet="",
                    published_at=entry.lastmod,
                    lastmod_at=entry.lastmod,
                    content_hash=digest,
                )
            )

        return items, {
            "status_code": 200,
            "not_modified": False,
            "lastmod_entries": entries,
        }
