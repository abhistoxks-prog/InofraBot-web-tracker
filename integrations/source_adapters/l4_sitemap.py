"""L4 streaming XML/gzip sitemap adapter with bounded memory & same-domain guard."""

from __future__ import annotations

import asyncio
import hashlib
import io
import queue
import threading
import time
import zlib
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
from lxml import etree

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.discovery import SitemapEntry
from core.ports.http import HttpClientPort, HttpResponse
from core.probing.engine import SourceFetchError

_DEFAULT_MAX_ENTRIES = 5000
_DEFAULT_MAX_COMPRESSED_BYTES = 52_428_800  # 50 MB
_DEFAULT_MAX_DECOMPRESSED_BYTES = 52_428_800  # 50 MB
_DEFAULT_MAX_AGE_DAYS: int | None = None
_DEFAULT_MAX_CHILD_SITEMAPS = 5


def _parse_sitemap_datetime(raw: str | None) -> datetime | None:
    if not raw:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if len(cleaned) == 10 and cleaned[4] == "-" and cleaned[7] == "-":
        cleaned = f"{cleaned}T00:00:00+00:00"
    elif cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _humanize_url_title(url: str) -> str:
    path = urlsplit(url).path.strip("/")
    if not path:
        return url
    slug = path.split("/")[-1]
    cleaned = slug.replace("-", " ").replace("_", " ").strip()
    return cleaned.title() if cleaned else url


class _DecompressingQueueStream(io.RawIOBase):
    """Streaming binary reader reading chunks from a queue with gzip & byte-cap safety."""

    def __init__(
        self,
        chunk_queue: queue.Queue[bytes | BaseException | None],
        stop_event: threading.Event,
        *,
        max_decompressed_bytes: int,
        force_gzip: bool = False,
    ) -> None:
        self._queue = chunk_queue
        self._stop_event = stop_event
        self._max_decompressed_bytes = max_decompressed_bytes
        self._force_gzip = force_gzip
        self._decompressor: zlib._Decompress | None = None
        self._gzip_checked = False
        self._buffer = bytearray()
        self._eof = False
        self._decompressed_total = 0
        self.error: BaseException | None = None
        self.cap_exceeded = False

    def readable(self) -> bool:
        return True

    def _pull_next_chunk(self) -> bytes | None:
        while not self._eof:
            item = self._queue.get()
            if item is None:
                self._eof = True
                if self._decompressor is not None:
                    tail = self._decompressor.flush()
                    if tail:
                        self._account_decompressed(len(tail))
                        return tail
                return None
            if isinstance(item, BaseException):
                self.error = item
                self._eof = True
                return None
            if not item:
                continue
            if not self._gzip_checked:
                self._gzip_checked = True
                if self._force_gzip or item[:2] == b"\x1f\x8b":
                    self._decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
            if self._decompressor is not None:
                # Decompress in bounded steps to enforce byte cap strictly
                max_out = max(1, self._max_decompressed_bytes - self._decompressed_total + 1)
                data = self._decompressor.decompress(item, max_length=max_out)
                self._account_decompressed(len(data))
                if self._decompressor.unconsumed_tail or self.cap_exceeded:
                    self.cap_exceeded = True
                    self._stop_event.set()
                    self._eof = True
                    return data
                if data:
                    return data
            else:
                self._account_decompressed(len(item))
                return item
        return None

    def _account_decompressed(self, size: int) -> None:
        self._decompressed_total += size
        if self._decompressed_total > self._max_decompressed_bytes:
            self.cap_exceeded = True
            self._stop_event.set()
            self._eof = True

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        target_len = len(b)
        if target_len == 0:
            return 0
        while len(self._buffer) < target_len and not self._eof:
            chunk = self._pull_next_chunk()
            if chunk is None:
                break
            self._buffer.extend(chunk)
        n = min(target_len, len(self._buffer))
        if n > 0:
            b[:n] = self._buffer[:n]
            del self._buffer[:n]
        return n


def _iterparse_sitemap_stream_sync(
    chunk_queue: queue.Queue[bytes | BaseException | None],
    stop_event: threading.Event,
    *,
    source_root_domain: str,
    max_entries: int,
    max_decompressed_bytes: int,
    max_age_days: int | None,
    force_gzip: bool,
    now: datetime,
) -> tuple[list[str], list[SitemapEntry], BaseException | None]:
    stream = _DecompressingQueueStream(
        chunk_queue,
        stop_event,
        max_decompressed_bytes=max_decompressed_bytes,
        force_gzip=force_gzip,
    )
    child_sitemaps: list[str] = []
    entries: list[SitemapEntry] = []
    seen_locs: set[str] = set()
    cutoff = now - timedelta(days=max_age_days) if max_age_days is not None else None

    try:
        context = etree.iterparse(
            stream,
            events=("end",),
            recover=True,
            resolve_entities=False,
            no_network=True,
        )
        for _event, elem in context:
            tag = etree.QName(elem.tag).localname if isinstance(elem.tag, str) else ""
            if tag == "sitemap":
                loc_el = elem.find("{*}loc")
                if loc_el is not None and loc_el.text:
                    loc = loc_el.text.strip()
                    if registrable_domain(loc) == source_root_domain:
                        child_sitemaps.append(loc)
                elem.clear()
                while elem.getprevious() is not None:
                    del elem.getparent()[0]
            elif tag == "url":
                loc_el = elem.find("{*}loc")
                if loc_el is not None and loc_el.text:
                    raw_loc = loc_el.text.strip()
                    # Same-registrable-domain <loc> guard
                    if registrable_domain(raw_loc) == source_root_domain:
                        try:
                            canon = canonicalize_url(raw_loc)
                        except ValueError:
                            canon = ""
                        if canon and canon not in seen_locs:
                            lastmod_el = elem.find("{*}lastmod")
                            lastmod = _parse_sitemap_datetime(
                                lastmod_el.text if lastmod_el is not None else None
                            )
                            if cutoff is not None and lastmod is not None and lastmod < cutoff:
                                pass
                            else:
                                changefreq_el = elem.find("{*}changefreq")
                                priority_el = elem.find("{*}priority")
                                priority_val: float | None = None
                                if priority_el is not None and priority_el.text:
                                    try:
                                        priority_val = float(priority_el.text.strip())
                                    except ValueError:
                                        priority_val = None
                                seen_locs.add(canon)
                                entries.append(
                                    SitemapEntry(
                                        loc=canon,
                                        lastmod=lastmod,
                                        changefreq=(
                                            changefreq_el.text.strip()
                                            if changefreq_el is not None and changefreq_el.text
                                            else None
                                        ),
                                        priority=priority_val,
                                    )
                                )
                elem.clear()
                while elem.getprevious() is not None:
                    del elem.getparent()[0]
                if len(entries) >= max_entries or stream.cap_exceeded:
                    stop_event.set()
                    break
    except Exception as exc:  # noqa: BLE001
        if stream.error is None and not entries and not child_sitemaps:
            return child_sitemaps, entries, exc
    finally:
        stop_event.set()

    return child_sitemaps, entries, stream.error


def _extract_robots_sitemaps(robots_text: str, root_domain: str) -> list[str]:
    urls: list[str] = []
    for line in robots_text.splitlines():
        stripped = line.strip()
        if stripped.lower().startswith("sitemap:"):
            candidate = stripped.split(":", 1)[1].strip()
            if registrable_domain(candidate) == root_domain:
                urls.append(candidate)
    return urls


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
                    await asyncio.to_thread(chunk_queue.put, chunk)
            except BaseException as exc:  # noqa: BLE001
                await asyncio.to_thread(chunk_queue.put, exc)
            finally:
                await asyncio.to_thread(chunk_queue.put, None)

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
