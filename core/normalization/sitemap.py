"""Pure streaming XML/gzip sitemap parsing & bounded decompression helpers."""

from __future__ import annotations

import io
import queue
import threading
import zlib
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import BinaryIO

from lxml import etree

from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.discovery import SitemapEntry

DEFAULT_MAX_DECOMPRESSED_BYTES = 52_428_800  # 50 MB


def parse_sitemap_datetime(raw: str | None) -> datetime | None:
    """Parse ISO-8601 / W3C sitemap date or datetime strings into UTC-aware datetimes."""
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


def extract_robots_sitemaps(robots_text: str, root_domain: str) -> list[str]:
    """Extract same-registrable-domain Sitemap: directives from robots.txt text."""
    urls: list[str] = []
    for line in robots_text.splitlines():
        stripped = line.strip()
        if stripped.lower().startswith("sitemap:"):
            candidate = stripped.split(":", 1)[1].strip()
            if registrable_domain(candidate) == root_domain:
                urls.append(candidate)
    return urls


class BoundedSitemapStream(io.RawIOBase):
    """Streaming binary reader with bounded gzip decompression & uncompressed byte cap."""

    def __init__(
        self,
        raw_bytes: bytes,
        *,
        max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
        chunk_size: int = 65_536,
    ) -> None:
        self._raw = raw_bytes
        self._offset = 0
        self._chunk_size = max(1, int(chunk_size))
        self._max_decompressed_bytes = max(1, int(max_decompressed_bytes))
        self._is_gzip = raw_bytes[:2] == b"\x1f\x8b"
        self._decompressor = (
            zlib.decompressobj(16 + zlib.MAX_WBITS) if self._is_gzip else None
        )
        self._decompressed_total = 0
        self._buffer = bytearray()
        self._eof = False
        self.cap_exceeded = False

    def readable(self) -> bool:
        return True

    def _pull_next_chunk(self) -> bytes | None:
        while not self._eof:
            remaining = self._max_decompressed_bytes - self._decompressed_total
            if remaining <= 0:
                if self._offset < len(self._raw) or (
                    self._decompressor is not None
                    and bool(self._decompressor.unconsumed_tail)
                ):
                    self.cap_exceeded = True
                self._eof = True
                return None

            if self._offset >= len(self._raw):
                self._eof = True
                if self._decompressor is not None:
                    tail = self._decompressor.flush()
                    if tail:
                        if len(tail) > remaining:
                            tail = tail[:remaining]
                            self.cap_exceeded = True
                        self._decompressed_total += len(tail)
                        return tail
                return None

            if self._decompressor is not None:
                end = min(len(self._raw), self._offset + self._chunk_size)
                compressed_chunk = self._raw[self._offset : end]
                self._offset = end
                data = self._decompressor.decompress(compressed_chunk, max_length=remaining)
                self._decompressed_total += len(data)
                if self._decompressor.unconsumed_tail:
                    self.cap_exceeded = True
                    self._eof = True
                    return data or None
                if data:
                    return data
            else:
                step = min(self._chunk_size, remaining)
                end = min(len(self._raw), self._offset + step)
                chunk = self._raw[self._offset : end]
                self._offset = end
                self._decompressed_total += len(chunk)
                if (
                    self._offset < len(self._raw)
                    and self._decompressed_total >= self._max_decompressed_bytes
                ):
                    self.cap_exceeded = True
                    self._eof = True
                elif self._offset >= len(self._raw):
                    self._eof = True
                return chunk or None
        return None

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


class DecompressingQueueStream(io.RawIOBase):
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
            if self._stop_event.is_set():
                self._eof = True
                return None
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


def _clear_element(elem: etree._Element) -> None:
    elem.clear()
    parent = elem.getparent()
    if parent is not None:
        while elem.getprevious() is not None:
            del parent[0]


def iterparse_sitemap_xml(
    stream: io.RawIOBase | BinaryIO,
    *,
    source_root_domain: str,
    max_entries: int,
    max_age_days: int | None = None,
    now: datetime | None = None,
    url_filter: Callable[[str], bool] | None = None,
    should_stop: Callable[[], bool] | None = None,
    on_stop: Callable[[], None] | None = None,
) -> tuple[list[str], list[SitemapEntry]]:
    """Stream-parse an XML sitemap or sitemap index returning (child_sitemaps, entries)."""
    child_sitemaps: list[str] = []
    entries: list[SitemapEntry] = []
    seen_locs: set[str] = set()
    ref_now = now or datetime.now(UTC)
    cutoff = ref_now - timedelta(days=max_age_days) if max_age_days is not None else None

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
            _clear_element(elem)
        elif tag == "url":
            loc_el = elem.find("{*}loc")
            if loc_el is not None and loc_el.text and len(entries) < max_entries:
                raw_loc = loc_el.text.strip()
                if registrable_domain(raw_loc) == source_root_domain:
                    try:
                        canon = canonicalize_url(raw_loc)
                    except ValueError:
                        canon = ""
                    if (
                        canon
                        and canon not in seen_locs
                        and (url_filter is None or url_filter(canon))
                    ):
                        lastmod_el = elem.find("{*}lastmod")
                        lastmod = parse_sitemap_datetime(
                            lastmod_el.text if lastmod_el is not None else None
                        )
                        if cutoff is None or lastmod is None or lastmod >= cutoff:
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
            _clear_element(elem)
            if len(entries) >= max_entries or (should_stop is not None and should_stop()):
                if on_stop is not None:
                    on_stop()
                break

    return child_sitemaps, entries


def parse_sitemap_bytes(
    raw_bytes: bytes,
    *,
    source_root_domain: str,
    max_entries: int,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
    max_age_days: int | None = None,
    now: datetime | None = None,
    url_filter: Callable[[str], bool] | None = None,
) -> tuple[list[str], list[SitemapEntry]]:
    """Stream-parse in-memory XML or gzipped XML sitemap bytes safely."""
    stream = BoundedSitemapStream(
        raw_bytes,
        max_decompressed_bytes=max_decompressed_bytes,
    )
    return iterparse_sitemap_xml(
        stream,
        source_root_domain=source_root_domain,
        max_entries=max_entries,
        max_age_days=max_age_days,
        now=now,
        url_filter=url_filter,
        should_stop=lambda: stream.cap_exceeded,
    )


def iterparse_sitemap_queue_stream(
    chunk_queue: queue.Queue[bytes | BaseException | None],
    stop_event: threading.Event,
    *,
    source_root_domain: str,
    max_entries: int,
    max_decompressed_bytes: int = DEFAULT_MAX_DECOMPRESSED_BYTES,
    max_age_days: int | None = None,
    force_gzip: bool = False,
    now: datetime | None = None,
    url_filter: Callable[[str], bool] | None = None,
) -> tuple[list[str], list[SitemapEntry], BaseException | None]:
    """Stream-parse queued HTTP body chunks with bounded gzip decompression."""
    stream = DecompressingQueueStream(
        chunk_queue,
        stop_event,
        max_decompressed_bytes=max_decompressed_bytes,
        force_gzip=force_gzip,
    )
    child_sitemaps: list[str] = []
    entries: list[SitemapEntry] = []

    try:
        child_sitemaps, entries = iterparse_sitemap_xml(
            stream,
            source_root_domain=source_root_domain,
            max_entries=max_entries,
            max_age_days=max_age_days,
            now=now,
            url_filter=url_filter,
            should_stop=lambda: stream.cap_exceeded,
            on_stop=stop_event.set,
        )
    except Exception as exc:  # noqa: BLE001
        if stream.error is None and not entries and not child_sitemaps:
            return child_sitemaps, entries, exc
    finally:
        stop_event.set()

    return child_sitemaps, entries, stream.error
