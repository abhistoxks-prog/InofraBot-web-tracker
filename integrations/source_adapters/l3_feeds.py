"""L3 RSS, Atom, and JSON Feed discovery & parsing adapter."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from calendar import timegm
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

import feedparser
from bs4 import BeautifulSoup

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url
from core.ports.http import HttpClientPort, HttpResponse
from core.probing.engine import SourceFetchError

_FEED_MIME_TYPES = (
    "application/rss+xml",
    "application/atom+xml",
    "application/feed+json",
    "application/json",
    "application/xml",
    "text/xml",
)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")


def _clean_snippet(raw: str, limit: int = 500) -> str:
    stripped = _HTML_TAG_RE.sub(" ", raw or "")
    return _WHITESPACE_RE.sub(" ", stripped).strip()[:limit]


def _safe_canon(url: str) -> str:
    try:
        return canonicalize_url(url)
    except ValueError:
        return url


def _parse_iso_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _is_json_feed_payload(data: Any) -> bool:
    if not isinstance(data, dict):
        return False
    version = str(data.get("version") or "")
    return "jsonfeed.org" in version or (
        isinstance(data.get("items"), list) and "title" in data
    )


def _parse_json_feed_sync(body: bytes, base_url: str, max_items: int) -> list[RawItem]:
    data = json.loads(body.decode("utf-8"))
    if not _is_json_feed_payload(data):
        raise ValueError("Not a JSON Feed document")
    items: list[RawItem] = []
    for entry in (data.get("items") or [])[:max_items]:
        if not isinstance(entry, dict):
            continue
        raw_url = str(
            entry.get("url") or entry.get("external_url") or entry.get("id") or base_url
        )
        resolved = urljoin(base_url, raw_url)
        canon = _safe_canon(resolved)
        title = _WHITESPACE_RE.sub(" ", str(entry.get("title") or canon)).strip()
        raw_content = (
            entry.get("summary")
            or entry.get("content_text")
            or entry.get("content_html")
            or ""
        )
        summary = _clean_snippet(str(raw_content))
        pub_dt = _parse_iso_dt(entry.get("date_published") or entry.get("date_modified"))
        digest = hashlib.sha256(f"{canon}|{title}|{summary[:200]}".encode()).hexdigest()
        items.append(
            RawItem(
                canonical_url=canon,
                raw_url=resolved,
                title=title,
                snippet=summary,
                published_at=pub_dt,
                content_hash=digest,
            )
        )
    return items


def _parse_xml_feed_sync(body: bytes, base_url: str, max_items: int) -> tuple[list[RawItem], str]:
    parsed = feedparser.parse(body)
    version = str(getattr(parsed, "version", "") or "")
    entries = list(getattr(parsed, "entries", []) or [])
    if not version and not entries:
        bozo_exc = getattr(parsed, "bozo_exception", None)
        raise ValueError(f"Not an RSS/Atom feed ({bozo_exc})")

    items: list[RawItem] = []
    for entry in entries[:max_items]:
        raw_link = str(entry.get("link") or entry.get("id") or base_url).strip()
        resolved = urljoin(base_url, raw_link)
        canon = _safe_canon(resolved)
        title = _WHITESPACE_RE.sub(" ", str(entry.get("title") or canon)).strip()
        raw_summary = str(entry.get("summary") or entry.get("description") or "")
        if not raw_summary and entry.get("content"):
            first_content = entry["content"][0]
            if isinstance(first_content, dict):
                raw_summary = str(first_content.get("value") or "")
        summary = _clean_snippet(raw_summary)
        pub_struct = entry.get("published_parsed") or entry.get("updated_parsed")
        pub_dt = (
            datetime.fromtimestamp(timegm(pub_struct), tz=UTC)
            if pub_struct is not None
            else None
        )
        digest = hashlib.sha256(f"{canon}|{title}|{summary[:200]}".encode()).hexdigest()
        items.append(
            RawItem(
                canonical_url=canon,
                raw_url=resolved,
                title=title,
                snippet=summary,
                published_at=pub_dt,
                content_hash=digest,
            )
        )
    return items, version or "rss"


def _discover_feed_links_sync(html: str, base_url: str) -> list[tuple[str, str]]:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")

    discovered: list[tuple[str, str]] = []
    seen: set[str] = set()
    for link in soup.find_all("link", href=True):
        raw_rel = link.get("rel")
        rels = (
            {str(r).strip().lower() for r in raw_rel}
            if isinstance(raw_rel, list)
            else {r.strip().lower() for r in str(raw_rel or "").split()}
        )
        if "alternate" not in rels:
            continue
        mime = str(link.get("type") or "").split(";", 1)[0].strip().lower()
        if mime not in _FEED_MIME_TYPES:
            continue
        href = urljoin(base_url, str(link["href"]).strip())
        if href not in seen:
            seen.add(href)
            discovered.append((href, mime))
    return discovered


class L3FeedAdapter:
    """Discovers and parses RSS, Atom, and JSON Feeds."""

    layer = DetectionLayer.L3_FEED

    def __init__(self, http_client: HttpClientPort, *, max_items: int = 50) -> None:
        self._http = http_client
        self._max_items = max(1, int(max_items))

    @staticmethod
    def _content_type(resp: HttpResponse) -> str:
        for k, v in resp.headers.items():
            if k.lower() == "content-type":
                return v.split(";", 1)[0].strip().lower()
        return ""

    async def _try_parse_response(
        self, resp: HttpResponse
    ) -> tuple[list[RawItem], str] | None:
        if resp.status_code >= 400 or not resp.body:
            return None
        ct = self._content_type(resp)
        body_lstrip = resp.body.lstrip()

        # JSON Feed check
        if (
            "feed+json" in ct
            or ct == "application/json"
            or body_lstrip.startswith(b"{")
        ):
            try:
                items = await asyncio.to_thread(
                    _parse_json_feed_sync, resp.body, resp.url, self._max_items
                )
                return items, "jsonfeed"
            except Exception:  # noqa: BLE001
                if "feed+json" in ct or ct == "application/json":
                    return None

        # XML / RSS / Atom check (avoid parsing HTML as RSS unless XML/feed-like)
        is_html = ct in {"text/html", "application/xhtml+xml"}
        head_lower = body_lstrip[:512].lower()
        looks_xml = (
            body_lstrip.startswith(b"<?xml")
            or b"<rss" in head_lower
            or b"<feed" in head_lower
        )
        if not is_html or looks_xml:
            try:
                items, fmt = await asyncio.to_thread(
                    _parse_xml_feed_sync, resp.body, resp.url, self._max_items
                )
                return items, fmt
            except Exception:  # noqa: BLE001
                return None

        return None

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
                reason="L3 feed probe requires http/https URL",
            )

        ctx = extra_context if extra_context is not None else {}
        resp: HttpResponse | None = ctx.get("_initial_response")
        if resp is None:
            try:
                resp = await self._http.request("GET", url, timeout_sec=10.0)
            except Exception as exc:  # noqa: BLE001
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=False,
                    latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                    reason=f"L3 feed HTTP error: {exc}",
                )
            if resp.status_code == 200:
                ctx["_initial_response"] = resp

        if resp.status_code >= 400:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                status_code=resp.status_code,
                reason=f"HTTP {resp.status_code} fetching {url}",
            )

        direct = await self._try_parse_response(resp)
        if direct is not None:
            items, fmt = direct
            return ProbeAttempt(
                layer=self.layer,
                succeeded=True,
                latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                status_code=resp.status_code,
                reason=f"Direct {fmt} feed detected",
                candidate_config={
                    "feed_url": resp.url,
                    "feed_format": fmt,
                    "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                    "sample_items_count": len(items),
                },
            )

        # HTML <link rel="alternate" ...> discovery
        html = resp.body.decode("utf-8", errors="replace")
        candidates = await asyncio.to_thread(_discover_feed_links_sync, html, resp.url)
        for feed_url, _mime in candidates[:5]:
            try:
                feed_resp = await self._http.request("GET", feed_url, timeout_sec=10.0)
            except Exception:  # noqa: BLE001
                continue
            parsed = await self._try_parse_response(feed_resp)
            if parsed is not None:
                items, fmt = parsed
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=True,
                    latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                    status_code=feed_resp.status_code,
                    reason=f"Discovered {fmt} feed link: {feed_url}",
                    candidate_config={
                        "feed_url": feed_resp.url,
                        "feed_format": fmt,
                        "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                        "sample_items_count": len(items),
                    },
                )

        return ProbeAttempt(
            layer=self.layer,
            succeeded=False,
            latency_ms=max(0, int((time.monotonic() - start) * 1000)),
            status_code=resp.status_code,
            reason="No RSS, Atom, or JSON Feed found",
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        feed_url = str(source.method_config.get("feed_url") or source.canonical_base_url)
        resp = await self._http.request(
            "GET",
            feed_url,
            etag=source.etag,
            last_modified=source.last_modified,
            timeout_sec=12.0,
        )
        if resp.not_modified:
            return [], {
                "status_code": 304,
                "not_modified": True,
                "etag": resp.etag,
                "last_modified": resp.last_modified,
                "headers": resp.headers,
            }
        if resp.status_code >= 400:
            raise SourceFetchError(
                f"Feed fetch HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )

        parsed = await self._try_parse_response(resp)
        if parsed is None:
            raise SourceFetchError(
                f"Failed to parse feed payload from {feed_url}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
                parse_failed=True,
            )

        items, _fmt = parsed
        return items, {
            "status_code": resp.status_code,
            "not_modified": False,
            "etag": resp.etag,
            "last_modified": resp.last_modified,
            "headers": resp.headers,
        }
