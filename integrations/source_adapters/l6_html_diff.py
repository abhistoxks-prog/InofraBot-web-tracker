"""L6 HTTP HTML adapter: JSON-LD, link-density cards, and trafilatura/difflib PAGE_DIFF."""

from __future__ import annotations

import asyncio
import difflib
import hashlib
import json
import re
import time
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

import trafilatura
from bs4 import BeautifulSoup

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.http import HttpClientPort, HttpResponse
from core.probing.engine import SourceFetchError, detect_captcha

_MAX_DIFF_CHARS = 4000
_WHITESPACE_RE = re.compile(r"\s+")
_SPA_SHELL_RE = re.compile(
    r"""<div\s+id\s*=\s*["'](?:root|app|__next)["'][^>]*>\s*</div>""",
    re.IGNORECASE,
)
_BOILERPLATE_ANCHOR_TEXT = frozenset(
    {
        "home",
        "about",
        "about us",
        "contact",
        "contact us",
        "privacy",
        "privacy policy",
        "terms",
        "terms of service",
        "login",
        "log in",
        "sign in",
        "sign up",
        "register",
        "subscribe",
        "read more",
        "learn more",
        "menu",
        "search",
        "careers",
        "jobs",
    }
)
_ARTICLE_LD_TYPES = frozenset(
    {
        "newsarticle",
        "article",
        "blogposting",
        "techarticle",
        "report",
        "pressrelease",
        "socialmediaposting",
        "scholarlyarticle",
        "webpage",
    }
)
_CARD_CONTAINER_HINT_RE = re.compile(
    r"(?:post|card|item|story|article|news|entry|release|update|feed|headline)",
    re.IGNORECASE,
)


def _safe_canon(url: str) -> str:
    try:
        return canonicalize_url(url)
    except ValueError:
        return url


def _parse_dt(val: Any) -> datetime | None:
    if not isinstance(val, str) or not val.strip():
        return None
    cleaned = val.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _collect_json_ld_nodes(node: Any, out: list[dict[str, Any]]) -> None:
    if isinstance(node, list):
        for child in node:
            _collect_json_ld_nodes(child, out)
        return
    if not isinstance(node, dict):
        return

    raw_type = node.get("@type")
    types = (
        [str(t).lower() for t in raw_type]
        if isinstance(raw_type, list)
        else ([str(raw_type).lower()] if raw_type else [])
    )

    if "@graph" in node:
        _collect_json_ld_nodes(node["@graph"], out)
    if "itemListElement" in node:
        _collect_json_ld_nodes(node["itemListElement"], out)
    if "item" in node and isinstance(node["item"], dict):
        _collect_json_ld_nodes(node["item"], out)
        return

    if any(t in _ARTICLE_LD_TYPES for t in types) and (
        node.get("headline") or node.get("name")
    ):
        out.append(node)


def extract_json_ld_items_sync(html: str, base_url: str, max_items: int = 50) -> list[RawItem]:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")

    nodes: list[dict[str, Any]] = []
    ld_sel = re.compile(r"application/ld\+json", re.I)
    for script in soup.find_all("script", attrs={"type": ld_sel}):
        raw = script.string or script.get_text() or ""
        if not raw.strip():
            continue
        try:
            data = json.loads(raw)
        except Exception:  # noqa: BLE001
            continue
        _collect_json_ld_nodes(data, nodes)

    items: list[RawItem] = []
    seen_urls: set[str] = set()
    for node in nodes:
        if len(items) >= max_items:
            break
        title = _WHITESPACE_RE.sub(
            " ", str(node.get("headline") or node.get("name") or "")
        ).strip()
        raw_url = str(node.get("url") or node.get("@id") or "").strip()
        if not title or not raw_url:
            continue
        resolved = urljoin(base_url, raw_url)
        if urlsplit(resolved).scheme.lower() not in {"http", "https"}:
            continue
        canon = _safe_canon(resolved)
        if canon in seen_urls:
            continue
        seen_urls.add(canon)
        snippet = _WHITESPACE_RE.sub(" ", str(node.get("description") or "")).strip()[:500]
        pub_dt = _parse_dt(node.get("datePublished") or node.get("dateModified"))
        digest = hashlib.sha256(f"{canon}|{title}|{snippet[:200]}".encode()).hexdigest()
        items.append(
            RawItem(
                canonical_url=canon,
                raw_url=resolved,
                title=title,
                snippet=snippet,
                published_at=pub_dt,
                content_hash=digest,
            )
        )
    return items


def extract_link_density_cards_sync(
    html: str, base_url: str, max_items: int = 50
) -> list[RawItem]:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")

    for chrome in soup(["nav", "header", "footer", "aside", "script", "style", "noscript"]):
        chrome.decompose()

    base_domain = registrable_domain(base_url)
    self_canon = _safe_canon(base_url)

    items: list[RawItem] = []
    seen_urls: set[str] = set()

    def _add_anchor(anchor: Any, container_text: str = "") -> None:
        if len(items) >= max_items:
            return
        href = str(anchor.get("href") or "").strip()
        if not href or href.startswith(("#", "javascript:", "mailto:")):
            return
        resolved = urljoin(base_url, href)
        if urlsplit(resolved).scheme.lower() not in {"http", "https"}:
            return
        if base_domain and registrable_domain(resolved) != base_domain:
            return
        canon = _safe_canon(resolved)
        if canon == self_canon or canon in seen_urls:
            return
        title = _WHITESPACE_RE.sub(" ", anchor.get_text(" ", strip=True)).strip()
        if len(title) < 12 or title.lower() in _BOILERPLATE_ANCHOR_TEXT:
            return
        seen_urls.add(canon)
        snippet = _WHITESPACE_RE.sub(" ", container_text).strip()
        if snippet == title:
            snippet = ""
        snippet = snippet[:500]
        digest = hashlib.sha256(f"{canon}|{title}|{snippet[:200]}".encode()).hexdigest()
        items.append(
            RawItem(
                canonical_url=canon,
                raw_url=resolved,
                title=title,
                snippet=snippet,
                content_hash=digest,
            )
        )

    # 1. Explicit <article> elements
    for article in soup.find_all("article"):
        anchor = article.find("a", href=True)
        if anchor is not None:
            _add_anchor(anchor, article.get_text(" ", strip=True))

    # 2. Card-like containers if needed
    if not items:
        for el in soup.find_all(["div", "li", "section"]):
            classes = " ".join(str(c) for c in (el.get("class") or []))
            if not _CARD_CONTAINER_HINT_RE.search(classes):
                continue
            anchors = el.find_all("a", href=True)
            if 1 <= len(anchors) <= 3:
                _add_anchor(anchors[0], el.get_text(" ", strip=True))

    # 3. Link-density fallback over heading/main anchors
    if not items:
        for heading in soup.find_all(["h1", "h2", "h3", "h4"]):
            anchor = heading.find("a", href=True)
            if anchor is not None:
                _add_anchor(anchor)
        if not items:
            for anchor in soup.find_all("a", href=True):
                _add_anchor(anchor)

    return items


def is_js_shell_html_sync(html: str) -> bool:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")
    has_exec_scripts = any(
        "ld+json" not in str(s.get("type") or "").lower()
        for s in soup.find_all("script")
    )
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    visible_text = _WHITESPACE_RE.sub(" ", soup.get_text(" ", strip=True)).strip()
    if len(visible_text) < 40 and (_SPA_SHELL_RE.search(html) or has_exec_scripts):
        return True
    return False


def extract_clean_text_and_diff_sync(
    html: str,
    page_url: str,
    *,
    prev_hash: str | None,
    prev_text: bytes | None,
) -> tuple[str, str, bytes, str | None]:
    """Extract clean normalized text (trafilatura + BS4 fallback) and compute unified_diff."""
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")

    title_tag = soup.find("title")
    page_title = (
        _WHITESPACE_RE.sub(" ", title_tag.get_text(" ", strip=True)).strip()
        if title_tag is not None
        else ""
    )
    if not page_title:
        h1 = soup.find("h1")
        if h1 is not None:
            page_title = _WHITESPACE_RE.sub(" ", h1.get_text(" ", strip=True)).strip()
    if not page_title:
        page_title = page_url

    traf_text = trafilatura.extract(html, include_comments=False, include_tables=True) or ""
    traf_lines = [line.strip() for line in traf_text.splitlines() if line.strip()]

    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    bs_lines = [line.strip() for line in soup.get_text(separator="\n").splitlines() if line.strip()]

    # Use trafilatura for full-page articles when it preserves content; else BS4 lines
    traf_joined = "\n".join(traf_lines)
    bs_joined = "\n".join(bs_lines)
    chosen_lines = (
        traf_lines if len(traf_joined) >= max(80, len(bs_joined) // 2) else bs_lines
    )
    normalized_text = "\n".join(chosen_lines)
    text_snapshot = normalized_text.encode("utf-8")
    content_hash = hashlib.sha256(text_snapshot).hexdigest()

    diff_summary: str | None = None
    has_prev = prev_text is not None and (prev_hash is None or prev_hash != content_hash)
    if has_prev and prev_text is not None:
        prev_lines = prev_text.decode("utf-8", errors="replace").splitlines()
        diff_lines = list(
            difflib.unified_diff(
                prev_lines,
                chosen_lines,
                fromfile="previous",
                tofile="current",
                lineterm="",
                n=2,
            )
        )
        if diff_lines:
            diff_summary = "\n".join(diff_lines)[:_MAX_DIFF_CHARS]

    return page_title, content_hash, text_snapshot, diff_summary


def analyze_html_for_probe_sync(
    html: str,
    url: str,
    tracking_mode_hint: TrackingModeHint,
    max_items: int,
) -> tuple[bool, str, dict[str, Any]]:
    """Classify HTML page for FEED_DISCOVERY vs PAGE_DIFF vs JS-shell fallback."""
    if tracking_mode_hint == TrackingModeHint.PAGE_DIFF:
        if is_js_shell_html_sync(html):
            return False, "JS-rendered SPA shell with insufficient static text", {}
        title, _h, snap, _diff = extract_clean_text_and_diff_sync(
            html, url, prev_hash=None, prev_text=None
        )
        if not snap.strip():
            return False, "No extractable page text for PAGE_DIFF", {}
        return (
            True,
            f"HTML PAGE_DIFF ready ({title})",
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
            f"Extracted {len(ld_items)} JSON-LD items",
            {
                "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                "extraction_strategy": "json_ld",
                "sample_items_count": len(ld_items),
            },
        )

    if is_js_shell_html_sync(html):
        return False, "JS-rendered SPA shell with insufficient static text", {}

    card_items = extract_link_density_cards_sync(html, url, max_items=max_items)
    if card_items:
        return (
            True,
            f"Extracted {len(card_items)} link-density cards",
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
                f"Fallback to HTML PAGE_DIFF ({title})",
                {
                    "tracking_mode": TrackingMode.PAGE_DIFF.value,
                    "extraction_strategy": "page_diff",
                    "sample_items_count": 1,
                },
            )

    return False, "No structured items or extractable content found in static HTML", {}


class L6HtmlDiffAdapter:
    """HTTP-only HTML adapter supporting JSON-LD, card extraction, and PAGE_DIFF."""

    layer = DetectionLayer.L6_HTML_DIFF

    def __init__(self, http_client: HttpClientPort, *, max_items: int = 50) -> None:
        self._http = http_client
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
                reason="L6 HTML probe requires http/https URL",
            )

        ctx = extra_context if extra_context is not None else {}
        resp: HttpResponse | None = ctx.get("_initial_response")
        if resp is None:
            try:
                resp = await self._http.request("GET", url, timeout_sec=12.0)
            except Exception as exc:  # noqa: BLE001
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=False,
                    latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                    reason=f"L6 HTTP error: {exc}",
                )
            if resp.status_code == 200:
                ctx["_initial_response"] = resp

        elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
        if resp.status_code >= 400:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=resp.status_code,
                reason=f"HTTP {resp.status_code} fetching HTML",
            )

        if detect_captcha(resp.body, resp.headers):
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=resp.status_code,
                reason="CAPTCHA challenge detected in HTML",
            )

        html = resp.body.decode("utf-8", errors="replace")
        succeeded, reason, config = await asyncio.to_thread(
            analyze_html_for_probe_sync,
            html,
            resp.url,
            tracking_mode_hint,
            self._max_items,
        )
        return ProbeAttempt(
            layer=self.layer,
            succeeded=succeeded,
            latency_ms=max(0, int((time.monotonic() - start) * 1000)),
            status_code=resp.status_code,
            reason=reason,
            candidate_config=config,
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        resp = await self._http.request(
            "GET",
            source.canonical_base_url,
            etag=source.etag,
            last_modified=source.last_modified,
            timeout_sec=15.0,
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
                f"HTML fetch HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )
        if detect_captcha(resp.body, resp.headers):
            raise SourceFetchError(
                "CAPTCHA wall encountered during HTML fetch",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
                captcha_detected=True,
            )

        html = resp.body.decode("utf-8", errors="replace")

        if source.tracking_mode == TrackingMode.PAGE_DIFF:
            title, content_hash, text_snapshot, diff_summary = await asyncio.to_thread(
                extract_clean_text_and_diff_sync,
                html,
                source.canonical_base_url,
                prev_hash=source.last_content_hash,
                prev_text=source.last_text_snapshot,
            )
            canon = _safe_canon(source.canonical_base_url)
            snippet = text_snapshot.decode("utf-8", errors="replace")[:300]
            item = RawItem(
                canonical_url=canon,
                raw_url=resp.url,
                title=title,
                snippet=snippet,
                content_hash=content_hash,
                text_snapshot=text_snapshot,
                diff_summary=diff_summary,
            )
            return [item], {
                "status_code": resp.status_code,
                "not_modified": False,
                "etag": resp.etag,
                "last_modified": resp.last_modified,
                "last_content_hash": content_hash,
                "last_text_snapshot": text_snapshot,
                "headers": resp.headers,
            }

        strategy = source.method_config.get("extraction_strategy")
        if strategy == "json_ld":
            items = await asyncio.to_thread(
                extract_json_ld_items_sync, html, resp.url, self._max_items
            )
        else:
            items = await asyncio.to_thread(
                extract_json_ld_items_sync, html, resp.url, self._max_items
            )
            if not items:
                items = await asyncio.to_thread(
                    extract_link_density_cards_sync, html, resp.url, self._max_items
                )

        return items, {
            "status_code": resp.status_code,
            "not_modified": False,
            "etag": resp.etag,
            "last_modified": resp.last_modified,
            "headers": resp.headers,
        }
