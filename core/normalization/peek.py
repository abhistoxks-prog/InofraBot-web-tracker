"""Cryptic headline detection and Redis-cached Smart Peek article extraction."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from concurrent.futures import Executor

import trafilatura

from core.models.domain import InofraModel, PeekStatus, RobotsPolicy, SiteDnaType
from core.normalization.url import canonicalize_url
from core.ports.http import HttpClientPort
from core.ports.politeness import PolitenessLimiterPort
from core.ports.queue import QueuePort

PEEK_CACHE_KEY_PREFIX = "inofra:peek_cache:"
PEEK_CACHE_TTL_SEC = 3600
PEEK_MAX_BYTES = 512_000  # 500 KB
PEEK_TIMEOUT_SEC = 5.0
PEEK_MAX_CHARS = 2000

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_WHITESPACE_RE = re.compile(r"\s+")
_WORD_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9'-]*")
_CHARSET_RE = re.compile(r"charset\s*=\s*[\"']?([A-Za-z0-9._-]+)", re.IGNORECASE)

_BOILERPLATE_SNIPPETS = frozenset(
    {
        "comments",
        "comment",
        "discussion",
        "read more",
        "continue reading",
        "click here",
        "learn more",
        "view post",
        "link",
    }
)

_VAGUE_PRONOUNS_AND_TEASERS = frozenset(
    {
        "this",
        "that",
        "it",
        "they",
        "them",
        "these",
        "those",
        "here",
        "there",
        "what",
        "why",
        "how",
        "everything",
        "anything",
        "something",
        "nothing",
        "update",
        "news",
        "announcement",
        "thoughts",
        "wow",
        "omg",
        "look",
        "breaking",
        "changes",
        "huge",
        "big",
        "major",
        "new",
        "hn",
        "show",
        "ask",
        "tell",
        "launch",
    }
)

_TEASER_PREFIX_RE = re.compile(
    r"^(show hn|ask hn|tell hn|launch hn|look at|watch this|check this|here'?s why|"
    r"this is why|why this|what happened|you won'?t believe|breaking:|major update|big news)\b",
    re.IGNORECASE,
)

_ALLOWED_HTML_MEDIA_TYPES = frozenset({"text/html", "application/xhtml+xml"})


class PeekResult(InofraModel):
    canonical_url: str
    status: PeekStatus
    text: str | None = None
    cached: bool = False
    status_code: int | None = None
    error: str = ""


def _clean_text(text: str, *, strip_html: bool = False, strip_urls: bool = False) -> str:
    cleaned = text or ""
    if strip_html:
        cleaned = _HTML_TAG_RE.sub(" ", cleaned)
    if strip_urls:
        cleaned = _URL_RE.sub(" ", cleaned)
    return _WHITESPACE_RE.sub(" ", cleaned).strip()


def is_cryptic_title(title: str, snippet: str = "") -> bool:
    """Return True if a title + snippet lacks semantic substance and needs Smart Peek."""
    title_clean = _clean_text(title)
    snippet_clean = _clean_text(snippet, strip_html=True, strip_urls=True)
    if snippet_clean.lower().strip(" .!?:;-") in _BOILERPLATE_SNIPPETS:
        snippet_clean = ""

    title_words = _WORD_RE.findall(title_clean)
    snippet_words = _WORD_RE.findall(snippet_clean)

    # Substantial descriptive snippet makes Smart Peek unnecessary.
    if len(snippet_words) >= 15 and len(snippet_clean) >= 80:
        return False

    if not title_words:
        return True

    if len(title_words) <= 4 and len(snippet_words) < 8:
        return True

    if len(title_clean) < 35 and len(snippet_words) < 8:
        return True

    if len(snippet_words) < 10:
        if (title_clean.endswith(("...", "…", "?"))) and len(title_words) <= 10:
            return True
        if _TEASER_PREFIX_RE.match(title_clean) and len(title_words) <= 10:
            return True
        informative_words = [
            w for w in title_words if w.lower() not in _VAGUE_PRONOUNS_AND_TEASERS
        ]
        if len(informative_words) <= 2 and len(title_words) <= 8:
            return True

    return False


_AUTO_PEEK_SITE_DNA = frozenset(
    {
        SiteDnaType.REGULATORY_FILING,
        SiteDnaType.RESEARCH_PREPRINT,
        SiteDnaType.OFFICIAL_CHANGELOG,
    }
)
_OPAQUE_CODE_TITLE_RE = re.compile(
    r"\b(?:form\s+\d+-[a-z0-9]+|cve-\d{4}-\d+|v?\d+\.\d+(?:\.\d+)?|item\s+\d+\.\d+)\b",
    re.IGNORECASE,
)


def should_auto_peek(
    title: str,
    snippet: str,
    *,
    site_dna: SiteDnaType = SiteDnaType.UNKNOWN,
    min_rich_snippet_chars: int = 240,
) -> bool:
    """Return True when an item needs body/abstract peeking across any professional vertical."""
    if is_cryptic_title(title, snippet):
        return True
    cleaned_snippet = _WHITESPACE_RE.sub(" ", _HTML_TAG_RE.sub(" ", snippet or "")).strip()
    if len(cleaned_snippet) >= min_rich_snippet_chars:
        return False
    if site_dna in _AUTO_PEEK_SITE_DNA:
        return True
    return _OPAQUE_CODE_TITLE_RE.search(title or "") is not None


def peek_cache_key(canonical_url: str) -> str:
    """Return the canonical Redis key ``inofra:peek_cache:{sha256_url}``."""
    digest = hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()
    return f"{PEEK_CACHE_KEY_PREFIX}{digest}"


def _extract_trafilatura_sync(html: str) -> str:
    extracted = trafilatura.extract(
        html,
        include_comments=False,
        include_tables=False,
    )
    if not extracted:
        return ""
    return _WHITESPACE_RE.sub(" ", extracted).strip()


def _decode_html(body: bytes, content_type: str) -> str:
    charset = "utf-8"
    if content_type:
        match = _CHARSET_RE.search(content_type)
        if match:
            charset = match.group(1).strip()
    try:
        return body.decode(charset, errors="replace")
    except LookupError:
        return body.decode("utf-8", errors="replace")


class SmartPeekService:
    """Bounded, Redis-cached HTML article extractor for cryptic headlines."""

    def __init__(
        self,
        http_client: HttpClientPort,
        queue: QueuePort | None = None,
        *,
        politeness: PolitenessLimiterPort | None = None,
        executor: Executor | None = None,
        max_concurrency: int = 4,
        max_bytes: int = PEEK_MAX_BYTES,
        timeout_sec: float = PEEK_TIMEOUT_SEC,
        max_chars: int = PEEK_MAX_CHARS,
        cache_ttl_sec: int = PEEK_CACHE_TTL_SEC,
    ) -> None:
        self._http = http_client
        self._queue = queue
        self._politeness = politeness
        self._executor = executor
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self._max_bytes = max_bytes
        self._timeout_sec = timeout_sec
        self._max_chars = max_chars
        self._cache_ttl_sec = cache_ttl_sec

    async def get_cached(self, canonical_url: str) -> PeekResult | None:
        """Read cached Smart Peek outcome from Redis if present."""
        if self._queue is None:
            return None
        try:
            canon = canonicalize_url(canonical_url)
        except ValueError:
            canon = canonical_url
        raw = await self._queue.cache_get(peek_cache_key(canon))
        if raw is None:
            return None
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return None
        status_str = payload.get("status")
        text = payload.get("text")
        status_code = payload.get("status_code")
        error = str(payload.get("error", ""))
        if status_str == PeekStatus.PEEKED.value and isinstance(text, str) and text:
            return PeekResult(
                canonical_url=canon,
                status=PeekStatus.SKIPPED_CACHE,
                text=text,
                cached=True,
                status_code=status_code,
                error=error,
            )
        return PeekResult(
            canonical_url=canon,
            status=PeekStatus.FAILED_FALLBACK,
            text=None,
            cached=True,
            status_code=status_code,
            error=error,
        )

    async def _store_cache(self, result: PeekResult) -> None:
        if self._queue is None:
            return
        payload = json.dumps(
            {
                "status": result.status.value,
                "text": result.text,
                "status_code": result.status_code,
                "error": result.error,
            }
        )
        await self._queue.cache_set(
            peek_cache_key(result.canonical_url),
            payload,
            ttl_sec=self._cache_ttl_sec,
        )

    async def _run_extract(self, html: str) -> str:
        async with self._semaphore:
            if self._executor is None:
                return await asyncio.to_thread(_extract_trafilatura_sync, html)
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(self._executor, _extract_trafilatura_sync, html)

    async def peek(self, canonical_url: str) -> PeekResult:
        """Fetch up to 500 KB HTML (5s timeout) and extract up to 2,000 chars safely."""
        try:
            canon = canonicalize_url(canonical_url)
        except ValueError as exc:
            return PeekResult(
                canonical_url=canonical_url,
                status=PeekStatus.FAILED_FALLBACK,
                error=f"Invalid URL: {exc}",
            )

        cached = await self.get_cached(canon)
        if cached is not None:
            return cached

        slot_token: str | None = None
        if self._politeness is not None:
            decision, slot_token = await self._politeness.check_and_acquire(
                canon, robots_policy=RobotsPolicy.RESPECT
            )
            if not decision.allowed:
                res = PeekResult(
                    canonical_url=canon,
                    status=PeekStatus.FAILED_FALLBACK,
                    error=f"Politeness blocked: {decision.reason}",
                )
                await self._store_cache(res)
                return res

        try:
            resp = await self._http.request(
                "GET",
                canon,
                max_bytes=self._max_bytes,
                timeout_sec=self._timeout_sec,
            )
            if self._politeness is not None:
                await self._politeness.record_response(canon, resp.status_code, resp.headers)
        except Exception as exc:
            res = PeekResult(
                canonical_url=canon,
                status=PeekStatus.FAILED_FALLBACK,
                error=f"HTTP error: {exc}",
            )
            await self._store_cache(res)
            return res
        finally:
            if self._politeness is not None and slot_token is not None:
                await self._politeness.release(canon, slot_token)

        if resp.status_code >= 400:
            res = PeekResult(
                canonical_url=canon,
                status=PeekStatus.FAILED_FALLBACK,
                status_code=resp.status_code,
                error=f"HTTP {resp.status_code}",
            )
            await self._store_cache(res)
            return res

        content_type = ""
        for k, v in resp.headers.items():
            if k.lower() == "content-type":
                content_type = v
                break
        media_type = content_type.split(";", 1)[0].strip().lower() if content_type else ""
        if media_type and media_type not in _ALLOWED_HTML_MEDIA_TYPES:
            res = PeekResult(
                canonical_url=canon,
                status=PeekStatus.FAILED_FALLBACK,
                status_code=resp.status_code,
                error=f"Unsupported content-type: {media_type}",
            )
            await self._store_cache(res)
            return res

        body_slice = resp.body[: self._max_bytes]
        if not media_type and not body_slice.lstrip().startswith(b"<"):
            res = PeekResult(
                canonical_url=canon,
                status=PeekStatus.FAILED_FALLBACK,
                status_code=resp.status_code,
                error="Missing HTML content-type and non-HTML body",
            )
            await self._store_cache(res)
            return res

        html = _decode_html(body_slice, content_type)
        try:
            extracted = await self._run_extract(html)
        except Exception as exc:
            res = PeekResult(
                canonical_url=canon,
                status=PeekStatus.FAILED_FALLBACK,
                status_code=resp.status_code,
                error=f"Extraction failed: {exc}",
            )
            await self._store_cache(res)
            return res

        if not extracted:
            res = PeekResult(
                canonical_url=canon,
                status=PeekStatus.FAILED_FALLBACK,
                status_code=resp.status_code,
                error="Empty extracted text",
            )
            await self._store_cache(res)
            return res

        capped = extracted[: self._max_chars]
        res = PeekResult(
            canonical_url=canon,
            status=PeekStatus.PEEKED,
            text=capped,
            cached=False,
            status_code=resp.status_code,
        )
        await self._store_cache(res)
        return res
