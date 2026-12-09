"""Base protocol and shared helpers for curated L2 public API providers."""

from __future__ import annotations

import asyncio
import hashlib
from calendar import timegm
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol, runtime_checkable

import feedparser

from core.models.probing import RawItem
from core.normalization.url import canonicalize_url
from core.ports.http import HttpClientPort, HttpResponse
from core.probing.engine import SourceFetchError


def _is_valid_contact_email(email: str | None) -> bool:
    if not email:
        return False
    cleaned = email.strip()
    if not cleaned or "@" not in cleaned:
        return False
    local, _, domain = cleaned.partition("@")
    return bool(local and domain and "." in domain)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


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


def _extract_text(value: Any, *, max_len: int | None = None) -> str:
    text = " ".join(str(value or "").split())
    return text[:max_len] if max_len is not None else text


def _safe_canonical(url: str) -> str:
    try:
        return canonicalize_url(url)
    except ValueError:
        return url


@dataclass(frozen=True)
class ProviderContext:
    """Shared runtime context passed to curated L2 API providers."""

    http: HttpClientPort
    contact_email: str
    max_items: int

    @property
    def user_agent(self) -> str:
        return f"InofraTracker/1.0 (+mailto:{self.contact_email})"

    @property
    def has_valid_contact_email(self) -> bool:
        return _is_valid_contact_email(self.contact_email)

    @property
    def compliant_user_agent(self) -> str:
        return self.user_agent if self.has_valid_contact_email else "InofraTracker/1.0"


async def fetch_atom_items(
    ctx: ProviderContext,
    api_url: str,
    *,
    headers: dict[str, str] | None = None,
    etag: str | None = None,
    last_modified: str | None = None,
) -> tuple[list[RawItem], HttpResponse]:
    """Fetch and parse an Atom/RSS feed endpoint into RawItems."""
    resp = await ctx.http.request(
        "GET",
        api_url,
        etag=etag,
        last_modified=last_modified,
        headers=headers,
        timeout_sec=12.0,
    )
    if resp.not_modified:
        return [], resp
    if resp.status_code >= 400:
        raise SourceFetchError(
            f"Atom API HTTP {resp.status_code}",
            status_code=resp.status_code,
            headers=resp.headers,
            body_sample=resp.body[:500].decode("utf-8", errors="replace"),
        )
    parsed = await asyncio.to_thread(feedparser.parse, resp.body)
    if getattr(parsed, "bozo", 0) and not parsed.entries:
        raise SourceFetchError(
            f"Invalid Atom feed: {getattr(parsed, 'bozo_exception', 'unknown')}",
            status_code=resp.status_code,
            parse_failed=True,
        )

    items: list[RawItem] = []
    for entry in parsed.entries[: ctx.max_items]:
        raw_url = str(entry.get("link") or entry.get("id") or api_url).strip()
        canon = _safe_canonical(raw_url)
        title = _extract_text(entry.get("title") or canon)
        summary = _extract_text(entry.get("summary") or entry.get("description") or "")
        pub_struct = entry.get("published_parsed") or entry.get("updated_parsed")
        pub_dt = (
            datetime.fromtimestamp(timegm(pub_struct), tz=UTC)
            if pub_struct is not None
            else None
        )
        items.append(
            RawItem(
                canonical_url=canon,
                raw_url=raw_url,
                title=title,
                snippet=summary[:500],
                published_at=pub_dt,
                content_hash=_sha256_text(f"{canon}|{title}|{summary[:200]}"),
            )
        )
    return items, resp


@runtime_checkable
class CuratedApiProvider(Protocol):
    """Pluggable provider interface for curated L2 public APIs."""

    name: str

    def detect(self, url: str, *, max_items: int) -> dict[str, Any] | None:
        """Return provider-specific config dict if url matches, else None."""
        ...

    def validate_config(self, ctx: ProviderContext) -> str | None:
        """Return an error reason string if pre-flight config check fails, else None."""
        ...

    async def probe_fetch(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
    ) -> tuple[list[RawItem], HttpResponse, dict[str, Any]]:
        """Fetch sample items during probe; returns (items, response, updated_cfg)."""
        ...

    async def fetch_items(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        """Fetch items for an active source."""
        ...
