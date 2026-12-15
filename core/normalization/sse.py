"""Pure WHATWG Server-Sent Events (SSE) parser and stream payload normalizer."""

from __future__ import annotations

import codecs
import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit
from uuid import uuid4

from core.models.domain import PeekStatus, Source
from core.models.events import RawSighting
from core.normalization.url import canonicalize_url

_KEEPALIVE_EVENT_NAMES = frozenset({"ping", "keepalive", "heartbeat"})


@dataclass(slots=True)
class SSEEvent:
    """Parsed Server-Sent Events frame."""

    id: str | None
    event: str
    data: str


class SSEParser:
    """Incremental WHATWG Server-Sent Events frame parser."""

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._buffer = ""
        self._pending_cr = False
        self._started = False
        self._data_lines: list[str] = []
        self._event_name: str | None = None
        self._last_event_id: str | None = None

    @property
    def last_event_id(self) -> str | None:
        return self._last_event_id

    def feed(self, chunk: bytes) -> list[SSEEvent]:
        """Feed a chunk of bytes and return any completed SSE events."""
        text = self._decoder.decode(chunk, final=False)
        return self._process_text(text)

    def finish(self) -> list[SSEEvent]:
        """Flush decoder state at EOF."""
        text = self._decoder.decode(b"", final=True)
        return self._process_text(text)

    def _process_text(self, text: str) -> list[SSEEvent]:
        if not text:
            return []
        if not self._started:
            self._started = True
            if text.startswith("\ufeff"):
                text = text[1:]

        if self._pending_cr:
            self._pending_cr = False
            if text.startswith("\n"):
                text = text[1:]

        if text.endswith("\r"):
            self._pending_cr = True
            text = text[:-1] + "\n"

        text = text.replace("\r\n", "\n").replace("\r", "\n")
        self._buffer += text

        events: list[SSEEvent] = []
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            dispatched = self._process_line(line)
            if dispatched is not None:
                events.append(dispatched)
        return events

    def _process_line(self, line: str) -> SSEEvent | None:
        if line == "":
            event_name = self._event_name or "message"
            self._event_name = None
            if not self._data_lines:
                return None
            data = "\n".join(self._data_lines)
            self._data_lines = []
            return SSEEvent(id=self._last_event_id, event=event_name, data=data)

        if line.startswith(":"):
            return None

        if ":" in line:
            field, value = line.split(":", 1)
            if value.startswith(" "):
                value = value[1:]
        else:
            field, value = line, ""

        if field == "event":
            self._event_name = value
        elif field == "data":
            self._data_lines.append(value)
        elif field == "id":
            if "\x00" not in value:
                self._last_event_id = value
        return None


def _parse_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), tz=UTC)
        except (ValueError, OSError, OverflowError):
            return None
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            return None
        if cleaned.endswith("Z"):
            cleaned = f"{cleaned[:-1]}+00:00"
        try:
            dt = datetime.fromisoformat(cleaned)
        except ValueError:
            return None
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    return None


def _build_sighting_from_dict(
    source: Source,
    item: dict[str, Any],
    *,
    event_name: str | None,
    sighted_at: datetime,
) -> RawSighting | None:
    msg_type = str(item.get("type") or "").strip().lower()
    if msg_type in _KEEPALIVE_EVENT_NAMES and not any(
        key in item for key in ("title", "headline", "url", "canonical_url", "link")
    ):
        return None

    raw_url_val = (
        item.get("url")
        or item.get("canonical_url")
        or item.get("link")
        or item.get("href")
    )
    if isinstance(raw_url_val, str) and raw_url_val.strip():
        raw_url = urljoin(source.canonical_base_url, raw_url_val.strip())
    else:
        raw_url = source.canonical_base_url

    try:
        canon_url = canonicalize_url(raw_url)
    except ValueError:
        return None
    if urlsplit(canon_url).scheme.lower() not in {"http", "https"}:
        return None

    title = str(
        item.get("title")
        or item.get("headline")
        or item.get("name")
        or item.get("subject")
        or ""
    ).strip()
    snippet = str(
        item.get("snippet")
        or item.get("summary")
        or item.get("description")
        or item.get("text")
        or item.get("body")
        or item.get("content")
        or ""
    ).strip()

    if not title:
        title = snippet[:200] if snippet else (event_name or "Stream update")

    published_at = _parse_timestamp(
        item.get("published_at")
        or item.get("timestamp")
        or item.get("created_at")
        or item.get("published")
    )

    raw_entities = item.get("entities")
    entities = (
        [str(e) for e in raw_entities if isinstance(e, str)]
        if isinstance(raw_entities, list)
        else []
    )
    diff_summary = (
        str(item["diff_summary"]) if isinstance(item.get("diff_summary"), str) else None
    )

    raw_hash = item.get("content_hash")
    if isinstance(raw_hash, str) and raw_hash.strip():
        content_hash = raw_hash.strip()
    else:
        digest_input = f"{canon_url}|{title}|{snippet}"
        content_hash = hashlib.sha256(digest_input.encode("utf-8")).hexdigest()

    return RawSighting(
        sighting_id=uuid4(),
        source_id=source.id,
        domain_id=source.domain_id,
        section_id=source.section_id,
        tracking_mode=source.tracking_mode,
        canonical_url=canon_url,
        raw_url=raw_url,
        title=title,
        snippet=snippet,
        content_hash=content_hash,
        diff_summary=diff_summary,
        peeked_text=None,
        peek_status=PeekStatus.NOT_NEEDED,
        published_at=published_at,
        sighted_at=sighted_at,
        entities=entities,
        is_frontier_page=False,
    )


def parse_stream_payload_to_sightings(
    source: Source,
    raw_data: str | bytes,
    *,
    event_name: str | None = None,
    sighted_at: datetime | None = None,
) -> list[RawSighting]:
    """Parse an SSE data payload or WebSocket frame into zero or more RawSighting objects."""
    if isinstance(raw_data, bytes):
        text = raw_data.decode("utf-8", errors="replace")
    else:
        text = raw_data

    stripped = text.strip()
    if not stripped:
        return []
    if event_name and event_name.strip().lower() in _KEEPALIVE_EVENT_NAMES and stripped in {
        "",
        "ping",
        "keepalive",
        "heartbeat",
    }:
        return []

    ref_now = sighted_at if sighted_at is not None else datetime.now(UTC)

    try:
        parsed = json.loads(stripped)
    except json.JSONDecodeError:
        parsed = None

    if isinstance(parsed, dict):
        sighting = _build_sighting_from_dict(
            source, parsed, event_name=event_name, sighted_at=ref_now
        )
        return [sighting] if sighting is not None else []

    if isinstance(parsed, list):
        sightings: list[RawSighting] = []
        for entry in parsed:
            if isinstance(entry, dict):
                sighting = _build_sighting_from_dict(
                    source, entry, event_name=event_name, sighted_at=ref_now
                )
                if sighting is not None:
                    sightings.append(sighting)
        return sightings

    # Plain-text frame fallback
    try:
        canon_url = canonicalize_url(source.canonical_base_url)
    except ValueError:
        canon_url = source.canonical_base_url

    content_hash = hashlib.sha256(stripped.encode("utf-8")).hexdigest()
    return [
        RawSighting(
            sighting_id=uuid4(),
            source_id=source.id,
            domain_id=source.domain_id,
            section_id=source.section_id,
            tracking_mode=source.tracking_mode,
            canonical_url=canon_url,
            raw_url=source.canonical_base_url,
            title=stripped[:200],
            snippet=stripped[:2000],
            content_hash=content_hash,
            diff_summary=None,
            peeked_text=None,
            peek_status=PeekStatus.NOT_NEEDED,
            published_at=None,
            sighted_at=ref_now,
            entities=[],
            is_frontier_page=False,
        )
    ]
