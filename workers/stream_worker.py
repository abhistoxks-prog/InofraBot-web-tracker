"""Stateful L1 SSE and WebSocket stream listener worker with fenced Redis leases."""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import hashlib
import json
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit
from uuid import UUID, uuid4

import websockets

from core.models.domain import DetectionLayer, PeekStatus, Source, SourceStatus
from core.models.events import RawSighting
from core.normalization.url import canonicalize_url
from core.ports.http import HttpClientPort
from core.ports.queue import DistributedLeasePort, QueuePort
from core.ports.storage import StoragePort
from core.telemetry import POLLS_TOTAL, STAGE_LATENCY_SECONDS, get_logger
from integrations.http.client import SSRFHttpClient
from integrations.http.ssrf import (
    ResolverFn,
    SSRFError,
    async_open_validated_socket,
    async_validate_safe_url,
)

RAW_SIGHTINGS_STREAM = "inofra:raw_sightings"
_ORIG_WS_CONNECT = websockets.connect
_KEEPALIVE_EVENT_NAMES = frozenset({"ping", "keepalive", "heartbeat"})

logger = get_logger("workers.stream_worker")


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


def _resolve_stream_target(source: Source) -> tuple[str, str]:
    """Return (mode, stream_url) where mode is 'websocket' or 'sse'."""
    stream_url = str(source.method_config.get("stream_url") or source.canonical_base_url).strip()
    configured_type = str(source.method_config.get("stream_type") or "").strip().lower()
    scheme = urlsplit(stream_url).scheme.lower()

    if configured_type == "websocket" or scheme in {"ws", "wss"}:
        return "websocket", stream_url
    if configured_type == "sse" or scheme in {"http", "https"}:
        return "sse", stream_url
    raise SSRFError(f"Unsupported stream scheme {scheme!r} for {stream_url!r}")


class StreamListenerWorker:
    """Stateful L1 SSE and WebSocket listener using fenced Redis leader leases."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        http_client: HttpClientPort | None = None,
        resolver: ResolverFn | None = None,
        ws_connect: Callable[..., Any] | None = None,
        lease_ttl_ms: int = 30_000,
        heartbeat_interval_sec: float | None = None,
        reconcile_interval_sec: float = 5.0,
        connect_timeout_sec: float = 15.0,
        stream_timeout_sec: float = 3600.0,
        reconnect_base_delay_sec: float = 1.0,
        reconnect_max_delay_sec: float = 60.0,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._resolver = resolver
        self._ws_connect = ws_connect
        if http_client is not None:
            self._http_client = http_client
            self._owns_http_client = False
        else:
            self._http_client = SSRFHttpClient(resolver=resolver)
            self._owns_http_client = True

        self._lease_ttl_ms = max(50, int(lease_ttl_ms))
        if heartbeat_interval_sec is not None:
            self._heartbeat_interval_sec = max(0.01, float(heartbeat_interval_sec))
        else:
            self._heartbeat_interval_sec = max(0.5, (self._lease_ttl_ms / 1000.0) / 3.0)

        self._reconcile_interval_sec = max(0.05, float(reconcile_interval_sec))
        self._connect_timeout_sec = float(connect_timeout_sec)
        self._stream_timeout_sec = float(stream_timeout_sec)
        self._reconnect_base_delay_sec = float(reconnect_base_delay_sec)
        self._reconnect_max_delay_sec = float(reconnect_max_delay_sec)

        self._stop_event = asyncio.Event()
        self._active_tasks: dict[UUID, asyncio.Task[None]] = {}

    @property
    def active_source_ids(self) -> set[UUID]:
        return {
            sid for sid, task in self._active_tasks.items() if not task.done()
        }

    async def close(self) -> None:
        await self.stop()
        if self._owns_http_client and isinstance(self._http_client, SSRFHttpClient):
            await self._http_client.aclose()

    async def stop(self) -> None:
        self._stop_event.set()
        tasks = list(self._active_tasks.values())
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._active_tasks.clear()

    @staticmethod
    def _is_eligible_stream_source(source: Source) -> bool:
        return (
            source.active_method == DetectionLayer.L1_STREAM
            and source.status in {SourceStatus.HEALTHY, SourceStatus.DEGRADED}
        )

    async def sync_once(self) -> int:
        """Reconcile active stream tasks against eligible L1_STREAM sources."""
        for sid in [k for k, t in self._active_tasks.items() if t.done()]:
            del self._active_tasks[sid]

        sources = await self._storage.list_stream_sources()
        eligible = {s.id: s for s in sources if self._is_eligible_stream_source(s)}

        # Stop listeners for sources that are no longer active/eligible.
        for sid in list(self._active_tasks.keys()):
            if sid not in eligible:
                task = self._active_tasks.pop(sid)
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

        newly_claimed = 0
        for sid, source in eligible.items():
            if sid in self._active_tasks:
                continue
            lease = self._queue.make_lease(
                f"lease:stream:{source.id}", ttl_ms=self._lease_ttl_ms
            )
            if not await lease.acquire():
                continue
            task = asyncio.create_task(
                self._run_source_session(source, lease),
                name=f"stream-listener-{source.id}",
            )
            self._active_tasks[sid] = task
            newly_claimed += 1

        return newly_claimed

    async def run(self, *, max_cycles: int | None = None) -> None:
        """Continuously reconcile and listen to L1_STREAM sources until stopped."""
        cycles = 0
        try:
            while not self._stop_event.is_set():
                await self.sync_once()
                cycles += 1
                if max_cycles is not None and cycles >= max_cycles:
                    break
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self._reconcile_interval_sec,
                    )
                except TimeoutError:
                    pass
        finally:
            await self.stop()

    async def listen_source(
        self,
        source: Source,
        *,
        max_events: int | None = None,
    ) -> int:
        """Acquire fenced lease and run a single stream session for ``source``."""
        if not self._is_eligible_stream_source(source):
            return 0

        lease = self._queue.make_lease(
            f"lease:stream:{source.id}", ttl_ms=self._lease_ttl_ms
        )
        if not await lease.acquire():
            return 0

        try:
            return await self._listen_with_lease(source, lease, max_events=max_events)
        finally:
            with contextlib.suppress(Exception):
                await lease.release()

    async def _run_source_session(
        self,
        source: Source,
        lease: DistributedLeasePort,
    ) -> None:
        delay = self._reconnect_base_delay_sec
        current_source = source
        try:
            while not self._stop_event.is_set():
                refreshed = await self._storage.get_source(current_source.id)
                if refreshed is not None:
                    current_source = refreshed
                if not self._is_eligible_stream_source(current_source):
                    break

                try:
                    await self._listen_with_lease(current_source, lease)
                    delay = self._reconnect_base_delay_sec
                    if not await lease.renew():
                        logger.warning(
                            "stream_lease_lost_between_reconnects",
                            source_id=str(current_source.id),
                        )
                        break
                except SSRFError as exc:
                    POLLS_TOTAL.labels(
                        layer=DetectionLayer.L1_STREAM.value,
                        status="ssrf_blocked",
                    ).inc()
                    logger.warning(
                        "stream_ssrf_blocked",
                        source_id=str(current_source.id),
                        error=str(exc),
                    )
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    POLLS_TOTAL.labels(
                        layer=DetectionLayer.L1_STREAM.value,
                        status="error",
                    ).inc()
                    logger.warning(
                        "stream_connection_error",
                        source_id=str(current_source.id),
                        error=str(exc),
                    )
                    if not await lease.renew():
                        break

                if self._stop_event.is_set():
                    break
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    break
                except TimeoutError:
                    delay = min(self._reconnect_max_delay_sec, delay * 2.0)
        finally:
            with contextlib.suppress(Exception):
                await lease.release()

    async def _listen_with_lease(
        self,
        source: Source,
        lease: DistributedLeasePort,
        *,
        max_events: int | None = None,
    ) -> int:
        mode, stream_url = _resolve_stream_target(source)
        lease_lost = asyncio.Event()
        stop_heartbeat = asyncio.Event()
        emitted_counter = [0]

        async def _consume() -> int:
            if mode == "websocket":
                return await self._consume_websocket(
                    source,
                    stream_url,
                    lease_lost=lease_lost,
                    max_events=max_events,
                    emitted_counter=emitted_counter,
                )
            return await self._consume_sse(
                source,
                stream_url,
                lease_lost=lease_lost,
                max_events=max_events,
                emitted_counter=emitted_counter,
            )

        stream_task = asyncio.create_task(_consume(), name=f"stream-io-{source.id}")

        async def _heartbeat() -> None:
            while not stop_heartbeat.is_set() and not stream_task.done():
                try:
                    await asyncio.wait_for(
                        stop_heartbeat.wait(),
                        timeout=self._heartbeat_interval_sec,
                    )
                    break
                except TimeoutError:
                    pass

                if stream_task.done():
                    break
                try:
                    renewed = await lease.renew()
                except Exception:  # noqa: BLE001
                    renewed = False

                if not renewed:
                    lease_lost.set()
                    stop_heartbeat.set()
                    logger.warning(
                        "stream_lease_lost_aborting",
                        source_id=str(source.id),
                    )
                    if not stream_task.done():
                        stream_task.cancel()
                    break

        heartbeat_task = asyncio.create_task(_heartbeat(), name=f"stream-hb-{source.id}")
        try:
            return await stream_task
        except asyncio.CancelledError:
            if lease_lost.is_set():
                return emitted_counter[0]
            if not stream_task.done():
                stream_task.cancel()
            raise
        finally:
            stop_heartbeat.set()
            if not heartbeat_task.done():
                heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task

    async def _emit_sighting(
        self,
        sighting: RawSighting,
        *,
        lease_lost: asyncio.Event,
    ) -> bool:
        if lease_lost.is_set() or self._stop_event.is_set():
            return False
        await self._queue.publish(RAW_SIGHTINGS_STREAM, sighting.model_dump(mode="json"))
        POLLS_TOTAL.labels(layer=DetectionLayer.L1_STREAM.value, status="ok").inc()
        return True

    async def _consume_websocket(
        self,
        source: Source,
        stream_url: str,
        *,
        lease_lost: asyncio.Event,
        max_events: int | None = None,
        emitted_counter: list[int] | None = None,
    ) -> int:
        start_time = time.monotonic()
        safe_target = await async_validate_safe_url(
            stream_url,
            allowed_schemes=("ws", "wss"),
            resolver=self._resolver,
        )
        sock: socket.socket = await async_open_validated_socket(
            safe_target,
            timeout_sec=self._connect_timeout_sec,
        )

        connect_kwargs: dict[str, Any] = {
            "sock": sock,
            "proxy": None,
            "open_timeout": self._connect_timeout_sec,
            "max_redirects": 0,
        }
        if safe_target.scheme == "wss":
            connect_kwargs["server_hostname"] = safe_target.host
        if source.stream_cursor:
            connect_kwargs["additional_headers"] = {"Last-Event-ID": source.stream_cursor}

        ws_connect_fn = self._ws_connect or websockets.connect
        if ws_connect_fn is _ORIG_WS_CONNECT:
            # websockets.asyncio.client.connect forwards **kwargs to loop.create_connection,
            # which rejects max_redirects; passing sock= already disables redirects inside
            # websockets.asyncio.client.connect.process_redirect.
            connect_kwargs.pop("max_redirects", None)

        emitted = 0
        current_source = source
        entered_ws = False
        try:
            async with ws_connect_fn(stream_url, **connect_kwargs) as ws:
                entered_ws = True
                async for frame in ws:
                    if lease_lost.is_set() or self._stop_event.is_set():
                        with contextlib.suppress(Exception):
                            await ws.close()
                        break

                    sightings = parse_stream_payload_to_sightings(current_source, frame)
                    for sighting in sightings:
                        if not await self._emit_sighting(sighting, lease_lost=lease_lost):
                            return emitted
                        emitted += 1
                        if emitted_counter is not None:
                            emitted_counter[0] = emitted
                        if max_events is not None and emitted >= max_events:
                            with contextlib.suppress(Exception):
                                await ws.close()
                            return emitted
        finally:
            if not entered_ws:
                with contextlib.suppress(Exception):
                    sock.close()
            STAGE_LATENCY_SECONDS.labels(
                layer=DetectionLayer.L1_STREAM.value,
                method="websocket",
            ).observe(max(0.0, time.monotonic() - start_time))
        return emitted

    async def _consume_sse(
        self,
        source: Source,
        stream_url: str,
        *,
        lease_lost: asyncio.Event,
        max_events: int | None = None,
        emitted_counter: list[int] | None = None,
    ) -> int:
        start_time = time.monotonic()
        if self._resolver is not None and not isinstance(self._http_client, SSRFHttpClient):
            await async_validate_safe_url(
                stream_url,
                allowed_schemes=("http", "https"),
                resolver=self._resolver,
            )

        headers: dict[str, str] = {
            "Accept": "text/event-stream",
            "Cache-Control": "no-cache",
        }
        if source.stream_cursor:
            headers["Last-Event-ID"] = source.stream_cursor

        parser = SSEParser()
        emitted = 0
        current_source = source

        async def _handle_events(sse_events: list[SSEEvent]) -> bool:
            nonlocal emitted, current_source
            for ev in sse_events:
                if lease_lost.is_set() or self._stop_event.is_set():
                    return False

                if ev.id is not None and ev.id != current_source.stream_cursor:
                    current_source = current_source.model_copy(update={"stream_cursor": ev.id})
                    await self._storage.update_source(current_source)

                sightings = parse_stream_payload_to_sightings(
                    current_source, ev.data, event_name=ev.event
                )
                for sighting in sightings:
                    if not await self._emit_sighting(sighting, lease_lost=lease_lost):
                        return False
                    emitted += 1
                    if emitted_counter is not None:
                        emitted_counter[0] = emitted
                    if max_events is not None and emitted >= max_events:
                        return False
            return True

        try:
            async for chunk in self._http_client.stream_bytes(
                stream_url,
                headers=headers,
                timeout_sec=self._stream_timeout_sec,
            ):
                if lease_lost.is_set() or self._stop_event.is_set():
                    break
                if not await _handle_events(parser.feed(chunk)):
                    break
            else:
                if not lease_lost.is_set() and not self._stop_event.is_set():
                    await _handle_events(parser.finish())
        finally:
            STAGE_LATENCY_SECONDS.labels(
                layer=DetectionLayer.L1_STREAM.value,
                method="sse",
            ).observe(max(0.0, time.monotonic() - start_time))
        return emitted
