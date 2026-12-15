"""Stateful L1 SSE and WebSocket stream listener worker with fenced Redis leases."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID

import websockets

from core.models.domain import DetectionLayer, Source, SourceStatus
from core.models.events import RawSighting
from core.normalization.sse import (
    SSEEvent,
    SSEParser,
    parse_stream_payload_to_sightings,
)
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

logger = get_logger("workers.stream_worker")

__all__ = [
    "RAW_SIGHTINGS_STREAM",
    "SSEEvent",
    "SSEParser",
    "StreamListenerWorker",
    "parse_stream_payload_to_sightings",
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
