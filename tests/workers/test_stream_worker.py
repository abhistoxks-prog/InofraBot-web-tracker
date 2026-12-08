"""Tests for Milestone M8b (Task 9): Stateful L1 SSE/WebSocket StreamListenerWorker."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest
import websockets

from core.models.domain import DetectionLayer, Source, SourceStatus, TrackingMode
from core.models.events import RawSighting
from core.normalization.url import canonicalize_url
from integrations.http.client import SSRFHttpClient
from integrations.http.ssrf import SSRFError
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter


def _make_source(
    url: str,
    *,
    active_method: DetectionLayer = DetectionLayer.L1_STREAM,
    status: SourceStatus = SourceStatus.HEALTHY,
    stream_cursor: str | None = None,
    method_config: dict[str, Any] | None = None,
) -> Source:
    now = datetime.now(UTC)
    return Source(
        id=uuid4(),
        name="L1 Stream Source",
        canonical_base_url=canonicalize_url(url),
        domain="stream.example.com",
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        active_method=active_method,
        method_config=method_config or {},
        stream_cursor=stream_cursor,
        status=status,
        baselined_at=now,
        created_at=now,
    )


# ---------------------------------------------------------------------------
# 1. Fenced Leader Lease Election & Immediate Abort on Lease Loss (Focus #9)
# ---------------------------------------------------------------------------


async def test_stream_worker_claims_only_l1_stream_sources_and_prevents_double_claim() -> None:
    from workers.stream_worker import StreamListenerWorker

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()

    l1_stream = _make_source("https://stream.example.com/events")
    l3_feed = _make_source(
        "https://feed.example.com/rss.xml",
        active_method=DetectionLayer.L3_FEED,
    )
    dormant_stream = _make_source(
        "https://dormant.example.com/events",
        active_method=DetectionLayer.L1_STREAM,
        status=SourceStatus.DORMANT,
    )
    await storage.create_or_get_source(l1_stream)
    await storage.create_or_get_source(l3_feed)
    await storage.create_or_get_source(dormant_stream)

    # Simulate a storage backend returning mixed sources defensively
    async def _mixed_stream_sources() -> list[Source]:
        return [l1_stream, l3_feed, dormant_stream]

    storage.list_stream_sources = _mixed_stream_sources  # type: ignore[method-assign]

    started_urls: list[str] = []
    block_stream = asyncio.Event()

    class _BlockingHttp:
        async def stream_bytes(self, url: str, **kwargs: Any) -> AsyncIterator[bytes]:
            _ = kwargs
            started_urls.append(url)
            await block_stream.wait()
            if False:
                yield b""

    worker1 = StreamListenerWorker(
        storage=storage,
        queue=queue,
        http_client=_BlockingHttp(),  # type: ignore[arg-type]
        lease_ttl_ms=5000,
        heartbeat_interval_sec=1.0,
    )
    worker2 = StreamListenerWorker(
        storage=storage,
        queue=queue,
        http_client=_BlockingHttp(),  # type: ignore[arg-type]
        lease_ttl_ms=5000,
        heartbeat_interval_sec=1.0,
    )

    try:
        claimed_1 = await worker1.sync_once()
        await asyncio.sleep(0.02)
        claimed_2 = await worker2.sync_once()

        assert claimed_1 == 1
        assert claimed_2 == 0
        assert f"lease:stream:{l1_stream.id}" in queue.leases
        assert f"lease:stream:{l3_feed.id}" not in queue.leases
        assert f"lease:stream:{dormant_stream.id}" not in queue.leases
        assert started_urls == [l1_stream.canonical_base_url]
    finally:
        block_stream.set()
        await worker1.stop()
        await worker2.stop()


async def test_stream_worker_aborts_immediately_when_lease_renew_returns_false() -> None:
    from workers.stream_worker import StreamListenerWorker

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    source = _make_source("https://stream.example.com/sse")
    await storage.create_or_get_source(source)

    first_chunk_sent = asyncio.Event()
    renew_calls = 0

    class _LosingLease:
        def __init__(self) -> None:
            self._owner_token = "owner-1"

        @property
        def owner_token(self) -> str:
            return self._owner_token

        async def acquire(self) -> bool:
            return True

        async def renew(self) -> bool:
            nonlocal renew_calls
            renew_calls += 1
            return False

        async def release(self) -> bool:
            return True

    queue.make_lease = lambda key, ttl_ms=30_000: _LosingLease()  # type: ignore[method-assign]

    stream_closed = False

    class _InfiniteSSEHttp:
        async def stream_bytes(self, url: str, **kwargs: Any) -> AsyncIterator[bytes]:
            nonlocal stream_closed
            _ = (url, kwargs)
            try:
                yield (
                    b'id: 1\nevent: item\ndata: {"title": "First Valid", '
                    b'"url": "https://stream.example.com/1"}\n\n'
                )
                first_chunk_sent.set()
                # Wait long enough that heartbeat renew() fails first
                await asyncio.sleep(5.0)
                yield (
                    b'id: 2\nevent: item\ndata: {"title": "Must Not Emit After Lease Loss", '
                    b'"url": "https://stream.example.com/2"}\n\n'
                )
            finally:
                stream_closed = True

    worker = StreamListenerWorker(
        storage=storage,
        queue=queue,
        http_client=_InfiniteSSEHttp(),  # type: ignore[arg-type]
        lease_ttl_ms=100,
        heartbeat_interval_sec=0.03,
    )

    emitted = await asyncio.wait_for(worker.listen_source(source), timeout=2.0)

    assert renew_calls >= 1
    assert stream_closed is True
    assert emitted == 1
    raw_msgs = queue.streams["inofra:raw_sightings"]
    assert len(raw_msgs) == 1
    sighting = RawSighting.model_validate(raw_msgs[0].payload)
    assert sighting.title == "First Valid"
    assert sighting.canonical_url == "https://stream.example.com/1"


# ---------------------------------------------------------------------------
# 2. WebSocket SSRF Guard & Pre-Validated Socket (Review Focus #1)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "unsafe_ws_url",
    [
        "ws://127.0.0.1:8080/ws",
        "wss://169.254.169.254/latest/meta-data/",
        "ws://100.64.0.1/stream",
        "wss://[::ffff:127.0.0.1]/stream",
        "wss://rebind-private.example.com/stream",
    ],
)
async def test_stream_worker_rejects_ssrf_websocket_urls_before_socket_connect(
    monkeypatch: pytest.MonkeyPatch,
    unsafe_ws_url: str,
) -> None:
    from workers.stream_worker import StreamListenerWorker

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    source = _make_source(unsafe_ws_url)
    await storage.create_or_get_source(source)

    socket_opened = False
    ws_connected = False

    async def _fail_open_socket(*args: Any, **kwargs: Any) -> socket.socket:
        nonlocal socket_opened
        socket_opened = True
        raise AssertionError("async_open_validated_socket must not be called for SSRF target")

    def _fail_ws_connect(*args: Any, **kwargs: Any) -> Any:
        nonlocal ws_connected
        ws_connected = True
        raise AssertionError("websockets.connect must not be called for SSRF target")

    def _unsafe_resolver(host: str, port: int) -> list[str]:
        _ = (host, port)
        return ["169.254.169.254"]

    monkeypatch.setattr("workers.stream_worker.async_open_validated_socket", _fail_open_socket)

    worker = StreamListenerWorker(
        storage=storage,
        queue=queue,
        resolver=_unsafe_resolver,
        ws_connect=_fail_ws_connect,
    )

    with pytest.raises(SSRFError):
        await worker.listen_source(source)

    assert socket_opened is False
    assert ws_connected is False
    assert queue.streams["inofra:raw_sightings"] == []


async def test_stream_worker_websocket_passes_prevalidated_sock_sni_and_no_redirects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from workers.stream_worker import StreamListenerWorker

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()

    # Track calls for both wss:// (requires server_hostname) and ws:// (must omit server_hostname)
    wss_source = _make_source("wss://ws.example.com:8443/feed")
    ws_source = _make_source("ws://ws.example.com:8080/feed")
    await storage.create_or_get_source(wss_source)
    await storage.create_or_get_source(ws_source)

    created_sockets: list[Any] = []
    connect_calls: list[tuple[str, dict[str, Any]]] = []

    class _DummySocket:
        def __init__(self, target_ip: str, port: int) -> None:
            self.target_ip = target_ip
            self.port = port
            self.closed = False

        def close(self) -> None:
            self.closed = True

    async def _fake_open_socket(safe_target: Any, *, timeout_sec: float = 15.0) -> Any:
        _ = timeout_sec
        s = _DummySocket(safe_target.resolved_ip, safe_target.port)
        created_sockets.append(s)
        return s

    monkeypatch.setattr("workers.stream_worker.async_open_validated_socket", _fake_open_socket)

    class _FakeWSConnection:
        def __init__(self, messages: list[str]) -> None:
            self._messages = messages
            self.closed = False

        async def __aenter__(self) -> _FakeWSConnection:
            return self

        async def __aexit__(self, *args: Any) -> None:
            self.closed = True

        def __aiter__(self) -> AsyncIterator[str]:
            return self._iter()

        async def _iter(self) -> AsyncIterator[str]:
            for m in self._messages:
                yield m

        async def close(self) -> None:
            self.closed = True

    def _spy_ws_connect(uri: str, **kwargs: Any) -> _FakeWSConnection:
        connect_calls.append((uri, kwargs))
        return _FakeWSConnection(
            [
                json.dumps(
                    {
                        "title": "TSMC Fab 21 Update",
                        "url": "https://ws.example.com/articles/fab-21?utm_source=ws",
                        "snippet": "Arizona fab tool install begins",
                    }
                )
            ]
        )

    worker = StreamListenerWorker(
        storage=storage,
        queue=queue,
        resolver=lambda host, port: ["93.184.216.34"],
        ws_connect=_spy_ws_connect,
    )

    count_wss = await worker.listen_source(wss_source)
    count_ws = await worker.listen_source(ws_source)

    assert count_wss == 1
    assert count_ws == 1
    assert len(connect_calls) == 2

    wss_uri, wss_kwargs = connect_calls[0]
    assert wss_uri == "wss://ws.example.com:8443/feed"
    assert wss_kwargs["sock"] is created_sockets[0]
    assert wss_kwargs["sock"].target_ip == "93.184.216.34"
    assert wss_kwargs["server_hostname"] == "ws.example.com"
    assert wss_kwargs["max_redirects"] == 0

    ws_uri, ws_kwargs = connect_calls[1]
    assert ws_uri == "ws://ws.example.com:8080/feed"
    assert ws_kwargs["sock"] is created_sockets[1]
    assert "server_hostname" not in ws_kwargs
    assert ws_kwargs["max_redirects"] == 0

    raw_msgs = queue.streams["inofra:raw_sightings"]
    assert len(raw_msgs) == 2
    sighting = RawSighting.model_validate(raw_msgs[0].payload)
    assert sighting.source_id == wss_source.id
    assert sighting.canonical_url == "https://ws.example.com/articles/fab-21"
    assert sighting.title == "TSMC Fab 21 Update"
    assert sighting.snippet == "Arizona fab tool install begins"


async def test_stream_worker_real_websockets_connect_with_prevalidated_socket_and_blocks_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify real websockets.connect works with pre-validated sock= and blocks 302 redirects."""
    from workers.stream_worker import StreamListenerWorker

    # 1) Live loopback WebSocket server with resolver returning 127.0.0.1 bypassed via test stub
    received_messages = [
        json.dumps({"title": "Live WS Story", "url": "https://ws.example.com/live-1"})
    ]

    async def _ws_handler(ws: Any) -> None:
        for msg in received_messages:
            await ws.send(msg)
        await ws.close()

    server = await websockets.serve(_ws_handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    source = _make_source(f"ws://ws.example.com:{port}/stream")
    await storage.create_or_get_source(source)

    async def _loopback_validated_socket(safe_target: Any, *, timeout_sec: float = 5.0) -> Any:
        _ = (safe_target, timeout_sec)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        loop = asyncio.get_running_loop()
        await loop.sock_connect(sock, ("127.0.0.1", port))
        return sock

    monkeypatch.setattr(
        "workers.stream_worker.async_open_validated_socket",
        _loopback_validated_socket,
    )

    worker = StreamListenerWorker(
        storage=storage,
        queue=queue,
        resolver=lambda h, p: ["93.184.216.34"],
        connect_timeout_sec=3.0,
    )
    try:
        emitted = await worker.listen_source(source)
        assert emitted == 1
        msgs = queue.streams["inofra:raw_sightings"]
        assert len(msgs) == 1
        assert RawSighting.model_validate(msgs[0].payload).title == "Live WS Story"
    finally:
        server.close()
        await server.wait_closed()

    # 2) Verify real websockets.connect with sock= rejects HTTP 302 redirect to metadata IP
    redirect_srv = await asyncio.start_server(
        lambda r, w: (
            w.write(
                b"HTTP/1.1 302 Found\r\n"
                b"Location: ws://169.254.169.254/latest\r\n"
                b"Content-Length: 0\r\n\r\n"
            ),
            w.close(),
        )[-1],
        "127.0.0.1",
        0,
    )
    rport = redirect_srv.sockets[0].getsockname()[1]

    async def _redirect_sock(safe_target: Any, *, timeout_sec: float = 5.0) -> Any:
        _ = (safe_target, timeout_sec)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, ("127.0.0.1", rport))
        return sock

    monkeypatch.setattr("workers.stream_worker.async_open_validated_socket", _redirect_sock)
    redir_source = _make_source(f"ws://ws.example.com:{rport}/redir")
    await storage.create_or_get_source(redir_source)
    try:
        with pytest.raises(ValueError, match="cannot follow redirect"):
            await worker.listen_source(redir_source)
    finally:
        redirect_srv.close()
        await redirect_srv.wait_closed()


# ---------------------------------------------------------------------------
# 3. SSE Stream Mode: Last-Event-ID, Frame Parsing, Cursor Persistence
# ---------------------------------------------------------------------------


async def test_stream_worker_sse_sends_last_event_id_parses_frames_and_persists_cursor() -> None:
    from workers.stream_worker import StreamListenerWorker

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    source = _make_source(
        "https://stream.example.com/sse/news",
        stream_cursor="evt-100",
        method_config={"stream_type": "sse", "stream_url": "https://stream.example.com/sse/news"},
    )
    await storage.create_or_get_source(source)

    seen_headers: list[dict[str, str]] = []
    call_num = 0

    def sse_handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_num
        call_num += 1
        seen_headers.append(dict(request.headers))
        if call_num == 1:
            body = (
                b": keepalive\n\n"
                b"id: evt-101\n"
                b"event: article\n"
                b'data: {"title": "First SSE Story", '
                b'"url": "https://stream.example.com/posts/101?utm_medium=sse", '
                b'"snippet": "Initial dispatch"}\n\n'
                b"id: evt-102\n"
                b"event: update\n"
                b'data: {"title": "Second SSE Story",\n'
                b'data: "url": "https://stream.example.com/posts/102"}\n\n'
            )
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                content=body,
            )
        body2 = (
            b"id: evt-103\n"
            b'data: {"title": "Third SSE Story", '
            b'"url": "https://stream.example.com/posts/103"}\n\n'
        )
        return httpx.Response(
            200,
            headers={"Content-Type": "text/event-stream"},
            content=body2,
        )

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(sse_handler),
    ) as client:
        worker = StreamListenerWorker(
            storage=storage,
            queue=queue,
            http_client=client,
            resolver=lambda h, p: ["93.184.216.34"],
        )

        # First connection sends initial stream_cursor="evt-100"
        emitted_1 = await worker.listen_source(source)
        assert emitted_1 == 2

        updated = await storage.get_source(source.id)
        assert updated is not None
        assert updated.stream_cursor == "evt-102"

        # Second connection (reconnect) sends updated stream_cursor="evt-102"
        emitted_2 = await worker.listen_source(updated)
        assert emitted_2 == 1

        updated_2 = await storage.get_source(source.id)
        assert updated_2 is not None
        assert updated_2.stream_cursor == "evt-103"

    assert seen_headers[0].get("last-event-id") == "evt-100"
    assert "text/event-stream" in seen_headers[0].get("accept", "")
    assert seen_headers[1].get("last-event-id") == "evt-102"

    raw_msgs = queue.streams["inofra:raw_sightings"]
    assert len(raw_msgs) == 3
    s1 = RawSighting.model_validate(raw_msgs[0].payload)
    s2 = RawSighting.model_validate(raw_msgs[1].payload)
    s3 = RawSighting.model_validate(raw_msgs[2].payload)
    assert s1.canonical_url == "https://stream.example.com/posts/101"
    assert s1.title == "First SSE Story"
    assert s1.snippet == "Initial dispatch"
    assert s2.canonical_url == "https://stream.example.com/posts/102"
    assert s3.canonical_url == "https://stream.example.com/posts/103"


async def test_stream_worker_websocket_monkeypatch_and_lease_expiration_abort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monkeypatching websockets.connect works and lease expiry aborts WS without stealing."""
    from workers.stream_worker import StreamListenerWorker

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    source = _make_source("wss://ws.example.com/live")
    await storage.create_or_get_source(source)

    class _DummySock:
        def close(self) -> None:
            pass

    async def _fake_open(safe_target: Any, *, timeout_sec: float = 15.0) -> Any:
        _ = (safe_target, timeout_sec)
        return _DummySock()

    monkeypatch.setattr("workers.stream_worker.async_open_validated_socket", _fake_open)

    ws_closed = False
    connect_kwargs_seen: list[dict[str, Any]] = []
    first_emitted = asyncio.Event()

    class _BlockingWS:
        async def __aenter__(self) -> _BlockingWS:
            return self

        async def __aexit__(self, *args: Any) -> None:
            nonlocal ws_closed
            ws_closed = True

        def __aiter__(self) -> AsyncIterator[str]:
            return self._iter()

        async def _iter(self) -> AsyncIterator[str]:
            yield json.dumps({"title": "WS Event 1", "url": "https://ws.example.com/1"})
            first_emitted.set()
            await asyncio.sleep(5.0)
            yield json.dumps({"title": "WS Event 2 Should Never Emit"})

        async def close(self) -> None:
            nonlocal ws_closed
            ws_closed = True

    def _patched_ws_connect(uri: str, **kwargs: Any) -> _BlockingWS:
        _ = uri
        connect_kwargs_seen.append(kwargs)
        return _BlockingWS()

    monkeypatch.setattr(websockets, "connect", _patched_ws_connect)

    # Use a real FakeDistributedLease whose owner token is overwritten mid-stream
    worker = StreamListenerWorker(
        storage=storage,
        queue=queue,
        resolver=lambda h, p: ["93.184.216.34"],
        lease_ttl_ms=100,
        heartbeat_interval_sec=0.03,
    )

    task = asyncio.create_task(worker.listen_source(source))
    await asyncio.wait_for(first_emitted.wait(), timeout=2.0)

    # Simulate another worker taking over the lease after expiration
    lease_key = f"lease:stream:{source.id}"
    queue.leases[lease_key] = ("new-owner-token", datetime.now(UTC).replace(year=2099))

    emitted = await asyncio.wait_for(task, timeout=2.0)
    assert emitted == 1
    assert ws_closed is True
    assert connect_kwargs_seen[0]["max_redirects"] == 0
    assert connect_kwargs_seen[0]["server_hostname"] == "ws.example.com"
    # Stale owner must NOT delete the new owner's lease!
    assert queue.leases[lease_key][0] == "new-owner-token"
    assert len(queue.streams["inofra:raw_sightings"]) == 1


async def test_stream_worker_sse_blocks_redirect_to_metadata_and_handles_chunked_crlf() -> None:
    from workers.stream_worker import SSEParser, StreamListenerWorker

    parser = SSEParser()
    # Split \r\n and multi-byte UTF-8 across chunks
    raw = "id: 7\r\ndata: {\"title\": \"Café\"}\r\n\r\n".encode()
    events = []
    for i in range(0, len(raw), 3):
        events.extend(parser.feed(raw[i : i + 3]))
    events.extend(parser.finish())
    assert len(events) == 1
    assert events[0].id == "7"
    assert json.loads(events[0].data) == {"title": "Café"}

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    source = _make_source("https://stream.example.com/sse-redir")
    await storage.create_or_get_source(source)

    def redir_handler(request: httpx.Request) -> httpx.Response:
        _ = request
        return httpx.Response(
            302, headers={"Location": "http://169.254.169.254/latest/meta-data/"}
        )

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(redir_handler),
    ) as client:
        worker = StreamListenerWorker(storage=storage, queue=queue, http_client=client)
        with pytest.raises(SSRFError):
            await worker.listen_source(source)
    assert queue.streams["inofra:raw_sightings"] == []

