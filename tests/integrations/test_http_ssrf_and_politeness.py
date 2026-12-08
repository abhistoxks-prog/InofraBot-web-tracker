"""Tests for Milestone M2: SSRF validation, IP-pinned HTTP client, politeness, and Playwright."""

from __future__ import annotations

import asyncio
import json
import socket
import typing
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit

import httpcore
import httpx
import pytest

from core.models.domain import RobotsPolicy
from core.ports.http import HttpResponse, SafeTarget
from tests.fakes.politeness import FakePolitenessStore

# ---------------------------------------------------------------------------
# 1. SSRF URL & IP Validation + Pre-Validated Socket (Review Focus #1)
# ---------------------------------------------------------------------------


def test_validate_safe_url_schemes_and_public_targets() -> None:
    from integrations.http.ssrf import SSRFError, validate_safe_url

    def safe_resolver(host: str, port: int) -> list[str]:
        _ = (host, port)
        return ["93.184.216.34"]

    http_target = validate_safe_url("http://Example.COM/news?a=1#frag", resolver=safe_resolver)
    assert http_target.scheme == "http"
    assert http_target.host == "example.com"
    assert http_target.port == 80
    assert http_target.resolved_ip == "93.184.216.34"
    assert http_target.path_and_query == "/news?a=1"

    https_target = validate_safe_url(
        "https://api.example.com:8443/v1/feed", resolver=safe_resolver
    )
    assert https_target.scheme == "https"
    assert https_target.port == 8443

    # ws / wss rejected by default, allowed when passed in allowed_schemes
    with pytest.raises(SSRFError):
        validate_safe_url("wss://stream.example.com/ws", resolver=safe_resolver)

    ws_target = validate_safe_url(
        "wss://stream.example.com/ws",
        allowed_schemes=("ws", "wss"),
        resolver=safe_resolver,
    )
    assert ws_target.scheme == "wss"
    assert ws_target.port == 443
    assert ws_target.resolved_ip == "93.184.216.34"

    # Non-HTTP/WS schemes always rejected
    for bad_url in [
        "file:///etc/passwd",
        "ftp://example.com/archive.tar.gz",
        "gopher://example.com:70/1",
        "javascript:alert(1)",
        "",
        "https:///missing-host",
    ]:
        with pytest.raises(SSRFError):
            validate_safe_url(bad_url, resolver=safe_resolver)


@pytest.mark.parametrize(
    "unsafe_url",
    [
        "http://127.0.0.1/admin",
        "http://127.10.20.30:8080/",
        "http://0.0.0.0/",
        "http://0.1.2.3/",
        "http://169.254.169.254/latest/meta-data/",
        "http://169.254.0.1/",
        "http://10.0.0.1/",
        "http://172.16.5.4/",
        "http://192.168.1.100/",
        "http://100.64.0.1/",
        "http://100.127.255.254/",
        "http://[::1]/",
        "http://[fe80::1]/",
        "http://[fc00::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[::ffff:169.254.169.254]/latest/meta-data/",
        "http://[::ffff:100.64.0.1]/",
        "http://[2002:7f00:0001::]/",
        "http://[2002:a9fe:a9fe::]/",
        "http://[2001:0000:4136:e378:8000:63bf:3fff:fdd2]/",
        "http://[2001:0000:7f00:0001::]/",
    ],
)
def test_validate_safe_url_blocks_private_cgnat_metadata_and_wrapped_ipv6(unsafe_url: str) -> None:
    from integrations.http.ssrf import SSRFError, validate_safe_url

    with pytest.raises(SSRFError):
        validate_safe_url(unsafe_url)


def test_validate_safe_url_blocks_mixed_public_and_private_dns_results() -> None:
    from integrations.http.ssrf import SSRFError, validate_safe_url

    def mixed_resolver(host: str, port: int) -> list[str]:
        _ = (host, port)
        return ["93.184.216.34", "127.0.0.1"]

    with pytest.raises(SSRFError):
        validate_safe_url("https://dual-homed.example.com/", resolver=mixed_resolver)


async def test_open_validated_socket_rejects_forged_private_target_and_pins_ip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from integrations.http.ssrf import (
        SSRFError,
        async_open_validated_socket,
        open_validated_socket,
    )

    forged = SafeTarget(
        scheme="https",
        host="evil.example.com",
        port=443,
        resolved_ip="169.254.169.254",
        path_and_query="/",
        original_url="https://evil.example.com/",
    )
    with pytest.raises(SSRFError):
        open_validated_socket(forged, timeout_sec=1.0)
    with pytest.raises(SSRFError):
        await async_open_validated_socket(forged, timeout_sec=1.0)

    # Verify sync and async helpers connect directly to resolved_ip without DNS lookup
    connected_addrs: list[tuple[Any, ...]] = []

    class _FakeSocket:
        def __init__(self, family: int, type_: int) -> None:
            self.family = family
            self.type = type_
            self.timeout: float | None = None
            self.blocking = True
            self.closed = False

        def settimeout(self, timeout: float | None) -> None:
            self.timeout = timeout

        def setblocking(self, flag: bool) -> None:
            self.blocking = flag

        def connect(self, addr: tuple[Any, ...]) -> None:
            connected_addrs.append(("sync", addr))

        def close(self) -> None:
            self.closed = True

    def _fail_getaddrinfo(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("open_validated_socket must not perform DNS resolution")

    monkeypatch.setattr(socket, "getaddrinfo", _fail_getaddrinfo)
    monkeypatch.setattr(socket, "socket", _FakeSocket)

    safe_target = SafeTarget(
        scheme="wss",
        host="stream.example.com",
        port=8443,
        resolved_ip="93.184.216.34",
        path_and_query="/ws",
        original_url="wss://stream.example.com:8443/ws",
    )
    sock = open_validated_socket(safe_target, timeout_sec=2.0)
    assert connected_addrs == [("sync", ("93.184.216.34", 8443))]
    sock.close()

    loop = asyncio.get_running_loop()

    async def _fake_sock_connect(sock_obj: Any, addr: tuple[Any, ...]) -> None:
        _ = sock_obj
        connected_addrs.append(("async", addr))

    monkeypatch.setattr(loop, "sock_connect", _fake_sock_connect)
    asock = await async_open_validated_socket(safe_target, timeout_sec=2.0)
    assert ("async", ("93.184.216.34", 8443)) in connected_addrs
    assert getattr(asock, "blocking", False) is False
    asock.close()


# ---------------------------------------------------------------------------
# 2. SSRFHttpClient: IP Pinning, Methods, Redirect Guard, Caps, 304
# ---------------------------------------------------------------------------


class _InMemoryStream(httpcore.AsyncNetworkStream):
    def __init__(self, response_bytes: bytes, recorded_writes: list[bytes]) -> None:
        self._buf = response_bytes
        self._pos = 0
        self._recorded_writes = recorded_writes
        self.closed = False

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        _ = timeout
        if self._pos >= len(self._buf):
            return b""
        chunk = self._buf[self._pos : self._pos + max_bytes]
        self._pos += len(chunk)
        return chunk

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        _ = timeout
        self._recorded_writes.append(buffer)

    async def aclose(self) -> None:
        self.closed = True

    async def start_tls(
        self,
        ssl_context: Any,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (ssl_context, server_hostname, timeout)
        return self

    def get_extra_info(self, info: str) -> Any:
        _ = info
        return None


class _RecordingNetworkBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, raw_http_response: bytes) -> None:
        self.raw_http_response = raw_http_response
        self.connect_calls: list[tuple[str, int]] = []
        self.recorded_writes: list[bytes] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: typing.Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (timeout, local_address, socket_options)
        self.connect_calls.append((host, port))
        return _InMemoryStream(self.raw_http_response, self.recorded_writes)

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: typing.Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise NotImplementedError

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


async def test_ssrf_http_client_pins_tcp_ip_and_sets_host_and_sni(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from integrations.http.client import SSRFHttpClient

    lookups = 0

    def rebinding_resolver(host: str, port: int) -> list[str]:
        nonlocal lookups
        _ = (host, port)
        lookups += 1
        if lookups == 1:
            return ["93.184.216.34"]
        return ["127.0.0.1"]

    def _fail_os_dns(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("SSRFHttpClient must not perform a second OS DNS lookup")

    monkeypatch.setattr(socket, "getaddrinfo", _fail_os_dns)

    raw_resp = (
        b"HTTP/1.1 200 OK\r\n"
        b"Content-Type: application/json\r\n"
        b"ETag: \"v1\"\r\n"
        b"Content-Length: 11\r\n"
        b"\r\n"
        b'{"ok":true}'
    )
    backend = _RecordingNetworkBackend(raw_resp)

    captured_sni: list[str | None] = []
    orig_start_tls = _InMemoryStream.start_tls

    async def _spy_start_tls(
        self: _InMemoryStream,
        ssl_context: Any,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.AsyncNetworkStream:
        captured_sni.append(server_hostname)
        return await orig_start_tls(self, ssl_context, server_hostname, timeout)

    monkeypatch.setattr(_InMemoryStream, "start_tls", _spy_start_tls)

    async with SSRFHttpClient(resolver=rebinding_resolver, network_backend=backend) as client:
        resp = await client.request("GET", "https://rebind.example.com/feed.json")

    assert resp.status_code == 200
    assert resp.body == b'{"ok":true}'
    assert resp.etag == '"v1"'
    assert resp.url == "https://rebind.example.com/feed.json"
    # Connected directly to pinned IP, never hostname
    assert backend.connect_calls == [("93.184.216.34", 443)]
    # TLS SNI validated against logical hostname
    assert captured_sni == ["rebind.example.com"]
    # Wire request contained Host: rebind.example.com
    wire_text = b"".join(backend.recorded_writes).decode("latin1")
    assert "host: rebind.example.com" in wire_text.lower()


async def test_ssrf_http_client_supports_get_post_head_and_304() -> None:
    from integrations.http.client import SSRFHttpClient

    seen_requests: list[tuple[str, str, dict[str, str], bytes]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(
            (request.method, str(request.url), dict(request.headers), request.content)
        )
        if request.headers.get("if-none-match") == '"abc"':
            return httpx.Response(304, headers={"ETag": '"abc"'})
        if request.method == "HEAD":
            return httpx.Response(200, headers={"Last-Modified": "Wed, 21 Oct 2015 07:28:00 GMT"})
        if request.method == "POST":
            return httpx.Response(202, json={"received": json.loads(request.content)})
        return httpx.Response(200, content=b"hello")

    transport = httpx.MockTransport(handler)
    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=transport,
    ) as client:
        post_resp = await client.request(
            "POST",
            "https://hooks.example.com/webhook",
            json_body={"event": "NEW_STORY"},
            headers={"X-Inofra-Signature": "sha256=deadbeef"},
        )
        assert post_resp.status_code == 202
        assert json.loads(post_resp.body) == {"received": {"event": "NEW_STORY"}}

        head_resp = await client.request("HEAD", "https://example.com/resource")
        assert head_resp.status_code == 200
        assert head_resp.last_modified == "Wed, 21 Oct 2015 07:28:00 GMT"

        not_mod = await client.request("GET", "https://example.com/resource", etag='"abc"')
        assert not_mod.status_code == 304
        assert not_mod.not_modified is True
        assert not_mod.body == b""

    assert seen_requests[0][0] == "POST"
    assert seen_requests[0][2]["x-inofra-signature"] == "sha256=deadbeef"
    assert seen_requests[1][0] == "HEAD"


async def test_ssrf_http_client_blocks_redirect_to_metadata_and_caps_hops() -> None:
    from integrations.http.client import SSRFHttpClient
    from integrations.http.ssrf import SSRFError

    dialed_urls: list[str] = []

    def redirect_to_metadata_handler(request: httpx.Request) -> httpx.Response:
        dialed_urls.append(str(request.url))
        return httpx.Response(
            302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
        )

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(redirect_to_metadata_handler),
    ) as client:
        with pytest.raises(SSRFError):
            await client.request("GET", "https://redirector.example.com/start")

    assert dialed_urls == ["https://redirector.example.com/start"]

    # Too many redirects (> 5 hops) rejected
    hop_count = 0

    def loop_handler(request: httpx.Request) -> httpx.Response:
        nonlocal hop_count
        hop_count += 1
        return httpx.Response(302, headers={"Location": f"https://loop.example.com/hop/{hop_count}"})

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(loop_handler),
    ) as client:
        with pytest.raises(SSRFError):
            await client.request("GET", "https://loop.example.com/hop/0")

    assert hop_count == 6


async def test_ssrf_http_client_enforces_max_bytes_and_stream_bytes() -> None:
    from integrations.http.client import ResponseTooLargeError, SSRFHttpClient

    def large_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/header-large":
            return httpx.Response(200, headers={"Content-Length": "5000"}, content=b"x" * 5000)
        if request.url.path == "/stream-large":
            return httpx.Response(200, content=b"a" * 1200)
        return httpx.Response(200, content=b"chunk1-chunk2")

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(large_handler),
    ) as client:
        with pytest.raises(ResponseTooLargeError):
            await client.request("GET", "https://cdn.example.com/header-large", max_bytes=1000)

        with pytest.raises(ResponseTooLargeError):
            await client.request("GET", "https://cdn.example.com/stream-large", max_bytes=1000)

        chunks: list[bytes] = []
        async for chunk in client.stream_bytes("https://cdn.example.com/ok", max_bytes=1000):
            chunks.append(chunk)
        assert b"".join(chunks) == b"chunk1-chunk2"

        with pytest.raises(ResponseTooLargeError):
            async for _ in client.stream_bytes(
                "https://cdn.example.com/stream-large", max_bytes=500
            ):
                pass


# ---------------------------------------------------------------------------
# 3. DomainPolitenessLimiter & RFC 9309 robots.txt
# ---------------------------------------------------------------------------


class _FakeHttpClient:
    def __init__(self, responder: Any) -> None:
        self._responder = responder
        self.calls: list[str] = []

    async def request(self, method: str, url: str, **kwargs: Any) -> HttpResponse:
        _ = (method, kwargs)
        self.calls.append(url)
        result = self._responder(url)
        if isinstance(result, Exception):
            raise result
        return result

    async def stream_bytes(self, url: str, **kwargs: Any) -> Any:
        _ = (url, kwargs)
        yield b""


async def test_politeness_robots_rfc9309_status_codes_and_override() -> None:
    from integrations.http.politeness import DomainPolitenessLimiter

    # 404 / 410 -> allow
    for code in (404, 410):
        store = FakePolitenessStore()
        http = _FakeHttpClient(
            lambda u, c=code: HttpResponse(status_code=c, url=u, headers={}, body=b"")
        )
        limiter = DomainPolitenessLimiter(store=store, http_client=http)
        dec, tok = await limiter.check_and_acquire("https://allow.example.com/news")
        assert dec.allowed is True and tok is not None
        await limiter.release("https://allow.example.com/news", tok)

    # 401 / 403 -> disallow under RESPECT, allow under ADMIN_ALLOW_OVERRIDE
    for code in (401, 403):
        store = FakePolitenessStore()
        http = _FakeHttpClient(
            lambda u, c=code: HttpResponse(status_code=c, url=u, headers={}, body=b"")
        )
        limiter = DomainPolitenessLimiter(store=store, http_client=http)
        dec, tok = await limiter.check_and_acquire(
            "https://blocked.example.com/news", robots_policy=RobotsPolicy.RESPECT
        )
        assert dec.allowed is False and tok is None

        dec2, tok2 = await limiter.check_and_acquire(
            "https://blocked.example.com/news",
            robots_policy=RobotsPolicy.ADMIN_ALLOW_OVERRIDE,
        )
        assert dec2.allowed is True and tok2 is not None
        await limiter.release("https://blocked.example.com/news", tok2)

    # 5xx / timeout -> temporary defer (not permanent disallow)
    for err_or_resp in (
        HttpResponse(
            status_code=503,
            url="https://err.example.com/robots.txt",
            headers={},
            body=b"",
        ),
        TimeoutError("robots timeout"),
    ):
        store = FakePolitenessStore()
        http = _FakeHttpClient(lambda u, r=err_or_resp: r)
        limiter = DomainPolitenessLimiter(store=store, http_client=http)
        dec, tok = await limiter.check_and_acquire("https://err.example.com/news")
        assert dec.allowed is False and tok is None
        assert dec.retry_after_sec > 0
        assert "unavailable" in dec.reason or "defer" in dec.reason


async def test_politeness_robots_rules_crawl_delay_and_retry_after() -> None:
    from integrations.http.politeness import DomainPolitenessLimiter

    robots_txt = (
        b"User-agent: *\n"
        b"Disallow: /private/\n"
        b"Allow: /private/public\n"
        b"Crawl-delay: 5\n"
    )

    store = FakePolitenessStore()
    http = _FakeHttpClient(
        lambda u: HttpResponse(status_code=200, url=u, headers={}, body=robots_txt)
    )
    limiter = DomainPolitenessLimiter(store=store, http_client=http)

    # Disallowed path
    dec_priv, tok_priv = await limiter.check_and_acquire("https://site.example.com/private/secret")
    assert dec_priv.allowed is False and tok_priv is None

    # Longest-match Allow overrides Disallow
    dec_pub, tok_pub = await limiter.check_and_acquire(
        "https://site.example.com/private/public/post"
    )
    assert dec_pub.allowed is True and tok_pub is not None
    await limiter.release("https://site.example.com/private/public/post", tok_pub)

    # Crawl-delay: 5 blocks immediate second request
    dec_fast, tok_fast = await limiter.check_and_acquire(
        "https://site.example.com/private/public/post2"
    )
    assert dec_fast.allowed is False and tok_fast is None
    assert dec_fast.retry_after_sec >= 4

    # Retry-After recording on 429 sets backoff
    store2 = FakePolitenessStore()
    http2 = _FakeHttpClient(
        lambda u: HttpResponse(status_code=404, url=u, headers={}, body=b"")
    )
    limiter2 = DomainPolitenessLimiter(store=store2, http_client=http2)
    wait_sec = await limiter2.record_response(
        "https://rate.example.com/feed", 429, {"Retry-After": "15"}
    )
    assert wait_sec == 15
    dec_429, _ = await limiter2.check_and_acquire("https://rate.example.com/feed")
    assert dec_429.allowed is False
    assert dec_429.retry_after_sec >= 14

    # HTTP-date Retry-After on 503
    future_dt = (datetime.now(UTC) + timedelta(seconds=25)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    wait_http_date = await limiter2.record_response(
        "https://date.example.com/feed", 503, {"Retry-After": future_dt}
    )
    assert wait_http_date >= 20


# ---------------------------------------------------------------------------
# 4. PlaywrightBrowserAdapter: --disable-dev-shm-usage, SSRF Guard, Render & Sniff
# ---------------------------------------------------------------------------


async def test_playwright_ssrf_guard_blocks_private_and_adapter_renders_and_sniffs() -> None:
    from integrations.http.browser import PlaywrightBrowserAdapter
    from integrations.http.ssrf import SSRFError

    adapter = PlaywrightBrowserAdapter(resolver=lambda h, p: ["93.184.216.34"])
    assert "--disable-dev-shm-usage" in adapter.launch_args

    # Initial URL SSRF check blocks metadata/private targets immediately
    with pytest.raises(SSRFError):
        await adapter.render_html("http://169.254.169.254/latest/meta-data/")
    with pytest.raises(SSRFError):
        await adapter.sniff_json_apis("http://[::ffff:127.0.0.1]/api")

    # Direct unit test on ssrf_guard route handler
    class _MockRequest:
        def __init__(self, url: str) -> None:
            self.url = url

    class _MockRoute:
        def __init__(self, url: str) -> None:
            self.request = _MockRequest(url)
            self.aborted: list[str | None] = []
            self.continued = False

        async def abort(self, error_code: str | None = None) -> None:
            self.aborted.append(error_code)

        async def fallback(self, **kwargs: Any) -> None:
            _ = kwargs
            self.continued = True

    bad_route = _MockRoute("http://169.254.169.254/latest/meta-data/")
    await adapter.ssrf_route_guard(bad_route)  # type: ignore[arg-type]
    assert len(bad_route.aborted) == 1 and not bad_route.continued

    good_route = _MockRoute("https://app.example.test/api/news.json")
    await adapter.ssrf_route_guard(good_route)  # type: ignore[arg-type]
    assert good_route.continued is True and not good_route.aborted

    # Real Chromium render_html + sniff_json_apis + SSRF subrequest blocking offline
    html_page = """
    <!doctype html>
    <html>
      <body>
        <h1 id="headline">Loading...</h1>
        <script>
          fetch('https://app.example.test/api/stories.json', {
            method: 'GET',
            headers: {'X-Client': 'inofra-test'}
          })
          .then(r => r.json())
          .then(data => {
            document.getElementById('headline').textContent = data.items[0].title;
          });
          // Malicious SSRF subrequest that must be blocked by ssrf_guard
          fetch('http://169.254.169.254/latest/meta-data/').catch(() => {});
        </script>
      </body>
    </html>
    """

    blocked_subrequests: list[str] = []
    orig_guard = adapter.ssrf_route_guard

    async def _recording_guard(route: Any) -> None:
        url = route.request.url
        if "169.254.169.254" in url:
            blocked_subrequests.append(url)
        await orig_guard(route)

    adapter.ssrf_route_guard = _recording_guard  # type: ignore[method-assign]

    async def _offline_test_router(route: Any) -> None:
        req_url = urlsplit(route.request.url)
        if req_url.hostname == "app.example.test" and req_url.path == "/":
            await route.fulfill(status=200, content_type="text/html", body=html_page)
            return
        if req_url.hostname == "app.example.test" and req_url.path == "/api/stories.json":
            await route.fulfill(
                status=200,
                content_type="application/json",
                body=json.dumps({"items": [{"title": "TSMC N2 Ramp Confirmed"}]}),
            )
            return
        await route.abort()

    # Attach context-level offline mock responder without bypassing page-level ssrf_guard
    try:
        browser = await adapter._ensure_browser()
        orig_new_context = browser.new_context

        async def _patched_new_context(**kwargs: Any) -> Any:
            ctx = await orig_new_context(**kwargs)
            await ctx.route("**/*", _offline_test_router)
            return ctx

        browser.new_context = _patched_new_context  # type: ignore[method-assign]

        rendered = await adapter.render_html("https://app.example.test/", timeout_sec=15.0)
        assert "TSMC N2 Ramp Confirmed" in rendered
        assert any("169.254.169.254" in u for u in blocked_subrequests)

        endpoints = await adapter.sniff_json_apis("https://app.example.test/", timeout_sec=15.0)
        assert len(endpoints) == 1
        assert endpoints[0].url == "https://app.example.test/api/stories.json"
        assert endpoints[0].method == "GET"
        assert endpoints[0].status_code == 200
        assert "application/json" in endpoints[0].content_type
        assert b"TSMC N2 Ramp Confirmed" in endpoints[0].sample_body
    finally:
        await adapter.aclose()
