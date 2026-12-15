"""IP-pinned SSRF-safe async HTTP client implementing HttpClientPort."""

from __future__ import annotations

import ssl
from collections.abc import AsyncIterator, Collection, Iterable, Sequence
from contextvars import ContextVar
from typing import Any, Literal
from urllib.parse import urljoin

import httpcore
import httpx

from core.ports.http import HttpResponse, SafeTarget
from integrations.http.ssrf import (
    ResolverFn,
    SSRFError,
    async_validate_safe_url,
    validate_safe_ip,
)

_PINNED_TARGET: ContextVar[tuple[str, str, bool] | None] = ContextVar(
    "inofra_pinned_target", default=None
)
_REDIRECT_STATUSES: frozenset[int] = frozenset({301, 302, 303, 307, 308})


class ResponseTooLargeError(ValueError):
    """Raised when an HTTP response exceeds the configured max_bytes cap."""


class _PinnedNetworkBackend(httpcore.AsyncNetworkBackend):
    """Forces httpcore TCP connects to use the pre-validated IP literal (no 2nd DNS)."""

    def __init__(self, inner: httpcore.AsyncNetworkBackend) -> None:
        self._inner = inner

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        pinned = _PINNED_TARGET.get()
        if pinned is not None:
            expected_host, resolved_ip, allow_internal = pinned
            if host.rstrip(".").lower() != expected_host.rstrip(".").lower():
                raise httpcore.ConnectError(
                    f"Pinned host mismatch: got {host!r}, expected {expected_host!r}"
                )
            if not allow_internal:
                validate_safe_ip(resolved_ip)
            connect_host = resolved_ip
        else:
            validate_safe_ip(host)
            connect_host = host

        return await self._inner.connect_tcp(
            connect_host,
            port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("Unix sockets are disabled for SSRFHttpClient")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


def _format_host_header(target: SafeTarget) -> str:
    host_display = f"[{target.host}]" if ":" in target.host else target.host
    is_default = (target.scheme in {"http", "ws"} and target.port == 80) or (
        target.scheme in {"https", "wss"} and target.port == 443
    )
    return host_display if is_default else f"{host_display}:{target.port}"


def _build_pinned_transport(
    *,
    network_backend: httpcore.AsyncNetworkBackend | None,
    verify_tls: bool | ssl.SSLContext,
) -> httpx.AsyncHTTPTransport:
    transport = httpx.AsyncHTTPTransport(
        verify=verify_tls,
        trust_env=False,
        http1=True,
        http2=True,
        limits=httpx.Limits(max_keepalive_connections=0, max_connections=100),
    )
    inner_backend = network_backend or transport._pool._network_backend  # noqa: SLF001
    transport._pool._network_backend = _PinnedNetworkBackend(inner_backend)  # noqa: SLF001
    return transport


class SSRFHttpClient:
    """Production HttpClientPort with IP-pinned TCP/TLS and manual redirect SSRF guard."""

    def __init__(
        self,
        *,
        resolver: ResolverFn | None = None,
        user_agent: str = "WebTracker/1.0 (+mailto:alerts@example.com)",
        max_redirects: int = 5,
        allowed_schemes: Sequence[str] = ("http", "https"),
        allowed_internal_hosts: Collection[str] | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        network_backend: httpcore.AsyncNetworkBackend | None = None,
        verify_tls: bool | ssl.SSLContext = True,
    ) -> None:
        self._resolver = resolver
        self._user_agent = user_agent
        self._max_redirects = max_redirects
        self._allowed_schemes = tuple(allowed_schemes)
        self._allowed_internal_hosts: frozenset[str] = frozenset(
            h.strip().lower().rstrip(".") for h in (allowed_internal_hosts or ()) if h and h.strip()
        )

        if transport is not None:
            self._transport = transport
            self._owns_transport = False
        else:
            self._transport = _build_pinned_transport(
                network_backend=network_backend,
                verify_tls=verify_tls,
            )
            self._owns_transport = True

        self._client = httpx.AsyncClient(
            transport=self._transport,
            follow_redirects=False,
            trust_env=False,
        )

    async def __aenter__(self) -> SSRFHttpClient:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._client.aclose()

    def _prepare_headers(
        self,
        target: SafeTarget,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> dict[str, str]:
        merged: dict[str, str] = {}
        if extra_headers:
            merged.update(extra_headers)

        lowered = {k.lower() for k in merged}
        if "user-agent" not in lowered:
            merged["User-Agent"] = self._user_agent
        if "host" not in lowered:
            merged["Host"] = _format_host_header(target)
        if etag and "if-none-match" not in lowered:
            merged["If-None-Match"] = etag
        if last_modified and "if-modified-since" not in lowered:
            merged["If-Modified-Since"] = last_modified
        return merged

    async def _send_pinned(
        self,
        method: str,
        target: SafeTarget,
        *,
        headers: dict[str, str],
        json_body: dict[str, Any] | list[Any] | None,
        raw_body: bytes | None,
        timeout_sec: float,
    ) -> httpx.Response:
        request = self._client.build_request(
            method=method,
            url=target.original_url,
            headers=headers,
            json=json_body,
            content=raw_body,
            timeout=httpx.Timeout(timeout_sec),
        )
        request.extensions["sni_hostname"] = target.host
        request.extensions["inofra_pinned_ip"] = target.resolved_ip

        allow_internal = target.host.rstrip(".").lower() in self._allowed_internal_hosts
        token = _PINNED_TARGET.set((target.host, target.resolved_ip, allow_internal))
        try:
            return await self._client.send(request, stream=True)
        finally:
            _PINNED_TARGET.reset(token)

    @staticmethod
    def _check_content_length(response: httpx.Response, max_bytes: int) -> None:
        raw_len = response.headers.get("content-length")
        if raw_len is not None:
            try:
                content_length = int(raw_len.strip())
            except ValueError:
                return
            if content_length > max_bytes:
                raise ResponseTooLargeError(
                    f"Response Content-Length {content_length} exceeds limit {max_bytes}"
                )

    async def request(
        self,
        method: Literal["GET", "POST", "HEAD"],
        url: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
        headers: dict[str, str] | None = None,
        json_body: dict[str, Any] | list[Any] | None = None,
        raw_body: bytes | None = None,
        max_bytes: int = 2_097_152,
        timeout_sec: float = 15.0,
    ) -> HttpResponse:
        if method not in {"GET", "POST", "HEAD"}:
            raise ValueError(f"Unsupported HTTP method: {method!r}")

        current_url = url
        current_method: str = method
        current_json = json_body
        current_raw = raw_body
        current_headers = dict(headers) if headers else None
        hops = 0

        while True:
            target = await async_validate_safe_url(
                current_url,
                allowed_schemes=self._allowed_schemes,
                resolver=self._resolver,
                allowed_internal_hosts=self._allowed_internal_hosts or None,
            )
            req_headers = self._prepare_headers(
                target,
                etag=etag if hops == 0 else None,
                last_modified=last_modified if hops == 0 else None,
                extra_headers=current_headers,
            )
            response = await self._send_pinned(
                current_method,
                target,
                headers=req_headers,
                json_body=current_json,
                raw_body=current_raw,
                timeout_sec=timeout_sec,
            )

            try:
                resp_headers = {k: v for k, v in response.headers.items()}
                location = response.headers.get("location")
                if response.status_code in _REDIRECT_STATUSES and location:
                    hops += 1
                    if hops > self._max_redirects:
                        raise SSRFError(
                            f"Exceeded maximum redirects ({self._max_redirects}) for {url!r}"
                        )
                    next_url = urljoin(current_url, location.strip())
                    if response.status_code in {301, 302, 303} and current_method == "POST":
                        current_method = "GET"
                        current_json = None
                        current_raw = None
                        if current_headers:
                            current_headers = {
                                k: v
                                for k, v in current_headers.items()
                                if k.lower() not in {"content-type", "content-length"}
                            }
                    current_url = next_url
                    continue

                if response.status_code == 304:
                    return HttpResponse(
                        status_code=304,
                        url=current_url,
                        headers=resp_headers,
                        body=b"",
                        not_modified=True,
                        etag=response.headers.get("etag"),
                        last_modified=response.headers.get("last-modified"),
                    )

                self._check_content_length(response, max_bytes)
                chunks: list[bytes] = []
                total_bytes = 0
                if current_method != "HEAD":
                    async for chunk in response.aiter_bytes():
                        total_bytes += len(chunk)
                        if total_bytes > max_bytes:
                            raise ResponseTooLargeError(
                                f"Response body exceeded max_bytes={max_bytes}"
                            )
                        chunks.append(chunk)

                return HttpResponse(
                    status_code=response.status_code,
                    url=current_url,
                    headers=resp_headers,
                    body=b"".join(chunks),
                    not_modified=False,
                    etag=response.headers.get("etag"),
                    last_modified=response.headers.get("last-modified"),
                )
            finally:
                await response.aclose()

    async def stream_bytes(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        max_bytes: int = 52_428_800,
        timeout_sec: float = 30.0,
    ) -> AsyncIterator[bytes]:
        current_url = url
        hops = 0

        while True:
            target = await async_validate_safe_url(
                current_url,
                allowed_schemes=self._allowed_schemes,
                resolver=self._resolver,
                allowed_internal_hosts=self._allowed_internal_hosts or None,
            )
            req_headers = self._prepare_headers(target, extra_headers=headers)
            response = await self._send_pinned(
                "GET",
                target,
                headers=req_headers,
                json_body=None,
                raw_body=None,
                timeout_sec=timeout_sec,
            )

            location = response.headers.get("location")
            if response.status_code in _REDIRECT_STATUSES and location:
                await response.aclose()
                hops += 1
                if hops > self._max_redirects:
                    raise SSRFError(
                        f"Exceeded maximum redirects ({self._max_redirects}) for {url!r}"
                    )
                current_url = urljoin(current_url, location.strip())
                continue

            try:
                self._check_content_length(response, max_bytes)
                total_bytes = 0
                async for chunk in response.aiter_bytes():
                    total_bytes += len(chunk)
                    if total_bytes > max_bytes:
                        raise ResponseTooLargeError(
                            f"Streamed response exceeded max_bytes={max_bytes}"
                        )
                    yield chunk
                return
            finally:
                await response.aclose()
