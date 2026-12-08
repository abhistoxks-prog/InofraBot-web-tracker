"""HTTP and browser port protocols."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Literal, Protocol

from pydantic import Field

from core.models.domain import InofraModel


class SafeTarget(InofraModel):
    scheme: Literal["http", "https", "ws", "wss"]
    host: str
    port: int
    resolved_ip: str
    path_and_query: str
    original_url: str


class HttpResponse(InofraModel):
    status_code: int
    url: str
    headers: dict[str, str]
    body: bytes
    not_modified: bool = False
    etag: str | None = None
    last_modified: str | None = None


class HttpClientPort(Protocol):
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
    ) -> HttpResponse: ...

    def stream_bytes(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        max_bytes: int = 52_428_800,
        timeout_sec: float = 30.0,
    ) -> AsyncIterator[bytes]: ...


class SniffedApiEndpoint(InofraModel):
    url: str
    method: str
    request_headers: dict[str, str] = Field(default_factory=dict)
    post_data: str | None = None
    status_code: int
    content_type: str = ""
    sample_body: bytes = b""


class BrowserPort(Protocol):
    async def render_html(self, url: str, *, timeout_sec: float = 20.0) -> str: ...

    async def sniff_json_apis(
        self, url: str, *, timeout_sec: float = 20.0
    ) -> list[SniffedApiEndpoint]: ...
