"""L1 push, WebSub, and SSE/WebSocket stream source adapters."""

from __future__ import annotations

import asyncio
import ipaddress
import re
import time
from typing import Any
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url
from core.ports.http import HttpClientPort, HttpResponse
from integrations.http.ssrf import SSRFError, validate_safe_ip

_LINK_HEADER_ITEM_RE = re.compile(r"<([^>]+)>\s*([^,]*)")
_REL_PARAM_RE = re.compile(r"""rel\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s;]+))""", re.IGNORECASE)


def _check_host_not_unsafe_ip(url: str) -> None:
    host = (urlsplit(url).hostname or "").strip().lower()
    if not host:
        raise SSRFError(f"Missing hostname in URL: {url!r}")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return
    validate_safe_ip(host)


def _extract_links_from_header(header_value: str, base_url: str) -> tuple[str | None, str | None]:
    hub_url: str | None = None
    self_url: str | None = None
    for match in _LINK_HEADER_ITEM_RE.finditer(header_value):
        raw_target, params = match.group(1).strip(), match.group(2)
        rel_match = _REL_PARAM_RE.search(params)
        if not rel_match:
            continue
        rel_raw = next((g for g in rel_match.groups() if g), "")
        rels = {token.strip().lower() for token in rel_raw.split() if token.strip()}
        resolved = urljoin(base_url, raw_target)
        if "hub" in rels and hub_url is None:
            hub_url = resolved
        if "self" in rels and self_url is None:
            self_url = resolved
    return hub_url, self_url


def _extract_links_from_markup(body: bytes, base_url: str) -> tuple[str | None, str | None]:
    if not body:
        return None, None
    text = body[:524_288].decode("utf-8", errors="replace")
    if "hub" not in text.lower():
        return None, None
    try:
        soup = BeautifulSoup(text, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(text, "html.parser")

    hub_url: str | None = None
    self_url: str | None = None
    for tag in soup.find_all(["link", "atom:link"], href=True):
        raw_rel = tag.get("rel")
        if isinstance(raw_rel, list):
            rels = {str(r).strip().lower() for r in raw_rel}
        elif isinstance(raw_rel, str):
            rels = {r.strip().lower() for r in raw_rel.split()}
        else:
            rels = set()
        href = str(tag["href"]).strip()
        if not href:
            continue
        resolved = urljoin(base_url, href)
        if "hub" in rels and hub_url is None:
            hub_url = resolved
        if "self" in rels and self_url is None:
            self_url = resolved
    return hub_url, self_url


class L1WebhookAdapter:
    """L1 inbound webhook adapter (activated via explicit l1_mode='WEBHOOK')."""

    layer = DetectionLayer.L1_WEBHOOK

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        ctx = extra_context or {}
        if ctx.get("l1_mode") == "WEBHOOK" or ctx.get("webhook_enabled") is True:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=True,
                latency_ms=0,
                status_code=200,
                reason="Inbound webhook mode explicitly configured",
                candidate_config={
                    "l1_mode": "WEBHOOK",
                    "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                },
            )
        return ProbeAttempt(
            layer=self.layer,
            succeeded=False,
            latency_ms=0,
            reason="Inbound webhook requires explicit configuration",
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        return [], {"push_only": True}


class L1WebSubAdapter:
    """L1 WebSub hub discovery adapter (<link rel='hub'> and HTTP Link header)."""

    layer = DetectionLayer.L1_WEBSUB

    def __init__(self, http_client: HttpClientPort) -> None:
        self._http = http_client

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        start = time.monotonic()
        scheme = urlsplit(url).scheme.lower()
        if scheme not in {"http", "https"}:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason=f"WebSub requires http/https URL, got {scheme!r}",
            )

        ctx = extra_context if extra_context is not None else {}
        resp: HttpResponse | None = ctx.get("_initial_response")
        if resp is None:
            try:
                resp = await self._http.request("GET", url, timeout_sec=10.0)
            except Exception as exc:  # noqa: BLE001
                elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=False,
                    latency_ms=elapsed_ms,
                    reason=f"WebSub probe HTTP error: {exc}",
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
                reason=f"HTTP {resp.status_code} during WebSub discovery",
            )

        hub_url: str | None = None
        self_url: str | None = None
        for k, v in resp.headers.items():
            if k.lower() == "link":
                h, s = _extract_links_from_header(v, resp.url)
                if h and hub_url is None:
                    hub_url = h
                if s and self_url is None:
                    self_url = s

        if hub_url is None:
            h, s = await asyncio.to_thread(_extract_links_from_markup, resp.body, resp.url)
            hub_url = h
            if self_url is None:
                self_url = s

        if not hub_url:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=resp.status_code,
                reason="No WebSub rel='hub' link found",
            )

        hub_scheme = urlsplit(hub_url).scheme.lower()
        if hub_scheme not in {"http", "https"}:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=resp.status_code,
                reason=f"Unsafe WebSub hub scheme: {hub_scheme!r}",
            )
        try:
            _check_host_not_unsafe_ip(hub_url)
        except SSRFError as exc:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=resp.status_code,
                reason=f"WebSub hub failed SSRF check: {exc}",
            )

        topic_url = self_url or resp.url
        try:
            topic_canon = canonicalize_url(topic_url)
        except ValueError:
            topic_canon = topic_url

        return ProbeAttempt(
            layer=self.layer,
            succeeded=True,
            latency_ms=elapsed_ms,
            status_code=resp.status_code,
            reason=f"WebSub hub discovered: {hub_url}",
            candidate_config={
                "hub_url": hub_url,
                "topic_url": topic_canon,
                "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
            },
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        return [], {
            "push_only": True,
            "hub_url": source.websub_hub_url or source.method_config.get("hub_url"),
        }


class L1StreamAdapter:
    """L1 SSE (text/event-stream) and WebSocket (ws/wss) stream adapter."""

    layer = DetectionLayer.L1_STREAM

    def __init__(self, http_client: HttpClientPort) -> None:
        self._http = http_client

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        start = time.monotonic()
        parts = urlsplit(url.strip())
        scheme = parts.scheme.lower()
        ctx = extra_context or {}

        if scheme in {"ws", "wss"}:
            try:
                _check_host_not_unsafe_ip(url)
            except SSRFError as exc:
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=False,
                    latency_ms=0,
                    reason=f"WebSocket URL failed SSRF check: {exc}",
                )
            return ProbeAttempt(
                layer=self.layer,
                succeeded=True,
                latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                status_code=101,
                reason="WebSocket stream URL detected",
                candidate_config={
                    "stream_type": "websocket",
                    "stream_url": url.strip(),
                    "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                },
            )

        if scheme not in {"http", "https"}:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason=f"Unsupported scheme for L1 stream: {scheme!r}",
            )

        if ctx.get("l1_mode") == "STREAM":
            try:
                _check_host_not_unsafe_ip(url)
            except SSRFError as exc:
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=False,
                    latency_ms=0,
                    reason=f"Stream URL failed SSRF check: {exc}",
                )
            return ProbeAttempt(
                layer=self.layer,
                succeeded=True,
                latency_ms=0,
                status_code=200,
                reason="SSE stream explicitly configured",
                candidate_config={
                    "stream_type": "sse",
                    "stream_url": url.strip(),
                    "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                },
            )

        initial: HttpResponse | None = ctx.get("_initial_response")
        if initial is not None:
            ct = next(
                (v.lower() for k, v in initial.headers.items() if k.lower() == "content-type"),
                "",
            )
            if "text/event-stream" in ct:
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=True,
                    latency_ms=0,
                    status_code=initial.status_code,
                    reason="SSE text/event-stream Content-Type detected",
                    candidate_config={
                        "stream_type": "sse",
                        "stream_url": initial.url,
                        "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                    },
                )
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                status_code=initial.status_code,
                reason="Not an SSE stream endpoint",
            )

        try:
            resp = await self._http.request(
                "HEAD",
                url,
                headers={"Accept": "text/event-stream"},
                timeout_sec=5.0,
            )
        except Exception as exc:  # noqa: BLE001
            elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                reason=f"SSE HEAD check failed: {exc}",
            )

        elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
        ct = next(
            (v.lower() for k, v in resp.headers.items() if k.lower() == "content-type"),
            "",
        )
        if resp.status_code < 400 and "text/event-stream" in ct:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=True,
                latency_ms=elapsed_ms,
                status_code=resp.status_code,
                reason="SSE text/event-stream endpoint detected",
                candidate_config={
                    "stream_type": "sse",
                    "stream_url": resp.url,
                    "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                },
            )

        return ProbeAttempt(
            layer=self.layer,
            succeeded=False,
            latency_ms=elapsed_ms,
            status_code=resp.status_code,
            reason="No text/event-stream endpoint detected",
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        return [], {"stream_only": True}
