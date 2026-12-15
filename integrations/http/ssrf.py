"""SSRF URL/IP validation and pre-validated socket helpers."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from collections.abc import Callable, Collection, Sequence
from typing import Any, Literal, cast
from urllib.parse import urlsplit

from core.ports.http import SafeTarget

_VALID_SCHEMES: frozenset[str] = frozenset({"http", "https", "ws", "wss"})

_BLOCKED_IPV4_NETWORKS: tuple[ipaddress.IPv4Network, ...] = (
    ipaddress.IPv4Network("0.0.0.0/8"),
    ipaddress.IPv4Network("10.0.0.0/8"),
    ipaddress.IPv4Network("100.64.0.0/10"),  # CGNAT / shared address space
    ipaddress.IPv4Network("127.0.0.0/8"),
    ipaddress.IPv4Network("169.254.0.0/16"),  # Link-local & cloud metadata
    ipaddress.IPv4Network("172.16.0.0/12"),
    ipaddress.IPv4Network("192.0.0.0/24"),
    ipaddress.IPv4Network("192.0.2.0/24"),
    ipaddress.IPv4Network("192.168.0.0/16"),
    ipaddress.IPv4Network("198.18.0.0/15"),
    ipaddress.IPv4Network("198.51.100.0/24"),
    ipaddress.IPv4Network("203.0.113.0/24"),
    ipaddress.IPv4Network("224.0.0.0/4"),
    ipaddress.IPv4Network("240.0.0.0/4"),
)

_BLOCKED_IPV6_NETWORKS: tuple[ipaddress.IPv6Network, ...] = (
    ipaddress.IPv6Network("::/128"),
    ipaddress.IPv6Network("::1/128"),
    ipaddress.IPv6Network("::ffff:0:0/96"),  # IPv4-mapped IPv6
    ipaddress.IPv6Network("::ffff:0:0:0/96"),  # IPv4-translated IPv6
    ipaddress.IPv6Network("64:ff9b::/96"),  # NAT64
    ipaddress.IPv6Network("64:ff9b:1::/48"),  # Local-use NAT64
    ipaddress.IPv6Network("100::/64"),  # Discard-only
    ipaddress.IPv6Network("2001::/32"),  # Teredo
    ipaddress.IPv6Network("2001:2::/48"),  # Benchmarking
    ipaddress.IPv6Network("2001:db8::/32"),  # Documentation
    ipaddress.IPv6Network("2002::/16"),  # 6to4
    ipaddress.IPv6Network("fc00::/7"),  # Unique local addresses
    ipaddress.IPv6Network("fe80::/10"),  # Link-local
    ipaddress.IPv6Network("ff00::/8"),  # Multicast
)

ResolverFn = Callable[[str, int], Sequence[str]]


class SSRFError(ValueError):
    """Raised when a target URL or resolved IP violates SSRF policy."""


def _validate_ip_object(
    ip: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped is not None:
            _validate_ip_object(ip.ipv4_mapped)
            raise SSRFError(f"IPv4-mapped IPv6 address is disallowed: {ip}")
        if ip.sixtofour is not None:
            _validate_ip_object(ip.sixtofour)
            raise SSRFError(f"6to4 IPv6 address is disallowed: {ip}")
        if ip.teredo is not None:
            server_ip, client_ip = ip.teredo
            try:
                _validate_ip_object(server_ip)
                _validate_ip_object(client_ip)
            except SSRFError as exc:
                raise SSRFError(f"Teredo IPv6 address embeds unsafe IPv4: {ip}") from exc
            raise SSRFError(f"Teredo IPv6 address is disallowed: {ip}")
        for net6 in _BLOCKED_IPV6_NETWORKS:
            if ip in net6:
                raise SSRFError(f"IPv6 address {ip} falls in blocked range {net6}")
    else:
        for net4 in _BLOCKED_IPV4_NETWORKS:
            if ip in net4:
                raise SSRFError(f"IPv4 address {ip} falls in blocked range {net4}")

    if (
        not ip.is_global
        or ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    ):
        raise SSRFError(f"Non-global IP address is disallowed: {ip}")

    return ip


def validate_safe_ip(raw_ip: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    """Parse and validate a single IP literal, unwrapping IPv4-mapped/6to4/Teredo IPv6."""
    cleaned = raw_ip.strip()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if not cleaned or "%" in cleaned:
        raise SSRFError(f"Invalid or scoped IP address: {raw_ip!r}")
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError as exc:
        raise SSRFError(f"Invalid IP address: {raw_ip!r}") from exc
    return _validate_ip_object(ip)


def _default_port_for_scheme(scheme: str) -> int:
    if scheme in {"http", "ws"}:
        return 80
    if scheme in {"https", "wss"}:
        return 443
    raise SSRFError(f"Unsupported scheme: {scheme!r}")


def _resolve_host_ips(
    host: str, port: int, resolver: ResolverFn | None
) -> list[str]:
    try:
        ipaddress.ip_address(host)
        return [host]
    except ValueError:
        pass

    if resolver is not None:
        raw_ips = list(resolver(host, port))
        if not raw_ips:
            raise SSRFError(f"DNS resolver returned no addresses for {host!r}")
        return raw_ips

    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise SSRFError(f"DNS resolution failed for {host!r}: {exc}") from exc

    ips: list[str] = []
    seen: set[str] = set()
    for _family, _socktype, _proto, _canonname, sockaddr in infos:
        ip_str = str(sockaddr[0])
        if ip_str not in seen:
            seen.add(ip_str)
            ips.append(ip_str)

    if not ips:
        raise SSRFError(f"DNS resolution returned no addresses for {host!r}")
    return ips


def _normalize_internal_hosts(allowed_internal_hosts: Collection[str] | None) -> frozenset[str]:
    if not allowed_internal_hosts:
        return frozenset()
    return frozenset(
        h.strip().lower().rstrip(".") for h in allowed_internal_hosts if h and h.strip()
    )


def validate_safe_url(
    url: str,
    allowed_schemes: Sequence[str] = ("http", "https"),
    resolver: ResolverFn | None = None,
    allowed_internal_hosts: Collection[str] | None = None,
) -> SafeTarget:
    """Validate URL scheme, hostname, and ALL resolved IPs against SSRF rules.

    When ``allowed_internal_hosts`` is explicitly provided (opt-in, fail-closed by default),
    hostnames matching that allowlist may resolve to private/loopback IPs while still
    enforcing scheme, port, no-embedded-credentials, and IP-pinned connections.
    """
    cleaned = url.strip()
    if not cleaned:
        raise SSRFError("URL must be non-empty")

    try:
        parts = urlsplit(cleaned)
    except ValueError as exc:
        raise SSRFError(f"Malformed URL {url!r}: {exc}") from exc

    scheme = parts.scheme.lower()
    normalized_allowed = {s.lower() for s in allowed_schemes} & _VALID_SCHEMES
    if scheme not in normalized_allowed:
        raise SSRFError(f"Disallowed URL scheme {scheme!r} for URL {url!r}")

    if parts.username is not None or parts.password is not None:
        raise SSRFError("URLs containing embedded credentials are disallowed")

    host = (parts.hostname or "").strip().lower().rstrip(".")
    if not host:
        raise SSRFError(f"URL is missing a hostname: {url!r}")

    try:
        port = parts.port if parts.port is not None else _default_port_for_scheme(scheme)
    except ValueError as exc:
        raise SSRFError(f"Invalid port in URL {url!r}: {exc}") from exc

    if port < 1 or port > 65535:
        raise SSRFError(f"Port out of range in URL {url!r}: {port}")

    candidate_ips = _resolve_host_ips(host, port, resolver)
    internal_allowlist = _normalize_internal_hosts(allowed_internal_hosts)
    if host in internal_allowlist:
        validated_ips: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = []
        for ip_str in candidate_ips:
            try:
                validated_ips.append(ipaddress.ip_address(ip_str.strip().split("%", 1)[0]))
            except ValueError as exc:
                raise SSRFError(f"Invalid IP literal {ip_str!r}") from exc
    else:
        validated_ips = [validate_safe_ip(ip_str) for ip_str in candidate_ips]

    # Prefer IPv4 when both A and AAAA records are present, preserving first safe IP.
    chosen_ip = next(
        (ip for ip in validated_ips if isinstance(ip, ipaddress.IPv4Address)),
        validated_ips[0],
    )

    path = parts.path or "/"
    path_and_query = f"{path}?{parts.query}" if parts.query else path

    return SafeTarget(
        scheme=cast(Literal["http", "https", "ws", "wss"], scheme),
        host=host,
        port=port,
        resolved_ip=str(chosen_ip),
        path_and_query=path_and_query,
        original_url=cleaned,
    )


async def async_validate_safe_url(
    url: str,
    allowed_schemes: Sequence[str] = ("http", "https"),
    resolver: ResolverFn | None = None,
    allowed_internal_hosts: Collection[str] | None = None,
) -> SafeTarget:
    """Async wrapper running system DNS resolution off the event loop."""
    if resolver is not None:
        return validate_safe_url(
            url,
            allowed_schemes=allowed_schemes,
            resolver=resolver,
            allowed_internal_hosts=allowed_internal_hosts,
        )
    return await asyncio.to_thread(
        validate_safe_url,
        url,
        allowed_schemes=allowed_schemes,
        resolver=None,
        allowed_internal_hosts=allowed_internal_hosts,
    )


def open_validated_socket(
    safe_target: SafeTarget,
    *,
    timeout_sec: float = 15.0,
    non_blocking: bool = False,
) -> socket.socket:
    """Open a TCP socket pinned directly to safe_target.resolved_ip without DNS lookup."""
    ip = validate_safe_ip(safe_target.resolved_ip)
    family = socket.AF_INET6 if isinstance(ip, ipaddress.IPv6Address) else socket.AF_INET
    addr: tuple[Any, ...] = (
        (str(ip), safe_target.port, 0, 0)
        if family == socket.AF_INET6
        else (str(ip), safe_target.port)
    )

    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        sock.settimeout(timeout_sec)
        sock.connect(addr)
        if non_blocking:
            sock.setblocking(False)
        return sock
    except Exception:
        sock.close()
        raise


async def async_open_validated_socket(
    safe_target: SafeTarget,
    *,
    timeout_sec: float = 15.0,
) -> socket.socket:
    """Open a non-blocking TCP socket pinned to safe_target.resolved_ip for asyncio/WebSockets."""
    ip = validate_safe_ip(safe_target.resolved_ip)
    family = socket.AF_INET6 if isinstance(ip, ipaddress.IPv6Address) else socket.AF_INET
    addr: tuple[Any, ...] = (
        (str(ip), safe_target.port, 0, 0)
        if family == socket.AF_INET6
        else (str(ip), safe_target.port)
    )

    sock = socket.socket(family, socket.SOCK_STREAM)
    try:
        sock.setblocking(False)
        loop = asyncio.get_running_loop()
        await asyncio.wait_for(loop.sock_connect(sock, addr), timeout=timeout_sec)
        return sock
    except Exception:
        sock.close()
        raise
