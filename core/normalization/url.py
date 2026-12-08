"""URL canonicalization and offline Public Suffix List helpers."""

from __future__ import annotations

import ipaddress
import re
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import tldextract

# Strictly offline PSL extractor (zero runtime network fetches).
_OFFLINE_TLD_EXTRACT = tldextract.TLDExtract(suffix_list_urls=())

_TRACKING_PARAM_PREFIXES = ("utm_",)
_TRACKING_PARAM_NAMES = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "gbraid",
        "wbraid",
        "msclkid",
        "yclid",
        "mc_cid",
        "mc_eid",
        "igshid",
        "ref_src",
        "_hsenc",
        "_hsmi",
        "mkt_tok",
        "oly_enc_id",
        "oly_anon_id",
        "vero_id",
        "spm",
        "scm",
    }
)
_MULTI_SLASH_RE = re.compile(r"/{2,}")


def _is_tracking_param(key: str) -> bool:
    lowered = key.lower()
    if lowered in _TRACKING_PARAM_NAMES:
        return True
    return any(lowered.startswith(prefix) for prefix in _TRACKING_PARAM_PREFIXES)


def canonicalize_url(url: str) -> str:
    """Normalize scheme/host/port/path, strip fragments & tracking query params, sort query."""
    cleaned = url.strip()
    if not cleaned:
        raise ValueError("URL must be non-empty")

    parts = urlsplit(cleaned)
    scheme = (parts.scheme or "https").lower()
    hostname = (parts.hostname or "").lower()
    if not hostname:
        raise ValueError(f"URL missing hostname: {url!r}")

    port = parts.port
    is_default_port = (scheme in {"http", "ws"} and port == 80) or (
        scheme in {"https", "wss"} and port == 443
    )
    host_display = f"[{hostname}]" if ":" in hostname else hostname
    netloc = host_display if (port is None or is_default_port) else f"{host_display}:{port}"

    path = _MULTI_SLASH_RE.sub("/", parts.path or "/")
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/")
    if not path:
        path = "/"

    filtered_params = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not _is_tracking_param(k)
    ]
    filtered_params.sort(key=lambda pair: (pair[0], pair[1]))
    query = urlencode(filtered_params, doseq=True)

    return urlunsplit((scheme, netloc, path, query, ""))


def registrable_domain(url_or_host: str) -> str:
    """Extract the eTLD+1 registrable domain using an offline Public Suffix List."""
    candidate = url_or_host.strip()
    if not candidate:
        return ""

    parsed = urlsplit(candidate if "://" in candidate else f"https://{candidate}")
    host = (parsed.hostname or candidate).strip().lower()

    try:
        ipaddress.ip_address(host)
        return host
    except ValueError:
        pass

    ext = _OFFLINE_TLD_EXTRACT(host)
    if ext.domain and ext.suffix:
        return f"{ext.domain}.{ext.suffix}".lower()
    if ext.domain:
        return ext.domain.lower()
    return host
