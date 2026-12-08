"""Crawler trap detection and domain boundary URL filtering."""

from __future__ import annotations

import re
from collections import Counter
from urllib.parse import parse_qsl, urlsplit

from core.normalization.url import registrable_domain

_MAX_URL_LENGTH = 2048
_MAX_PATH_DEPTH = 12
_MAX_QUERY_PARAMS = 5
_MAX_QUERY_LENGTH = 256

_BINARY_EXTENSIONS = frozenset(
    {
        ".pdf",
        ".zip",
        ".tar",
        ".gz",
        ".tgz",
        ".bz2",
        ".7z",
        ".rar",
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".webp",
        ".svg",
        ".ico",
        ".bmp",
        ".tiff",
        ".mp4",
        ".mp3",
        ".wav",
        ".avi",
        ".mov",
        ".mkv",
        ".webm",
        ".flv",
        ".woff",
        ".woff2",
        ".ttf",
        ".eot",
        ".otf",
        ".exe",
        ".dmg",
        ".pkg",
        ".deb",
        ".rpm",
        ".iso",
        ".bin",
        ".doc",
        ".docx",
        ".xls",
        ".xlsx",
        ".ppt",
        ".pptx",
        ".csv",
        ".css",
        ".js",
        ".map",
    }
)

_TRAP_PATH_SEGMENTS = frozenset(
    {
        "login",
        "signin",
        "sign-in",
        "log-in",
        "logout",
        "signout",
        "signup",
        "sign-up",
        "register",
        "cart",
        "checkout",
        "basket",
        "wishlist",
        "account",
        "my-account",
        "wp-login.php",
        "wp-admin",
        "oauth",
        "sso",
        "cgi-bin",
    }
)

_SESSION_QUERY_KEYS = frozenset(
    {
        "sessionid",
        "jsessionid",
        "phpsessid",
        "aspsessionid",
        "session_id",
        "sid",
        "auth_token",
        "csrf",
        "csrftoken",
    }
)


def _matches_any_pattern(url: str, patterns: list[str]) -> bool:
    for pattern in patterns:
        if not pattern:
            continue
        try:
            if re.search(pattern, url, re.IGNORECASE):
                return True
        except re.error:
            if pattern.lower() in url.lower():
                return True
    return False


def _has_repeated_path_segments(segments: list[str]) -> bool:
    if len(segments) > _MAX_PATH_DEPTH:
        return True
    lowered = [seg.lower() for seg in segments]
    # Consecutive repeating n-grams of length >= 2 (e.g., /a/b/a/b or /a/b/c/a/b/c)
    max_k = len(lowered) // 2
    for k in range(2, min(max_k, 5) + 1):
        for i in range(len(lowered) - 2 * k + 1):
            if lowered[i : i + k] == lowered[i + k : i + 2 * k]:
                return True
    # Any single segment appearing >= 3 times (e.g. /loop/loop/loop)
    counts = Counter(lowered)
    if counts and counts.most_common(1)[0][1] >= 3:
        return True
    # Multiple repeated segments in the same path (e.g. /a/b/c/a/b)
    if len(lowered) - len(counts) >= 2:
        return True
    return False


def is_crawler_trap(
    url: str,
    *,
    allow_patterns: list[str] | None = None,
    deny_patterns: list[str] | None = None,
    root_domain: str | None = None,
) -> bool:
    """Return True if URL is a crawler trap, binary asset, off-domain, or denied."""
    cleaned = url.strip()
    if not cleaned or len(cleaned) > _MAX_URL_LENGTH:
        return True

    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return True

    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.hostname:
        return True

    if root_domain:
        expected_root = registrable_domain(root_domain)
        target_root = registrable_domain(cleaned)
        if not expected_root or not target_root or target_root != expected_root:
            return True

    if deny_patterns and _matches_any_pattern(cleaned, deny_patterns):
        return True

    if allow_patterns and not _matches_any_pattern(cleaned, allow_patterns):
        return True

    path = parsed.path or "/"
    segments = [seg for seg in path.split("/") if seg]

    # Binary / non-HTML extensions
    if segments:
        last_seg = segments[-1].lower()
        dot_idx = last_seg.rfind(".")
        if dot_idx != -1 and last_seg[dot_idx:] in _BINARY_EXTENSIONS:
            return True

    # Login / cart / auth path segments
    for seg in segments:
        if seg.lower() in _TRAP_PATH_SEGMENTS:
            return True

    # Repeated path segments / excessive depth
    if _has_repeated_path_segments(segments):
        return True

    # Query param explosion & session traps
    if parsed.query:
        if len(parsed.query) > _MAX_QUERY_LENGTH:
            return True
        params = parse_qsl(parsed.query, keep_blank_values=True)
        if len(params) > _MAX_QUERY_PARAMS:
            return True
        key_counts: Counter[str] = Counter()
        for raw_key, _ in params:
            k = raw_key.lower()
            if k in _SESSION_QUERY_KEYS or "session" in k:
                return True
            key_counts[k] += 1
            if key_counts[k] >= 3:
                return True

    return False
