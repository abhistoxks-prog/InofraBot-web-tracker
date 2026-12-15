"""Adaptive polling interval computation honoring HTTP Retry-After & Cache-Control."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

_CACHE_CONTROL_MAX_AGE_RE = re.compile(r"(?:^|,)\s*max-age\s*=\s*\"?(\d+)\"?", re.IGNORECASE)


def _lookup_header(headers: Mapping[str, str] | None, name: str) -> str | None:
    if not headers:
        return None
    target = name.lower()
    for key, value in headers.items():
        if key.lower() == target:
            return value
    return None


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> int | None:
    """Parse an HTTP Retry-After header (delta-seconds or HTTP-date) into non-negative seconds."""
    if not value:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None

    try:
        delta = int(cleaned)
        return max(0, delta)
    except ValueError:
        pass

    try:
        dt = parsedate_to_datetime(cleaned)
    except (TypeError, ValueError, OverflowError):
        return None

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    ref_now = now if now is not None else datetime.now(UTC)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=UTC)
    seconds = math.ceil((dt - ref_now).total_seconds())
    return max(0, seconds)


def parse_cache_control_max_age(value: str | None) -> int | None:
    """Parse max-age=<seconds> from an HTTP Cache-Control header."""
    if not value:
        return None
    match = _CACHE_CONTROL_MAX_AGE_RE.search(value)
    if match is None:
        return None
    return max(0, int(match.group(1)))


def compute_next_poll_interval(
    avg_update_cadence_sec: float | None = None,
    heat_score: float = 0.5,
    cache_304_ratio: float = 0.0,
    min_interval_sec: int = 60,
    max_interval_sec: int = 3600,
    *,
    current_interval_sec: int | None = None,
    consecutive_failures: int = 0,
    bandit_multiplier: float = 1.0,
    headers: Mapping[str, str] | None = None,
    now: datetime | None = None,
) -> int:
    """Compute the next poll interval in seconds.

    Adapts to update cadence, source heat score, HTTP 304 cache hit ratio, and failure
    streak, while strictly honoring HTTP ``Cache-Control: max-age=...`` and
    ``Retry-After`` (both delta seconds and HTTP-date).
    """
    min_bound = max(1, int(min_interval_sec))
    max_bound = max(min_bound, int(max_interval_sec))

    heat = max(0.0, min(1.0, float(heat_score)))
    ratio_304 = max(0.0, min(1.0, float(cache_304_ratio)))

    if avg_update_cadence_sec is not None and avg_update_cadence_sec > 0:
        base = float(avg_update_cadence_sec) * 0.5
    elif current_interval_sec is not None and current_interval_sec > 0:
        base = float(current_interval_sec)
    else:
        base = float(min_bound + max_bound) / 2.0

    # Hot sources (heat -> 1.0) poll up to 2x faster; cold sources stretch up to 1.5x.
    heat_multiplier = 1.5 - heat
    # High 304 Not Modified ratios stretch polling up to 2.0x to avoid wasted fetches.
    cache_multiplier = 1.0 + ratio_304
    # Bounded exponential backoff on consecutive failures.
    failure_multiplier = 2.0 ** min(max(0, int(consecutive_failures)), 4)

    safe_bandit = max(0.5, min(2.0, float(bandit_multiplier)))
    candidate = int(
        round(base * heat_multiplier * cache_multiplier * failure_multiplier * safe_bandit)
    )
    interval = max(min_bound, min(max_bound, candidate))

    cache_control = _lookup_header(headers, "cache-control")
    max_age = parse_cache_control_max_age(cache_control)
    if max_age is not None and max_age > 0:
        interval = max(interval, min(max_bound, max(min_bound, max_age)))

    retry_after_raw = _lookup_header(headers, "retry-after")
    retry_after = parse_retry_after(retry_after_raw, now=now)
    if retry_after is not None and retry_after > 0:
        # Retry-After is an explicit server backoff directive and may exceed max_interval_sec.
        interval = max(interval, retry_after)

    return interval
