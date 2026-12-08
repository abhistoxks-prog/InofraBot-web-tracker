"""Tests for Milestone M5: adaptive scheduling, Smart Peek, Poll #1 baselining, and dedup."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any
from uuid import uuid4

import pytest

from core.models.domain import (
    DetectionLayer,
    PeekStatus,
    Source,
    SourceStatus,
    TrackingMode,
)
from core.models.events import RawSighting
from core.models.probing import RawItem
from core.ports.http import HttpResponse
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter


class _FakeHttpClient:
    """Minimal HttpClientPort test double recording calls and returning scripted responses."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.responses: dict[str, HttpResponse | Exception] = {}

    async def request(
        self,
        method: str,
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
        self.calls.append(
            {
                "method": method,
                "url": url,
                "max_bytes": max_bytes,
                "timeout_sec": timeout_sec,
                "headers": headers,
            }
        )
        outcome = self.responses[url]
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def stream_bytes(self, url: str, **kwargs: Any):  # pragma: no cover
        yield b""


def _make_source(
    *,
    tracking_mode: TrackingMode = TrackingMode.FEED_DISCOVERY,
    baselined_at: datetime | None = None,
    emit_recent_hours: int = 0,
    active_method: DetectionLayer = DetectionLayer.L3_FEED,
    last_content_hash: str | None = None,
    last_text_snapshot: bytes | None = None,
    url: str = "https://news.example.com/feed.xml",
) -> Source:
    now = datetime.now(UTC)
    return Source(
        id=uuid4(),
        domain_id=uuid4(),
        section_id=uuid4(),
        name="Example Source",
        canonical_base_url=url,
        domain="example.com",
        tracking_mode=tracking_mode,
        active_method=active_method,
        status=SourceStatus.HEALTHY,
        baselined_at=baselined_at,
        emit_recent_hours=emit_recent_hours,
        last_content_hash=last_content_hash,
        last_text_snapshot=last_text_snapshot,
        created_at=now,
    )


# ---------------------------------------------------------------------------
# 1. Adaptive Rhythm Scheduler
# ---------------------------------------------------------------------------


def test_compute_next_poll_interval_adaptive_bounds_and_headers() -> None:
    from core.scheduling.rhythm import compute_next_poll_interval

    # Hot fast-updating source -> shorter interval, clamped at min_interval_sec
    fast = compute_next_poll_interval(
        avg_update_cadence_sec=120.0,
        heat_score=1.0,
        cache_304_ratio=0.0,
        min_interval_sec=60,
        max_interval_sec=3600,
    )
    assert fast == 60

    # Cold source with frequent 304s -> longer interval, clamped at max_interval_sec
    cold = compute_next_poll_interval(
        avg_update_cadence_sec=3000.0,
        heat_score=0.0,
        cache_304_ratio=0.95,
        min_interval_sec=60,
        max_interval_sec=3600,
    )
    assert cold == 3600

    # Moderate cadence scales cleanly with heat and 304 ratio
    warm = compute_next_poll_interval(
        avg_update_cadence_sec=600.0,
        heat_score=0.8,
        cache_304_ratio=0.0,
        min_interval_sec=60,
        max_interval_sec=3600,
    )
    stale = compute_next_poll_interval(
        avg_update_cadence_sec=600.0,
        heat_score=0.2,
        cache_304_ratio=0.8,
        min_interval_sec=60,
        max_interval_sec=3600,
    )
    assert 60 <= warm < stale <= 3600

    # Retry-After delta seconds (even exceeding max_interval_sec) must be honored
    retry_delta = compute_next_poll_interval(
        avg_update_cadence_sec=120.0,
        heat_score=1.0,
        min_interval_sec=60,
        max_interval_sec=3600,
        headers={"Retry-After": "5400"},
    )
    assert retry_delta == 5400

    # Retry-After HTTP-date
    now = datetime(2026, 12, 8, 12, 0, 0, tzinfo=UTC)
    target = now + timedelta(seconds=900)
    retry_date = compute_next_poll_interval(
        avg_update_cadence_sec=120.0,
        heat_score=1.0,
        min_interval_sec=60,
        max_interval_sec=3600,
        headers={"retry-after": format_datetime(target, usegmt=True)},
        now=now,
    )
    assert retry_date == 900

    # Cache-Control: max-age=...
    cache_ctrl = compute_next_poll_interval(
        avg_update_cadence_sec=120.0,
        heat_score=1.0,
        min_interval_sec=60,
        max_interval_sec=3600,
        headers={"Cache-Control": "public, max-age=1800, must-revalidate"},
    )
    assert cache_ctrl == 1800


# ---------------------------------------------------------------------------
# 2. Cryptic Title Detection & Smart Peek (Review Focus #7)
# ---------------------------------------------------------------------------


def test_is_cryptic_title_detects_teasing_and_allows_informative() -> None:
    from core.normalization.peek import is_cryptic_title

    # Cryptic / short / teasing
    assert is_cryptic_title("This changes everything", "") is True
    assert is_cryptic_title("Big news...", "") is True
    assert is_cryptic_title("Show HN: Inofra", "https://example.com") is True
    assert is_cryptic_title("Ask HN: Thoughts?", "") is True
    assert is_cryptic_title("Major update", "<a href='https://x.com'>Comments</a>") is True

    # Informative headline
    assert (
        is_cryptic_title(
            "TSMC reports 2nm N2 wafer yield breakthrough ahead of 2026 volume production",
            "",
        )
        is False
    )
    # Short title backed by informative snippet
    assert (
        is_cryptic_title(
            "Q4 Supply Update",
            (
                "Taiwan Semiconductor Manufacturing Company confirmed that 2nm gate-all-around "
                "nanosheet pilot yields in Hsinchu exceeded eighty percent this quarter."
            ),
        )
        is False
    )


async def test_smart_peek_service_caches_extracts_and_falls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.normalization.peek import SmartPeekService

    queue = FakeQueueAdapter()
    http = _FakeHttpClient()
    service = SmartPeekService(http_client=http, queue=queue)

    article_url = "https://blog.example.com/posts/tsmc-n2-yield"
    long_paragraphs = " ".join(
        [
            "Taiwan Semiconductor Manufacturing Company announced a major 2nm N2 process node "
            "breakthrough for high-performance computing and AI accelerators in Hsinchu."
        ]
        * 40
    )
    html_body = (
        f"<html><head><title>TSMC N2</title></head>"
        f"<body><article><h1>TSMC N2</h1><p>{long_paragraphs}</p></article></body></html>"
    ).encode()
    http.responses[article_url] = HttpResponse(
        status_code=200,
        url=article_url,
        headers={"Content-Type": "text/html; charset=utf-8"},
        body=html_body,
    )

    # Verify asyncio.to_thread is used for CPU-bound trafilatura extraction
    to_thread_calls = 0
    real_to_thread = asyncio.to_thread

    async def _tracked_to_thread(func: Any, /, *args: Any, **kwargs: Any) -> Any:
        nonlocal to_thread_calls
        to_thread_calls += 1
        return await real_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _tracked_to_thread)

    res1 = await service.peek(article_url)
    assert res1.status == PeekStatus.PEEKED
    assert res1.text is not None
    assert "2nm" in res1.text
    assert len(res1.text) == 2000
    assert to_thread_calls == 1
    assert len(http.calls) == 1
    assert http.calls[0]["max_bytes"] == 512_000
    assert http.calls[0]["timeout_sec"] == 5.0

    # Verify Redis cache key inofra:peek_cache:{sha256_url} populated
    url_hash = hashlib.sha256(article_url.encode("utf-8")).hexdigest()
    assert f"inofra:peek_cache:{url_hash}" in queue.cache

    # Second call hits Redis cache without HTTP call
    res2 = await service.peek(article_url)
    assert res2.status == PeekStatus.SKIPPED_CACHE
    assert res2.text == res1.text
    assert len(http.calls) == 1

    # Non-HTML content-type (application/pdf) -> FAILED_FALLBACK
    pdf_url = "https://sec.example.com/filing.pdf"
    http.responses[pdf_url] = HttpResponse(
        status_code=200,
        url=pdf_url,
        headers={"Content-Type": "application/pdf"},
        body=b"%PDF-1.7 binary payload",
    )
    pdf_res = await service.peek(pdf_url)
    assert pdf_res.status == PeekStatus.FAILED_FALLBACK
    assert pdf_res.text is None

    # 403 paywall -> FAILED_FALLBACK without looping
    paywall_url = "https://bloomberg.example.com/exclusive"
    http.responses[paywall_url] = HttpResponse(
        status_code=403,
        url=paywall_url,
        headers={"Content-Type": "text/html"},
        body=b"Forbidden",
    )
    paywall_res1 = await service.peek(paywall_url)
    paywall_res2 = await service.peek(paywall_url)
    assert paywall_res1.status == PeekStatus.FAILED_FALLBACK
    assert paywall_res2.status == PeekStatus.FAILED_FALLBACK
    assert sum(1 for c in http.calls if c["url"] == paywall_url) == 1

    # 401/404/500 -> FAILED_FALLBACK cleanly without looping
    for code in (401, 404, 500):
        err_url = f"https://err.example.com/{code}"
        http.responses[err_url] = HttpResponse(
            status_code=code,
            url=err_url,
            headers={"Content-Type": "text/html"},
            body=b"Error",
        )
        err_res = await service.peek(err_url)
        assert err_res.status == PeekStatus.FAILED_FALLBACK
        assert err_res.status_code == code
        assert err_res.text is None

    # Timeout -> FAILED_FALLBACK cleanly
    timeout_url = "https://slow.example.com/article"
    http.responses[timeout_url] = TimeoutError("5s timeout exceeded")
    timeout_res = await service.peek(timeout_url)
    assert timeout_res.status == PeekStatus.FAILED_FALLBACK
    assert timeout_res.text is None


# ---------------------------------------------------------------------------
# 3. PollerBaseliner: Poll #1 Cold-Start Baseline & L1 Push (Review Focus #4)
# ---------------------------------------------------------------------------


async def test_poller_baseliner_poll1_suppresses_1000_items_and_respects_emit_recent() -> None:
    from core.normalization.dedup import PollerBaseliner

    storage = FakeStorageAdapter()
    baseliner = PollerBaseliner(storage)

    # 1,000 historical items on Poll #1 -> 0 emitted alerts
    src = _make_source(tracking_mode=TrackingMode.FEED_DISCOVERY, baselined_at=None)
    await storage.create_or_get_source(src)

    now = datetime.now(UTC)
    items_1000 = [
        RawItem(
            canonical_url=f"https://news.example.com/item/{i}",
            raw_url=f"https://news.example.com/item/{i}",
            title=f"Historical item {i}",
            content_hash=hashlib.sha256(f"item-{i}".encode()).hexdigest(),
            published_at=now - timedelta(days=2),
        )
        for i in range(1000)
    ]

    poll1_sightings = await baseliner.apply_poll_batch(src, items_1000, now=now)
    assert poll1_sightings == []
    updated_src = await storage.get_source(src.id)
    assert updated_src is not None and updated_src.baselined_at is not None
    assert len(storage.seen_items) == 1000

    # Poll #2 with 1 new item -> emits ONLY the 1 new item
    new_item = RawItem(
        canonical_url="https://news.example.com/item/1000",
        raw_url="https://news.example.com/item/1000",
        title="Breaking TSMC N2 news",
        content_hash=hashlib.sha256(b"item-1000").hexdigest(),
        published_at=now + timedelta(minutes=1),
    )
    poll2_sightings = await baseliner.apply_poll_batch(
        updated_src, [items_1000[0], new_item], now=now + timedelta(minutes=1)
    )
    assert len(poll2_sightings) == 1
    assert poll2_sightings[0].canonical_url == "https://news.example.com/item/1000"

    # Poll #1 with emit_recent_hours=6: only dated items within 6h emit; undated never emit
    recent_src = _make_source(
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        baselined_at=None,
        emit_recent_hours=6,
        url="https://recent.example.com/feed.xml",
    )
    await storage.create_or_get_source(recent_src)
    recent_batch = [
        RawItem(
            canonical_url="https://recent.example.com/recent",
            raw_url="https://recent.example.com/recent",
            title="Recent 1h item",
            content_hash="a" * 64,
            published_at=now - timedelta(hours=1),
        ),
        RawItem(
            canonical_url="https://recent.example.com/old",
            raw_url="https://recent.example.com/old",
            title="Old 24h item",
            content_hash="b" * 64,
            published_at=now - timedelta(hours=24),
        ),
        RawItem(
            canonical_url="https://recent.example.com/undated",
            raw_url="https://recent.example.com/undated",
            title="Undated item",
            content_hash="c" * 64,
            published_at=None,
        ),
    ]
    recent_sightings = await baseliner.apply_poll_batch(recent_src, recent_batch, now=now)
    assert [s.canonical_url for s in recent_sightings] == ["https://recent.example.com/recent"]
    undated_seen = await storage.get_seen_item(recent_src.id, "https://recent.example.com/undated")
    assert undated_seen is not None


async def test_poller_baseliner_page_diff_and_l1_push_first_event() -> None:
    from core.normalization.dedup import PollerBaseliner

    storage = FakeStorageAdapter()
    baseliner = PollerBaseliner(storage)
    now = datetime.now(UTC)

    # PAGE_DIFF Poll #1 saves hash + text_snapshot and emits 0 alerts
    page_src = _make_source(
        tracking_mode=TrackingMode.PAGE_DIFF,
        baselined_at=None,
        active_method=DetectionLayer.L6_HTML_DIFF,
        url="https://status.example.com/",
    )
    await storage.create_or_get_source(page_src)
    h1 = hashlib.sha256(b"v1").hexdigest()
    item_v1 = RawItem(
        canonical_url="https://status.example.com/",
        raw_url="https://status.example.com/",
        title="Status Page",
        content_hash=h1,
        text_snapshot=b"Operational\n",
    )
    assert await baseliner.apply_poll_batch(page_src, [item_v1], now=now) == []
    saved = await storage.get_source(page_src.id)
    assert saved is not None
    assert saved.baselined_at is not None
    assert saved.last_content_hash == h1
    assert saved.last_text_snapshot == b"Operational\n"

    # Unchanged Poll #2 -> 0 alerts
    assert await baseliner.apply_poll_batch(saved, [item_v1], now=now + timedelta(minutes=5)) == []

    # Changed Poll #3 -> emits RawSighting with diff_summary and updates snapshot
    h2 = hashlib.sha256(b"v2").hexdigest()
    item_v2 = RawItem(
        canonical_url="https://status.example.com/",
        raw_url="https://status.example.com/",
        title="Status Page",
        content_hash=h2,
        text_snapshot=b"Degraded\n",
        diff_summary="-Operational\n+Degraded",
    )
    diff_sightings = await baseliner.apply_poll_batch(
        saved, [item_v2], now=now + timedelta(minutes=10)
    )
    assert len(diff_sightings) == 1
    assert diff_sightings[0].diff_summary == "-Operational\n+Degraded"
    saved_after = await storage.get_source(page_src.id)
    assert saved_after is not None and saved_after.last_content_hash == h2

    # L1 Push source initialized with baselined_at=now() delivers event #1 immediately
    l1_src = _make_source(
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        baselined_at=now,
        active_method=DetectionLayer.L1_WEBHOOK,
        url="https://hooks.example.com/ingest",
    )
    await storage.create_or_get_source(l1_src)
    l1_item = RawItem(
        canonical_url="https://news.example.com/l1-breaking",
        raw_url="https://news.example.com/l1-breaking",
        title="Immediate L1 push event",
        content_hash="d" * 64,
        published_at=now,
    )
    l1_sightings = await baseliner.apply_poll_batch(l1_src, [l1_item], now=now)
    assert len(l1_sightings) == 1
    assert l1_sightings[0].canonical_url == "https://news.example.com/l1-breaking"


# ---------------------------------------------------------------------------
# 4. CrossSourceDedupChecker
# ---------------------------------------------------------------------------


async def test_cross_source_dedup_suppresses_same_source_never_cross_source() -> None:
    from core.normalization.dedup import CrossSourceDedupChecker
    from core.normalization.peek import SmartPeekService

    queue = FakeQueueAdapter()
    http = _FakeHttpClient()
    peek_service = SmartPeekService(http_client=http, queue=queue)
    checker = CrossSourceDedupChecker(queue=queue)

    shared_url = "https://techblog.example.com/tsmc-2nm-launch"
    long_text = " ".join(["TSMC 2nm fab milestone announced with high volume ramp."] * 25)
    http.responses[shared_url] = HttpResponse(
        status_code=200,
        url=shared_url,
        headers={"Content-Type": "text/html"},
        body=f"<html><body><article><p>{long_text}</p></article></body></html>".encode(),
    )
    peek_res = await peek_service.peek(shared_url)
    assert peek_res.status == PeekStatus.PEEKED

    now = datetime.now(UTC)
    hn_source_id = uuid4()
    reuters_source_id = uuid4()

    s_hn_1 = RawSighting(
        sighting_id=uuid4(),
        source_id=hn_source_id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url=shared_url,
        raw_url=shared_url,
        title="Big news",
        content_hash="1" * 64,
        sighted_at=now,
    )
    s_hn_dup = s_hn_1.model_copy(update={"sighting_id": uuid4()})
    s_reuters = RawSighting(
        sighting_id=uuid4(),
        source_id=reuters_source_id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url=shared_url,
        raw_url=shared_url,
        title="Big news",
        content_hash="2" * 64,
        sighted_at=now,
    )

    is_unique_1, enriched_1 = await checker.check_sighting(s_hn_1)
    assert is_unique_1 is True
    assert enriched_1.peeked_text == peek_res.text
    assert enriched_1.peek_status == PeekStatus.SKIPPED_CACHE

    # Same source_id + same URL -> suppressed
    is_unique_dup, _ = await checker.check_sighting(s_hn_dup)
    assert is_unique_dup is False

    # Distinct source_id (Reuters) + same URL -> NEVER suppressed (preserves STORY_CORROBORATED)
    is_unique_reuters, enriched_reuters = await checker.check_sighting(s_reuters)
    assert is_unique_reuters is True
    assert enriched_reuters.peeked_text == peek_res.text
    assert enriched_reuters.peek_status == PeekStatus.SKIPPED_CACHE

    # PAGE_DIFF same source_id: same hash suppressed, new hash allowed
    page_source_id = uuid4()
    p1 = RawSighting(
        sighting_id=uuid4(),
        source_id=page_source_id,
        tracking_mode=TrackingMode.PAGE_DIFF,
        canonical_url="https://status.example.com/",
        raw_url="https://status.example.com/",
        title="Status",
        content_hash="aaa" + "0" * 61,
        sighted_at=now,
    )
    p1_dup = p1.model_copy(update={"sighting_id": uuid4()})
    p2_changed = p1.model_copy(update={"sighting_id": uuid4(), "content_hash": "bbb" + "0" * 61})

    assert (await checker.check_sighting(p1))[0] is True
    assert (await checker.check_sighting(p1_dup))[0] is False
    assert (await checker.check_sighting(p2_changed))[0] is True

    # deduplicate_batch keeps distinct sources while dropping same-source duplicates
    batch_src_a = uuid4()
    batch_src_b = uuid4()
    b1 = RawSighting(
        sighting_id=uuid4(),
        source_id=batch_src_a,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url="https://example.com/story-x",
        raw_url="https://example.com/story-x",
        title="Story X",
        content_hash="c" * 64,
        sighted_at=now,
    )
    b1_dup = b1.model_copy(update={"sighting_id": uuid4()})
    b2_other = b1.model_copy(update={"sighting_id": uuid4(), "source_id": batch_src_b})
    filtered = await checker.deduplicate_batch([b1, b1_dup, b2_other])
    assert [s.sighting_id for s in filtered] == [b1.sighting_id, b2_other.sighting_id]
