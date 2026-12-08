"""Tests for Milestone M3: 7-layer capability probe, L1-L7 adapters, and self-healing."""

from __future__ import annotations

import gzip
import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

from core.models.domain import (
    DetectionLayer,
    SelfHealAction,
    Source,
    SourceStatus,
    TrackingMode,
    TrackingModeHint,
)
from core.models.probing import ProbeAttempt, RawItem
from core.ports.http import HttpResponse, SniffedApiEndpoint


class MockHttpClient:
    """In-memory mock implementing HttpClientPort for L1-L6 unit tests."""

    def __init__(self) -> None:
        self.routes: dict[tuple[str, str], HttpResponse | list[HttpResponse]] = {}
        self.calls: list[tuple[str, str, dict[str, str] | None]] = []
        self.stream_chunks: dict[str, list[bytes]] = {}
        self.stream_calls: list[str] = []

    def add(
        self,
        url: str,
        *,
        method: str = "GET",
        status_code: int = 200,
        body: bytes | str = b"",
        headers: dict[str, str] | None = None,
        not_modified: bool = False,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> None:
        raw = body.encode("utf-8") if isinstance(body, str) else body
        resp = HttpResponse(
            status_code=status_code,
            url=url,
            headers=headers or {},
            body=raw,
            not_modified=not_modified,
            etag=etag,
            last_modified=last_modified,
        )
        key = (method.upper(), url)
        existing = self.routes.get(key)
        if existing is None:
            self.routes[key] = resp
        elif isinstance(existing, list):
            existing.append(resp)
        else:
            self.routes[key] = [existing, resp]

    def add_stream(self, url: str, chunks: list[bytes]) -> None:
        self.stream_chunks[url] = chunks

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
        self.calls.append((method.upper(), url, headers))
        key = (method.upper(), url)
        entry = self.routes.get(key)
        if isinstance(entry, list):
            resp = entry.pop(0) if len(entry) > 1 else entry[0]
            return resp
        if entry is not None:
            if etag and entry.etag and etag == entry.etag:
                return HttpResponse(
                    status_code=304,
                    url=url,
                    headers=entry.headers,
                    body=b"",
                    not_modified=True,
                    etag=entry.etag,
                    last_modified=entry.last_modified,
                )
            return entry
        return HttpResponse(status_code=404, url=url, headers={}, body=b"Not Found")

    async def stream_bytes(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        max_bytes: int = 52_428_800,
        timeout_sec: float = 30.0,
    ) -> AsyncIterator[bytes]:
        self.stream_calls.append(url)
        if url in self.stream_chunks:
            total = 0
            for chunk in self.stream_chunks[url]:
                total += len(chunk)
                if total > max_bytes:
                    raise ValueError(f"Exceeded max_bytes={max_bytes}")
                yield chunk
            return
        resp = await self.request("GET", url, headers=headers, max_bytes=max_bytes)
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code} for {url}")
        if resp.body:
            yield resp.body


class MockBrowser:
    """In-memory mock implementing BrowserPort for L5 and L7 tests."""

    def __init__(self) -> None:
        self.rendered_html: dict[str, str] = {}
        self.sniffed_apis: dict[str, list[SniffedApiEndpoint]] = {}
        self.render_calls: list[str] = []
        self.sniff_calls: list[str] = []

    async def render_html(self, url: str, *, timeout_sec: float = 20.0) -> str:
        self.render_calls.append(url)
        return self.rendered_html.get(url, "<html><body></body></html>")

    async def sniff_json_apis(
        self, url: str, *, timeout_sec: float = 20.0
    ) -> list[SniffedApiEndpoint]:
        self.sniff_calls.append(url)
        return self.sniffed_apis.get(url, [])


def _make_source(
    url: str,
    *,
    layer: DetectionLayer = DetectionLayer.L6_HTML_DIFF,
    tracking_mode: TrackingMode = TrackingMode.FEED_DISCOVERY,
    method_config: dict[str, Any] | None = None,
    last_content_hash: str | None = None,
    last_text_snapshot: bytes | None = None,
) -> Source:
    from core.normalization.url import canonicalize_url, registrable_domain

    canon = canonicalize_url(url)
    return Source(
        id=uuid4(),
        name="Test Source",
        canonical_base_url=canon,
        domain=registrable_domain(canon),
        tracking_mode=tracking_mode,
        active_method=layer,
        method_config=method_config or {},
        last_content_hash=last_content_hash,
        last_text_snapshot=last_text_snapshot,
        status=SourceStatus.HEALTHY,
        created_at=datetime.now(UTC),
    )


# ---------------------------------------------------------------------------
# 1. CapabilityProbeEngine & SelfHealingPolicy (core/probing/engine.py)
# ---------------------------------------------------------------------------


async def test_probe_engine_waterfall_and_page_diff_hint() -> None:
    from core.probing.engine import CapabilityProbeEngine

    class StubAdapter:
        def __init__(
            self,
            layer: DetectionLayer,
            *,
            succeed: bool,
            status_code: int = 200,
            mode: TrackingMode = TrackingMode.FEED_DISCOVERY,
        ) -> None:
            self.layer = layer
            self._succeed = succeed
            self._status_code = status_code
            self._mode = mode
            self.calls = 0

        async def probe(
            self,
            url: str,
            *,
            tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
            extra_context: dict[str, Any] | None = None,
        ) -> ProbeAttempt:
            self.calls += 1
            return ProbeAttempt(
                layer=self.layer,
                succeeded=self._succeed,
                latency_ms=5,
                status_code=self._status_code,
                reason="ok" if self._succeed else "nope",
                candidate_config={
                    "tracking_mode": self._mode.value,
                    "sample_items_count": 3,
                },
            )

        async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
            return [], {}

    l3 = StubAdapter(DetectionLayer.L3_FEED, succeed=True)
    l6 = StubAdapter(DetectionLayer.L6_HTML_DIFF, succeed=False, mode=TrackingMode.PAGE_DIFF)
    l7 = StubAdapter(DetectionLayer.L7_BROWSER, succeed=True, mode=TrackingMode.PAGE_DIFF)

    engine = CapabilityProbeEngine([l7, l3, l6])

    auto_res = await engine.probe(
        "https://example.com/news", tracking_mode_hint=TrackingModeHint.AUTO
    )
    assert auto_res.selected_layer == DetectionLayer.L3_FEED
    assert auto_res.tracking_mode == TrackingMode.FEED_DISCOVERY
    assert auto_res.status == SourceStatus.HEALTHY
    assert len(auto_res.attempts) == 1

    diff_res = await engine.probe(
        "https://example.com/pricing", tracking_mode_hint=TrackingModeHint.PAGE_DIFF
    )
    assert diff_res.selected_layer == DetectionLayer.L7_BROWSER
    assert diff_res.tracking_mode == TrackingMode.PAGE_DIFF
    assert [a.layer for a in diff_res.attempts] == [
        DetectionLayer.L6_HTML_DIFF,
        DetectionLayer.L7_BROWSER,
    ]

    # Terminal 403 -> RESTRICTED; Terminal 503 -> DEGRADED
    restricted_engine = CapabilityProbeEngine(
        [StubAdapter(DetectionLayer.L6_HTML_DIFF, succeed=False, status_code=403)]
    )
    restricted_res = await restricted_engine.probe("https://example.com/locked")
    assert restricted_res.selected_layer is None
    assert restricted_res.status == SourceStatus.RESTRICTED

    degraded_engine = CapabilityProbeEngine(
        [StubAdapter(DetectionLayer.L6_HTML_DIFF, succeed=False, status_code=503)]
    )
    degraded_res = await degraded_engine.probe("https://example.com/down")
    assert degraded_res.selected_layer is None
    assert degraded_res.status == SourceStatus.DEGRADED


def test_self_healing_policy_429_vs_403_captcha_and_parse_failures() -> None:
    from core.probing.engine import SelfHealingPolicy

    policy = SelfHealingPolicy(reprobe_threshold=3)

    # 401/403/451/CAPTCHA -> RESTRICTED
    assert policy.evaluate(status_code=401) == SelfHealAction.RESTRICTED
    assert policy.evaluate(status_code=403) == SelfHealAction.RESTRICTED
    assert policy.evaluate(status_code=451) == SelfHealAction.RESTRICTED
    assert (
        policy.evaluate(
            status_code=200,
            body_sample="<html><body>Please solve CAPTCHA via cf-chl-bypass</body></html>",
        )
        == SelfHealAction.RESTRICTED
    )

    # HTTP 429 -> RETRY_BACKOFF, NEVER RESTRICTED (even after many retries)
    assert (
        policy.evaluate(
            status_code=429,
            consecutive_failures=10,
            headers={"Retry-After": "90"},
        )
        == SelfHealAction.RETRY_BACKOFF
    )
    details = policy.evaluate_with_details(
        status_code=429,
        consecutive_failures=4,
        headers={"Retry-After": "90"},
    )
    assert details.action == SelfHealAction.RETRY_BACKOFF
    assert details.retry_after_sec == 90

    # 1-2 parse failures -> RETRY_BACKOFF; 3+ consecutive parse failures -> REPROBE
    assert (
        policy.evaluate(status_code=200, parse_failed=True, consecutive_failures=1)
        == SelfHealAction.RETRY_BACKOFF
    )
    assert (
        policy.evaluate(status_code=200, parse_failed=True, consecutive_failures=2)
        == SelfHealAction.RETRY_BACKOFF
    )
    assert (
        policy.evaluate(status_code=200, parse_failed=True, consecutive_failures=3)
        == SelfHealAction.REPROBE
    )
    assert policy.evaluate(status_code=200, consecutive_failures=0) == SelfHealAction.HEALTHY


# ---------------------------------------------------------------------------
# 2. L1 Push / WebSub / Stream Adapters
# ---------------------------------------------------------------------------


async def test_l1_websub_webhook_and_stream_detection() -> None:
    from integrations.source_adapters.l1_push import (
        L1StreamAdapter,
        L1WebhookAdapter,
        L1WebSubAdapter,
    )

    http = MockHttpClient()
    http.add(
        "https://blog.example.com/feed.xml",
        status_code=200,
        headers={
            "Link": '<https://pubsubhubbub.appspot.com/>; rel="hub", '
            '<https://blog.example.com/feed.xml>; rel="self"',
            "Content-Type": "application/atom+xml",
        },
        body="<feed></feed>",
    )
    http.add(
        "https://events.example.com/sse",
        method="HEAD",
        status_code=200,
        headers={"Content-Type": "text/event-stream"},
    )

    websub = L1WebSubAdapter(http)
    ws_attempt = await websub.probe("https://blog.example.com/feed.xml")
    assert ws_attempt.succeeded is True
    assert ws_attempt.layer == DetectionLayer.L1_WEBSUB
    assert ws_attempt.candidate_config["hub_url"] == "https://pubsubhubbub.appspot.com/"

    # HTML <link rel="hub"> detection
    http.add(
        "https://site.example.com/",
        status_code=200,
        headers={"Content-Type": "text/html"},
        body='<html><head><link rel="hub" href="https://hub.site.example.com/websub">'
        '<link rel="self" href="https://site.example.com/atom.xml"></head></html>',
    )
    html_ws_attempt = await websub.probe("https://site.example.com/")
    assert html_ws_attempt.succeeded is True
    assert html_ws_attempt.candidate_config["hub_url"] == "https://hub.site.example.com/websub"

    webhook = L1WebhookAdapter()
    assert (await webhook.probe("https://example.com")).succeeded is False
    assert (
        await webhook.probe("https://example.com", extra_context={"l1_mode": "WEBHOOK"})
    ).succeeded is True

    stream = L1StreamAdapter(http)
    wss_attempt = await stream.probe("wss://stream.example.com/v1/ticks")
    assert wss_attempt.succeeded is True
    assert wss_attempt.candidate_config["stream_type"] == "websocket"

    sse_attempt = await stream.probe("https://events.example.com/sse")
    assert sse_attempt.succeeded is True
    assert sse_attempt.candidate_config["stream_type"] == "sse"


# ---------------------------------------------------------------------------
# 3. L2 Curated Public APIs (HN, GitHub, Reddit, ArXiv, SEC EDGAR)
# ---------------------------------------------------------------------------


async def test_l2_curated_five_apis_and_sec_edgar_email_validation() -> None:
    from integrations.source_adapters.l2_apis import L2PublicApiAdapter

    http = MockHttpClient()

    # 1. Hacker News
    http.add(
        "https://hacker-news.firebaseio.com/v0/topstories.json",
        body=json.dumps([101, 102]),
    )
    http.add(
        "https://hacker-news.firebaseio.com/v0/item/101.json",
        body=json.dumps(
            {
                "id": 101,
                "title": "TSMC N2 yield breakthrough",
                "url": "https://semi.example.com/n2",
                "time": 1733600000,
                "score": 250,
            }
        ),
    )
    http.add(
        "https://hacker-news.firebaseio.com/v0/item/102.json",
        body=json.dumps(
            {
                "id": 102,
                "title": "Ask HN: Fab equipment lead times?",
                "text": "Curious about EUV lead times.",
                "time": 1733601000,
            }
        ),
    )

    # 2. GitHub Releases
    http.add(
        "https://api.github.com/repos/vercel/next.js/releases?per_page=20",
        body=json.dumps(
            [
                {
                    "id": 1,
                    "tag_name": "v15.1.0",
                    "name": "Next.js 15.1",
                    "html_url": "https://github.com/vercel/next.js/releases/tag/v15.1.0",
                    "body": "Faster turbopack builds.",
                    "published_at": "2026-12-01T12:00:00Z",
                }
            ]
        ),
    )

    # 3. Reddit JSON
    http.add(
        "https://www.reddit.com/r/MachineLearning/new.json?limit=25",
        body=json.dumps(
            {
                "data": {
                    "children": [
                        {
                            "data": {
                                "id": "abc123",
                                "title": "New ONNX quantization paper",
                                "url": "https://arxiv.org/abs/2612.00001",
                                "permalink": "/r/MachineLearning/comments/abc123/onnx/",
                                "selftext": "Benchmarks on edge CPUs.",
                                "created_utc": 1733600000,
                            }
                        }
                    ]
                }
            }
        ),
    )

    # 4. ArXiv Atom API
    arxiv_atom = """<?xml version="1.0" encoding="UTF-8"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <title>ArXiv Query</title>
      <entry>
        <id>http://arxiv.org/abs/2612.00042v1</id>
        <title>Sparse Attention Kernels for Edge Devices</title>
        <summary>We propose an efficient kernel.</summary>
        <published>2026-12-07T18:00:00Z</published>
        <link href="http://arxiv.org/abs/2612.00042v1" rel="alternate" type="text/html"/>
      </entry>
    </feed>"""
    arxiv_api = (
        "https://export.arxiv.org/api/query"
        "?search_query=cat:cs.AI&sortBy=submittedDate&sortOrder=descending&max_results=25"
    )
    http.add(
        arxiv_api,
        headers={"Content-Type": "application/atom+xml"},
        body=arxiv_atom,
    )

    # 5. SEC EDGAR JSON submissions
    sec_url = "https://data.sec.gov/submissions/CIK0001046179.json"
    http.add(
        sec_url,
        headers={"Content-Type": "application/json"},
        body=json.dumps(
            {
                "cik": "0001046179",
                "name": "TAIWAN SEMICONDUCTOR MANUFACTURING CO LTD",
                "filings": {
                    "recent": {
                        "accessionNumber": ["0001046179-26-000012"],
                        "filingDate": ["2026-12-05"],
                        "form": ["6-K"],
                        "primaryDocument": ["tsmc6k.htm"],
                        "primaryDocDescription": ["Monthly Revenue Report"],
                    }
                },
            }
        ),
    )

    # SEC EDGAR MUST refuse cleanly when INOFRA_CONTACT_EMAIL is unset/empty
    l2_no_email = L2PublicApiAdapter(http, contact_email="")
    sec_refused = await l2_no_email.probe("https://www.sec.gov/edgar/browse/?CIK=1046179")
    assert sec_refused.succeeded is False
    assert "INOFRA_CONTACT_EMAIL" in sec_refused.reason
    assert not any("sec.gov" in call[1] for call in http.calls)

    # With valid INOFRA_CONTACT_EMAIL, all 5 curated APIs succeed and include User-Agent mailto
    l2 = L2PublicApiAdapter(http, contact_email="ops@inofra.ai")

    hn_probe = await l2.probe("https://news.ycombinator.com")
    assert hn_probe.succeeded is True
    hn_items, _ = await l2.fetch_items(
        _make_source(
            "https://news.ycombinator.com",
            layer=DetectionLayer.L2_PUBLIC_API,
            method_config=hn_probe.candidate_config,
        )
    )
    assert len(hn_items) == 2
    assert hn_items[0].title == "TSMC N2 yield breakthrough"
    assert hn_items[1].canonical_url == "https://news.ycombinator.com/item?id=102"

    gh_probe = await l2.probe("https://github.com/vercel/next.js/releases")
    assert gh_probe.succeeded is True
    gh_items, _ = await l2.fetch_items(
        _make_source(
            "https://github.com/vercel/next.js/releases",
            layer=DetectionLayer.L2_PUBLIC_API,
            method_config=gh_probe.candidate_config,
        )
    )
    assert len(gh_items) == 1 and "Next.js 15.1" in gh_items[0].title

    rd_probe = await l2.probe("https://www.reddit.com/r/MachineLearning/new")
    assert rd_probe.succeeded is True
    rd_items, _ = await l2.fetch_items(
        _make_source(
            "https://www.reddit.com/r/MachineLearning/new",
            layer=DetectionLayer.L2_PUBLIC_API,
            method_config=rd_probe.candidate_config,
        )
    )
    assert len(rd_items) == 1 and rd_items[0].title == "New ONNX quantization paper"

    ax_probe = await l2.probe("https://arxiv.org/list/cs.AI/recent")
    assert ax_probe.succeeded is True
    ax_items, _ = await l2.fetch_items(
        _make_source(
            "https://arxiv.org/list/cs.AI/recent",
            layer=DetectionLayer.L2_PUBLIC_API,
            method_config=ax_probe.candidate_config,
        )
    )
    assert len(ax_items) == 1 and "Sparse Attention Kernels" in ax_items[0].title

    sec_probe = await l2.probe("https://www.sec.gov/edgar/browse/?CIK=1046179")
    assert sec_probe.succeeded is True
    sec_calls = [c for c in http.calls if "sec.gov" in c[1]]
    assert sec_calls and "mailto:ops@inofra.ai" in (sec_calls[0][2] or {}).get("User-Agent", "")
    sec_items, _ = await l2.fetch_items(
        _make_source(
            "https://www.sec.gov/edgar/browse/?CIK=1046179",
            layer=DetectionLayer.L2_PUBLIC_API,
            method_config=sec_probe.candidate_config,
        )
    )
    assert len(sec_items) == 1 and "6-K" in sec_items[0].title


# ---------------------------------------------------------------------------
# 4. L3 Feeds (RSS / Atom / JSON Feed Discovery + Parsing)
# ---------------------------------------------------------------------------


async def test_l3_feed_discovery_and_json_feed() -> None:
    from integrations.source_adapters.l3_feeds import L3FeedAdapter

    http = MockHttpClient()
    http.add(
        "https://news.example.com/",
        headers={"Content-Type": "text/html"},
        body=(
            '<html><head><link rel="alternate" '
            'type="application/rss+xml" href="/rss.xml"></head></html>'
        ),
    )
    http.add(
        "https://news.example.com/rss.xml",
        headers={"Content-Type": "application/rss+xml"},
        etag='"v1"',
        body="""<?xml version="1.0"?>
        <rss version="2.0"><channel><title>News</title>
        <item><title>Fab 21 Update</title>
        <link>https://news.example.com/fab-21?utm_source=rss</link>
        <description>Construction on track.</description>
        <pubDate>Mon, 07 Dec 2026 10:00:00 GMT</pubDate></item>
        </channel></rss>""",
    )
    http.add(
        "https://jsonblog.example.com/feed.json",
        headers={"Content-Type": "application/feed+json"},
        body=json.dumps(
            {
                "version": "https://jsonfeed.org/version/1.1",
                "title": "JSON Blog",
                "items": [
                    {
                        "id": "1",
                        "url": "https://jsonblog.example.com/posts/1",
                        "title": "JSON Feed Post",
                        "content_text": "Clean JSON feed body",
                        "date_published": "2026-12-08T08:00:00Z",
                    }
                ],
            }
        ),
    )

    l3 = L3FeedAdapter(http)
    probe = await l3.probe("https://news.example.com/")
    assert probe.succeeded is True
    assert probe.candidate_config["feed_url"] == "https://news.example.com/rss.xml"

    items, meta = await l3.fetch_items(
        _make_source(
            "https://news.example.com/",
            layer=DetectionLayer.L3_FEED,
            method_config=probe.candidate_config,
        )
    )
    assert len(items) == 1
    assert items[0].canonical_url == "https://news.example.com/fab-21"
    assert meta["etag"] == '"v1"'

    jf_probe = await l3.probe("https://jsonblog.example.com/feed.json")
    assert jf_probe.succeeded is True
    jf_items, _ = await l3.fetch_items(
        _make_source(
            "https://jsonblog.example.com/feed.json",
            layer=DetectionLayer.L3_FEED,
            method_config=jf_probe.candidate_config,
        )
    )
    assert len(jf_items) == 1 and jf_items[0].title == "JSON Feed Post"


# ---------------------------------------------------------------------------
# 5. L4 Streaming Gzip Sitemap + Same-Domain <loc> Guard + <lastmod> (RF #2)
# ---------------------------------------------------------------------------


async def test_l4_streaming_gzip_sitemap_caps_same_domain_and_lastmod() -> None:
    from core.ports.discovery import SitemapEntry
    from integrations.source_adapters.l4_sitemap import L4SitemapAdapter

    recent_dt = (datetime.now(UTC) - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    old_dt = (datetime.now(UTC) - timedelta(days=400)).strftime("%Y-%m-%dT%H:%M:%SZ")

    # Build a sitemapindex + gzipped child sitemap with off-domain & stale entries
    url_blocks = [
        f"<url><loc>https://tsmc.com/news/release-{i}</loc><lastmod>{recent_dt}</lastmod></url>"
        for i in range(15)
    ]
    url_blocks.insert(
        2,
        f"<url><loc>https://evil-attacker.com/phishing</loc><lastmod>{recent_dt}</lastmod></url>",
    )
    url_blocks.insert(
        4,
        f"<url><loc>https://tsmc.com/news/ancient-post</loc><lastmod>{old_dt}</lastmod></url>",
    )
    child_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        + "".join(url_blocks)
        + "</urlset>"
    ).encode("utf-8")
    child_gz = gzip.compress(child_xml)

    index_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<sitemap><loc>https://evil-child.com/sm.xml</loc></sitemap>"
        b"<sitemap><loc>https://tsmc.com/news-sitemap.xml.gz</loc></sitemap>"
        b"</sitemapindex>"
    )

    http = MockHttpClient()
    idx_url = "https://tsmc.com/sitemap_index.xml"
    child_url = "https://tsmc.com/news-sitemap.xml.gz"
    http.add_stream(idx_url, [index_xml])
    # Chunk gzipped child sitemap into tiny 64-byte chunks to verify streaming iterparse
    http.add_stream(child_url, [child_gz[i : i + 64] for i in range(0, len(child_gz), 64)])

    l4 = L4SitemapAdapter(http, max_entries=10, max_age_days=90)
    probe = await l4.probe(idx_url)
    assert probe.succeeded is True
    assert probe.layer == DetectionLayer.L4_SITEMAP

    source = _make_source(
        idx_url,
        layer=DetectionLayer.L4_SITEMAP,
        method_config=probe.candidate_config,
    )
    items, meta = await l4.fetch_items(source)
    assert idx_url in http.stream_calls
    assert child_url in http.stream_calls
    assert "https://evil-child.com/sm.xml" not in http.stream_calls

    urls = [item.canonical_url for item in items]
    # Off-domain <loc> MUST be dropped
    assert all("evil-attacker.com" not in u for u in urls)
    # Age cap drops 400-day-old entry
    assert "https://tsmc.com/news/ancient-post" not in urls
    # Entry cap bounds returned items to <= 10
    assert 1 <= len(items) <= 10
    assert all(isinstance(entry, SitemapEntry) for entry in meta["lastmod_entries"])
    assert meta["lastmod_entries"][0].lastmod is not None


# ---------------------------------------------------------------------------
# 6. L5 Hidden API Sniffer: Replay Verification, 401 Reject, Mutation Guard (RF #3)
# ---------------------------------------------------------------------------


async def test_l5_rejects_mutation_strips_auth_and_falls_through_on_401() -> None:
    from core.probing.engine import CapabilityProbeEngine
    from integrations.source_adapters.l5_hidden_api import L5HiddenApiAdapter
    from integrations.source_adapters.l6_html_diff import L6HtmlDiffAdapter

    page_url = "https://spa.example.com/news"
    http = MockHttpClient()
    browser = MockBrowser()

    # Sniffer sees: (1) GraphQL mutation, (2) non-read REST POST, (3) 401 auth-gated XHR
    browser.sniffed_apis[page_url] = [
        SniffedApiEndpoint(
            url="https://spa.example.com/graphql",
            method="POST",
            request_headers={"Cookie": "session=secret", "Content-Type": "application/json"},
            post_data=json.dumps({"query": "mutation { deletePost(id: 1) { ok } }"}),
            status_code=200,
            content_type="application/json",
            sample_body=b'{"data": {"deletePost": {"ok": true}}}',
        ),
        SniffedApiEndpoint(
            url="https://spa.example.com/api/track",
            method="POST",
            request_headers={"Authorization": "Bearer abc", "X-CSRF-Token": "xyz"},
            post_data=json.dumps({"event": "page_view"}),
            status_code=200,
            content_type="application/json",
            sample_body=b'{"ok": true}',
        ),
        SniffedApiEndpoint(
            url="https://spa.example.com/api/private-feed",
            method="GET",
            request_headers={
                "Cookie": "auth=123",
                "Authorization": "Bearer tok",
                "X-CSRF-Token": "csrf123",
                "Accept": "application/json",
            },
            status_code=200,
            content_type="application/json",
            sample_body=b'{"items": [{"title": "Secret", "url": "/1"}]}',
        ),
    ]
    # Plain-HTTP replay returns 401 for the private feed
    http.add(
        "https://spa.example.com/api/private-feed",
        status_code=401,
        headers={"Content-Type": "application/json"},
        body='{"error": "unauthorized"}',
    )
    # Public HTML fallback exists for L6
    http.add(
        page_url,
        status_code=200,
        headers={"Content-Type": "text/html"},
        body=(
            "<html><body>"
            '<article><a href="https://spa.example.com/news/story-1">'
            "Major Semiconductor Expansion Announced Today</a></article>"
            '<article><a href="https://spa.example.com/news/story-2">'
            "Quarterly Wafer Foundry Utilization Report</a></article>"
            "</body></html>"
        ),
    )

    l5 = L5HiddenApiAdapter(http, browser)
    l6 = L6HtmlDiffAdapter(http)
    engine = CapabilityProbeEngine([l5, l6])

    probe_res = await engine.probe(page_url)
    # Mutation and non-read POST were NEVER replayed
    assert not any(c[1].endswith("/graphql") for c in http.calls)
    assert not any(c[1].endswith("/api/track") for c in http.calls)
    # Replay of /api/private-feed MUST have stripped Cookie, Authorization, and X-CSRF-Token
    replay_calls = [c for c in http.calls if c[1].endswith("/api/private-feed")]
    assert len(replay_calls) == 1
    sent_headers = {k.lower(): v for k, v in (replay_calls[0][2] or {}).items()}
    assert "cookie" not in sent_headers
    assert "authorization" not in sent_headers
    assert "x-csrf-token" not in sent_headers

    # L5 failed cleanly, so waterfall fell through to L6
    assert probe_res.attempts[0].layer == DetectionLayer.L5_HIDDEN_API
    assert probe_res.attempts[0].succeeded is False
    assert probe_res.selected_layer == DetectionLayer.L6_HTML_DIFF

    # Verify non-JSON replay also fails L5 cleanly
    non_json_url = "https://html-api.example.com/feed"
    browser.sniffed_apis[non_json_url] = [
        SniffedApiEndpoint(
            url="https://html-api.example.com/api/items",
            method="GET",
            status_code=200,
            content_type="application/json",
        )
    ]
    http.add(
        "https://html-api.example.com/api/items",
        status_code=200,
        headers={"Content-Type": "text/html"},
        body="<html><body>Login required</body></html>",
    )
    assert (await l5.probe(non_json_url)).succeeded is False

    # Verify L5 succeeds on a public read-only GraphQL query
    public_url = "https://public.example.com/releases"
    browser.sniffed_apis[public_url] = [
        SniffedApiEndpoint(
            url="https://public.example.com/graphql",
            method="POST",
            request_headers={"Cookie": "sid=1", "Content-Type": "application/json"},
            post_data=json.dumps({"query": "query { posts { title url publishedAt } }"}),
            status_code=200,
            content_type="application/json",
            sample_body=b'{"data": {"posts": [{"title": "Chip Roadmap", "url": "/p/1"}]}}',
        )
    ]
    http.add(
        "https://public.example.com/graphql",
        method="POST",
        status_code=200,
        headers={"Content-Type": "application/json"},
        body=json.dumps(
            {
                "data": {
                    "posts": [
                        {
                            "title": "Chip Roadmap 2027",
                            "url": "https://public.example.com/p/1",
                            "publishedAt": "2026-12-08T00:00:00Z",
                        }
                    ]
                }
            }
        ),
    )
    ok_attempt = await l5.probe(public_url)
    assert ok_attempt.succeeded is True
    l5_items, _ = await l5.fetch_items(
        _make_source(
            public_url,
            layer=DetectionLayer.L5_HIDDEN_API,
            method_config=ok_attempt.candidate_config,
        )
    )
    assert len(l5_items) == 1 and l5_items[0].title == "Chip Roadmap 2027"


# ---------------------------------------------------------------------------
# 7. L6 JSON-LD + Link-Density Cards + PAGE_DIFF unified_diff & L7 Browser (RF #5)
# ---------------------------------------------------------------------------


async def test_l6_json_ld_page_diff_and_l7_browser_fallback() -> None:
    from core.probing.engine import CapabilityProbeEngine
    from integrations.source_adapters.l6_html_diff import L6HtmlDiffAdapter
    from integrations.source_adapters.l7_browser import L7BrowserAdapter

    http = MockHttpClient()
    browser = MockBrowser()

    # L6 JSON-LD extraction
    json_ld_url = "https://press.example.com/news"
    ld_payload = json.dumps(
        {
            "@context": "https://schema.org",
            "@type": "ItemList",
            "itemListElement": [
                {
                    "@type": "NewsArticle",
                    "headline": "N2 Fab Ramp Begins",
                    "url": "https://press.example.com/news/n2-ramp",
                    "datePublished": "2026-12-08T09:00:00Z",
                    "description": "Volume production update.",
                }
            ],
        }
    )
    http.add(
        json_ld_url,
        headers={"Content-Type": "text/html"},
        body=(
            f'<html><head><script type="application/ld+json">{ld_payload}</script>'
            "</head><body><h1>Newsroom</h1></body></html>"
        ),
    )
    l6 = L6HtmlDiffAdapter(http)
    ld_probe = await l6.probe(json_ld_url, tracking_mode_hint=TrackingModeHint.FEED_DISCOVERY)
    assert ld_probe.succeeded is True
    assert ld_probe.candidate_config["extraction_strategy"] == "json_ld"
    ld_items, _ = await l6.fetch_items(
        _make_source(
            json_ld_url,
            layer=DetectionLayer.L6_HTML_DIFF,
            method_config=ld_probe.candidate_config,
        )
    )
    assert len(ld_items) == 1 and ld_items[0].title == "N2 Fab Ramp Begins"

    # L6 PAGE_DIFF real line-level difflib.unified_diff against last_text_snapshot
    pricing_url = "https://vendor.example.com/pricing"
    http.add(
        pricing_url,
        headers={"Content-Type": "text/html"},
        body=(
            "<html><body><main><h1>Pricing</h1>"
            "<p>Starter: $29/mo</p><p>Enterprise: $199/mo</p>"
            "</main></body></html>"
        ),
    )
    src_v1 = _make_source(
        pricing_url,
        layer=DetectionLayer.L6_HTML_DIFF,
        tracking_mode=TrackingMode.PAGE_DIFF,
    )
    items_v1, meta_v1 = await l6.fetch_items(src_v1)
    assert len(items_v1) == 1
    assert items_v1[0].diff_summary is None
    assert meta_v1["last_text_snapshot"] is not None

    # Update page price from $29/mo -> $39/mo
    http.routes.pop(("GET", pricing_url), None)
    http.add(
        pricing_url,
        headers={"Content-Type": "text/html"},
        body=(
            "<html><body><main><h1>Pricing</h1>"
            "<p>Starter: $39/mo</p><p>Enterprise: $199/mo</p>"
            "</main></body></html>"
        ),
    )
    src_v2 = src_v1.model_copy(
        update={
            "last_content_hash": meta_v1["last_content_hash"],
            "last_text_snapshot": meta_v1["last_text_snapshot"],
        }
    )
    items_v2, _ = await l6.fetch_items(src_v2)
    assert len(items_v2) == 1
    assert items_v2[0].diff_summary is not None
    assert "-Starter: $29/mo" in items_v2[0].diff_summary
    assert "+Starter: $39/mo" in items_v2[0].diff_summary

    # L7 Browser fallback when L6 encounters JS-only SPA shell
    js_url = "https://js-app.example.com/updates"
    http.add(
        js_url,
        headers={"Content-Type": "text/html"},
        body='<html><body><div id="root"></div><script src="/bundle.js"></script></body></html>',
    )
    browser.rendered_html[js_url] = (
        "<html><body>"
        '<article><a href="https://js-app.example.com/updates/1">'
        "Client Rendered Semiconductor Update</a></article>"
        '<article><a href="https://js-app.example.com/updates/2">'
        "Client Rendered Packaging Milestone</a></article>"
        "</body></html>"
    )

    l7 = L7BrowserAdapter(browser)
    engine = CapabilityProbeEngine([l6, l7])
    js_res = await engine.probe(js_url)
    assert js_res.attempts[0].layer == DetectionLayer.L6_HTML_DIFF
    assert js_res.attempts[0].succeeded is False
    assert js_res.selected_layer == DetectionLayer.L7_BROWSER

    l7_items, _ = await l7.fetch_items(
        _make_source(
            js_url,
            layer=DetectionLayer.L7_BROWSER,
            method_config=js_res.method_config,
        )
    )
    assert len(l7_items) == 2

    # L7 PAGE_DIFF diff_summary
    spa_pricing = "https://js-app.example.com/pricing"
    browser.rendered_html[spa_pricing] = (
        "<html><body><main><p>Tier A: $10/mo</p></main></body></html>"
    )
    l7_diff_v1, l7_meta_v1 = await l7.fetch_items(
        _make_source(
            spa_pricing,
            layer=DetectionLayer.L7_BROWSER,
            tracking_mode=TrackingMode.PAGE_DIFF,
        )
    )
    assert l7_diff_v1[0].diff_summary is None
    browser.rendered_html[spa_pricing] = (
        "<html><body><main><p>Tier A: $15/mo</p></main></body></html>"
    )
    l7_diff_v2, _ = await l7.fetch_items(
        _make_source(
            spa_pricing,
            layer=DetectionLayer.L7_BROWSER,
            tracking_mode=TrackingMode.PAGE_DIFF,
            last_content_hash=l7_meta_v1["last_content_hash"],
            last_text_snapshot=l7_meta_v1["last_text_snapshot"],
        )
    )
    assert l7_diff_v2[0].diff_summary is not None
    assert "-Tier A: $10/mo" in l7_diff_v2[0].diff_summary
    assert "+Tier A: $15/mo" in l7_diff_v2[0].diff_summary


# ---------------------------------------------------------------------------
# 8. Registry wiring test
# ---------------------------------------------------------------------------


def test_build_default_probe_engine_wires_all_layers() -> None:
    from integrations.source_adapters.registry import build_default_probe_engine

    http = MockHttpClient()
    browser = MockBrowser()
    engine = build_default_probe_engine(
        http_client=http,
        browser=browser,
        contact_email="alerts@inofra.local",
    )
    for layer in DetectionLayer:
        assert engine.get_adapter(layer) is not None
