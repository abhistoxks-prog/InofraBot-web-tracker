"""Tests for Milestone M4: CT subdomains, crawler traps, domain mapper, router, and frontier."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import uuid4

from core.models.domain import (
    ActivationState,
    Domain,
    DomainScope,
    MappingStatus,
    SeenItem,
    SourceStatus,
    Topic,
)
from core.ports.discovery import SitemapEntry
from core.ports.http import HttpResponse
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter


class FakeHttpClient:
    """Deterministic in-memory HttpClientPort fake for M4 unit tests."""

    def __init__(
        self,
        responses: dict[str, HttpResponse | Exception] | None = None,
    ) -> None:
        self.responses: dict[str, HttpResponse | Exception] = dict(responses or {})
        self.requests: list[tuple[str, str, float]] = []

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
        _ = (etag, last_modified, headers, json_body, raw_body, max_bytes)
        self.requests.append((method, url, timeout_sec))
        outcome = self.responses.get(url)
        if isinstance(outcome, Exception):
            raise outcome
        if outcome is not None:
            return outcome
        return HttpResponse(
            status_code=404,
            url=url,
            headers={"content-type": "text/plain"},
            body=b"Not Found",
        )

    async def stream_bytes(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        max_bytes: int = 52_428_800,
        timeout_sec: float = 30.0,
    ) -> AsyncIterator[bytes]:
        _ = (headers, max_bytes)
        resp = await self.request("GET", url, timeout_sec=timeout_sec)
        yield resp.body


# ---------------------------------------------------------------------------
# 1. Crawler Trap Protection (Review Focus #6)
# ---------------------------------------------------------------------------


def test_is_crawler_trap_blocks_traps_and_honors_patterns() -> None:
    from core.domain_mapping.traps import is_crawler_trap

    # Repeated path segments
    assert is_crawler_trap("https://tsmc.com/a/b/a/b", root_domain="tsmc.com") is True
    assert is_crawler_trap("https://tsmc.com/en/news/en/news/foo", root_domain="tsmc.com") is True
    assert is_crawler_trap("https://tsmc.com/loop/loop/loop", root_domain="tsmc.com") is True

    # Query param explosion
    assert (
        is_crawler_trap(
            "https://tsmc.com/search?a=1&b=2&c=3&d=4&e=5&f=6&g=7",
            root_domain="tsmc.com",
        )
        is True
    )
    assert (
        is_crawler_trap(
            "https://tsmc.com/filter?tag=a&tag=b&tag=c",
            root_domain="tsmc.com",
        )
        is True
    )

    # Binary extensions
    for ext in ("pdf", "zip", "png", "jpg", "mp4", "woff2"):
        assert (
            is_crawler_trap(f"https://tsmc.com/assets/file.{ext}", root_domain="tsmc.com")
            is True
        )

    # Login / cart / session traps
    for trap_url in (
        "https://tsmc.com/login",
        "https://tsmc.com/en/signin?next=/home",
        "https://tsmc.com/shop/cart",
        "https://tsmc.com/checkout/step1",
        "https://tsmc.com/news?sessionid=deadbeef",
        "https://tsmc.com/news?PHPSESSID=12345",
    ):
        assert is_crawler_trap(trap_url, root_domain="tsmc.com") is True

    # Off-domain URLs
    assert is_crawler_trap("https://evil.example.org/news", root_domain="tsmc.com") is True
    assert is_crawler_trap("mailto:alerts@tsmc.com", root_domain="tsmc.com") is True

    # Valid same-domain & subdomain URLs
    assert is_crawler_trap("https://pr.tsmc.com/english/news/2026", root_domain="tsmc.com") is False
    assert is_crawler_trap("https://tsmc.com/english/news?page=2", root_domain="tsmc.com") is False

    # allow_patterns and deny_patterns
    assert (
        is_crawler_trap(
            "https://tsmc.com/english/news/item-1",
            allow_patterns=[r"/english/news"],
            deny_patterns=[r"/internal"],
            root_domain="tsmc.com",
        )
        is False
    )
    assert (
        is_crawler_trap(
            "https://tsmc.com/other/page",
            allow_patterns=[r"/english/news"],
            deny_patterns=[],
            root_domain="tsmc.com",
        )
        is True
    )
    assert (
        is_crawler_trap(
            "https://tsmc.com/english/news/internal/memo",
            allow_patterns=[r"/english/news"],
            deny_patterns=[r"/internal"],
            root_domain="tsmc.com",
        )
        is True
    )


# ---------------------------------------------------------------------------
# 2. Best-Effort Certificate Transparency Adapter (crt.sh)
# ---------------------------------------------------------------------------


async def test_ct_subdomain_adapter_caches_and_circuit_breaks() -> None:
    from integrations.discovery.ct_subdomains import CTSubdomainAdapter

    queue = FakeQueueAdapter()
    crt_url = "https://crt.sh/?q=%25.tsmc.com&output=json"
    payload = [
        {"name_value": "*.pr.tsmc.com\ninvestor.tsmc.com", "common_name": "pr.tsmc.com"},
        {"name_value": "www.tsmc.com\nmalicious.other.com", "common_name": "www.tsmc.com"},
    ]
    http = FakeHttpClient(
        {
            crt_url: HttpResponse(
                status_code=200,
                url=crt_url,
                headers={"content-type": "application/json"},
                body=json.dumps(payload).encode("utf-8"),
            )
        }
    )
    adapter = CTSubdomainAdapter(http, queue, failure_threshold=2)

    subdomains = await adapter.discover_subdomains("tsmc.com")
    assert subdomains == ["investor.tsmc.com", "pr.tsmc.com", "www.tsmc.com"]
    assert len(http.requests) == 1
    assert http.requests[0][2] == 5.0  # 5s timeout enforced
    assert await queue.cache_get("inofra:ct_cache:tsmc.com") is not None

    # Second call served from 24h Redis cache
    cached_subdomains = await adapter.discover_subdomains("tsmc.com")
    assert cached_subdomains == subdomains
    assert len(http.requests) == 1

    # Timeout / error resilience + circuit breaker
    failing_http = FakeHttpClient(
        {"https://crt.sh/?q=%25.asml.com&output=json": TimeoutError("crt.sh timed out")}
    )
    failing_adapter = CTSubdomainAdapter(failing_http, queue, failure_threshold=2)

    assert await failing_adapter.discover_subdomains("asml.com") == []
    assert await failing_adapter.discover_subdomains("asml.com") == []
    assert len(failing_http.requests) == 2

    # Circuit is now open: third call returns [] immediately without hitting HTTP
    assert await failing_adapter.discover_subdomains("nvidia.com") == []
    assert len(failing_http.requests) == 2


# ---------------------------------------------------------------------------
# 3. SemanticDomainMapper (Singleflight, Map Once, Failure, Deep-Crawl Seed)
# ---------------------------------------------------------------------------


async def test_semantic_domain_mapper_maps_once_singleflight_and_seeds() -> None:
    from core.domain_mapping.mapper import SemanticDomainMapper

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()

    domain, _ = await storage.get_or_create_domain("tsmc.com")

    homepage_html = """
    <html>
      <head><title>TSMC Corporate</title></head>
      <body>
        <nav>
          <a href="/english/news">Press Releases</a>
          <a href="/english/investors">Investor Relations</a>
          <a href="/careers">Careers</a>
          <a href="/login">Employee Login</a>
        </nav>
        <footer>
          <a href="https://pr.tsmc.com/english/news">PR Subdomain</a>
          <a href="https://external.example.org/out">External</a>
        </footer>
      </body>
    </html>
    """
    sitemap_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://tsmc.com/english/news/n2-fab-milestone</loc></url>
      <url><loc>https://tsmc.com/english/news/arizona-expansion</loc></url>
      <url><loc>https://tsmc.com/english/investors/q4-earnings</loc></url>
      <url><loc>https://tsmc.com/careers/engineer-roles</loc></url>
      <url><loc>https://tsmc.com/assets/brochure.pdf</loc></url>
      <url><loc>https://otherdomain.com/stolen</loc></url>
    </urlset>
    """
    crt_url = "https://crt.sh/?q=%25.tsmc.com&output=json"
    http = FakeHttpClient(
        {
            "https://tsmc.com/": HttpResponse(
                status_code=200,
                url="https://tsmc.com/",
                headers={"content-type": "text/html"},
                body=homepage_html.encode("utf-8"),
            ),
            "https://tsmc.com/sitemap.xml": HttpResponse(
                status_code=200,
                url="https://tsmc.com/sitemap.xml",
                headers={"content-type": "application/xml"},
                body=sitemap_xml.encode("utf-8"),
            ),
            crt_url: TimeoutError("crt.sh down"),
        }
    )

    from integrations.discovery.ct_subdomains import CTSubdomainAdapter

    ct_adapter = CTSubdomainAdapter(http, queue)
    mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=http,
        embedder=embedder,
        vector_store=vector,
        ct_adapter=ct_adapter,
    )

    mapped = await mapper.map_domain_once(domain)
    assert mapped.mapping_status == MappingStatus.MAPPED
    assert mapped.last_mapped_at is not None
    assert "pr.tsmc.com" in mapped.discovered_subdomains

    sections_with_counts = await storage.list_domain_sections(
        domain.id, tenant_id=None, is_admin=True
    )
    sections = [sec for sec, _ in sections_with_counts]
    assert len(sections) >= 3
    assert all(sec.activation_state == ActivationState.DORMANT for sec in sections)
    assert all("/login" not in sec.parent_url and ".pdf" not in sec.parent_url for sec in sections)
    assert all("otherdomain.com" not in sec.parent_url for sec in sections)

    # Embedded into vector store once
    assert len(vector.section_vectors) == len(sections)

    # Singleflight lock test: if lock is already held, map_domain_once skips cleanly
    other_domain, _ = await storage.get_or_create_domain("locked.com")
    held_lease = queue.make_lease("lock:domain_map:locked.com", ttl_ms=30_000)
    assert await held_lease.acquire() is True
    skipped = await mapper.map_domain_once(other_domain)
    assert skipped.mapping_status == MappingStatus.UNMAPPED
    assert skipped.last_mapped_at is None
    await held_lease.release()

    # Failure transition: network failure leaves last_mapped_at=None and status=FAILED
    fail_domain, _ = await storage.get_or_create_domain("broken.com")
    failing_http = FakeHttpClient(
        {
            "https://broken.com/": ConnectionError("DNS failure"),
            "https://www.broken.com/": ConnectionError("DNS failure"),
            "https://broken.com/sitemap.xml": ConnectionError("DNS failure"),
            "https://broken.com/sitemap_index.xml": ConnectionError("DNS failure"),
            "https://broken.com/robots.txt": ConnectionError("DNS failure"),
        }
    )
    failing_mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=failing_http,
        embedder=embedder,
        vector_store=vector,
    )
    failed = await failing_mapper.map_domain_once(fail_domain)
    assert failed.mapping_status == MappingStatus.FAILED
    assert failed.last_mapped_at is None

    # No-sitemap / DEEP_CRAWL seeds crawl_frontier_pages
    deep_domain, _ = await storage.get_or_create_domain("nositemap.org")
    deep_domain = await storage.update_domain(
        deep_domain.model_copy(update={"scope": DomainScope.DEEP_CRAWL, "max_pages": 10})
    )
    deep_http = FakeHttpClient(
        {
            "https://nositemap.org/": HttpResponse(
                status_code=200,
                url="https://nositemap.org/",
                headers={"content-type": "text/html"},
                body=b'<html><body><nav><a href="/updates">Updates</a></nav>'
                b'<a href="/updates/post-1">Post 1</a></body></html>',
            )
        }
    )
    deep_mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=deep_http,
        embedder=embedder,
        vector_store=vector,
    )
    deep_mapped = await deep_mapper.map_domain_once(deep_domain)
    assert deep_mapped.mapping_status == MappingStatus.MAPPED
    seeded = [p for p in storage.frontier_pages.values() if p.domain_id == deep_domain.id]
    assert len(seeded) >= 2


# ---------------------------------------------------------------------------
# 4. DomainSectionRouter (Zero-Waste DORMANT <-> ACTIVE, Review Focus #6)
# ---------------------------------------------------------------------------


async def test_domain_section_router_zero_waste_activation_and_deactivation() -> None:
    from core.domain_mapping.mapper import SemanticDomainMapper
    from core.domain_mapping.section_router import DomainSectionRouter

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()

    domain, _ = await storage.get_or_create_domain("tsmc.com")
    homepage_html = """
    <html><body>
      <nav>
        <a href="/english/news">Semiconductor Press Releases News</a>
        <a href="/careers">Careers Hiring Jobs</a>
      </nav>
    </body></html>
    """
    sitemap_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://tsmc.com/english/news/wafer-fab-update</loc></url>
      <url><loc>https://tsmc.com/careers/software-recruiting</loc></url>
    </urlset>
    """
    http = FakeHttpClient(
        {
            "https://tsmc.com/": HttpResponse(
                status_code=200,
                url="https://tsmc.com/",
                headers={"content-type": "text/html"},
                body=homepage_html.encode("utf-8"),
            ),
            "https://tsmc.com/sitemap.xml": HttpResponse(
                status_code=200,
                url="https://tsmc.com/sitemap.xml",
                headers={"content-type": "application/xml"},
                body=sitemap_xml.encode("utf-8"),
            ),
        }
    )

    mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=http,
        embedder=embedder,
        vector_store=vector,
    )
    domain = await mapper.map_domain_once(domain)

    router = DomainSectionRouter(
        storage=storage,
        queue=queue,
        embedder=embedder,
        vector_store=vector,
        score_threshold=0.20,
    )

    now = datetime.now(UTC)
    topic1 = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=uuid4(),
            name="TSMC News",
            prompt="semiconductor wafer fab press releases news",
            keywords=["wafer", "news"],
            created_at=now,
        )
    )
    topic2 = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=uuid4(),
            name="Fab Releases",
            prompt="semiconductor press releases wafer",
            keywords=["press"],
            created_at=now,
        )
    )

    activated = await router.route_and_activate_topic(topic1, domain)
    assert len(activated) == 1
    news_sec = activated[0]
    assert "/english/news" in news_sec.parent_url
    assert news_sec.activation_state == ActivationState.ACTIVE

    # Careers section must remain DORMANT with zero sources and zero probe jobs
    section_rows = await storage.list_domain_sections(
        domain.id, tenant_id=None, is_admin=True
    )
    all_sections = [s for s, _ in section_rows]
    careers_sec = next(s for s in all_sections if "/careers" in s.parent_url)
    assert careers_sec.activation_state == ActivationState.DORMANT
    assert await storage.get_source_by_section_id(careers_sec.id) is None

    news_src = await storage.get_source_by_section_id(news_sec.id)
    assert news_src is not None
    assert news_src.status == SourceStatus.PROBING
    probe_msgs = queue.streams["inofra:probe_jobs"]
    assert len(probe_msgs) == 1
    assert probe_msgs[0].payload["job_type"] == "PROBE_SOURCE"
    assert probe_msgs[0].payload["source_id"] == str(news_src.id)

    # Topic 2 subscribes to the same section (2 active links now)
    await router.route_and_activate_topic(topic2, domain)
    assert await storage.count_active_links_for_source(news_src.id) == 2

    # Unsubscribing topic1 leaves 1 link -> surface stays active (NOT deactivated)
    t1_links = [
        lk for lk in await storage.list_topic_links(topic1.id) if lk.section_id == news_sec.id
    ]
    assert len(t1_links) == 1
    await storage.remove_topic_source_link(topic1.id, t1_links[0].id)
    deactivated_1 = await router.deactivate_unused_surfaces([news_src.id])
    assert deactivated_1 == []
    assert (await storage.get_source(news_src.id)).status != SourceStatus.DORMANT  # type: ignore[union-attr]

    # Unsubscribing topic2 leaves 0 links -> flips Source & DomainSection back to DORMANT
    t2_links = [
        lk for lk in await storage.list_topic_links(topic2.id) if lk.section_id == news_sec.id
    ]
    assert len(t2_links) == 1
    await storage.remove_topic_source_link(topic2.id, t2_links[0].id)
    deactivated_2 = await router.deactivate_unused_surfaces([news_src.id])
    assert deactivated_2 == [news_src.id]
    assert (await storage.get_source(news_src.id)).status == SourceStatus.DORMANT  # type: ignore[union-attr]
    assert storage.domain_sections[news_sec.id].activation_state == ActivationState.DORMANT


# ---------------------------------------------------------------------------
# 5. ChangeGraphFrontier.step & SitemapLastmodDiffTrigger (Review Focus #5)
# ---------------------------------------------------------------------------


async def test_change_graph_frontier_step_and_lastmod_diff_trigger() -> None:
    from core.domain_mapping.frontier import ChangeGraphFrontier, SitemapLastmodDiffTrigger

    now = datetime.now(UTC)
    domain = Domain(id=uuid4(), root_domain="tsmc.com", created_at=now)
    frontier = ChangeGraphFrontier()

    html_v1 = """
    <html><body>
      <p>TSMC N2 process node enters risk production in Q4.</p>
      <a href="/english/news/n2-update">N2 Update</a>
      <a href="/login">Login</a>
      <a href="/files/spec.pdf">PDF</a>
      <a href="/a/b/a/b">Trap</a>
      <a href="https://evil.com/phish">External</a>
    </body></html>
    """
    step1 = await frontier.step(domain, "https://tsmc.com/english/news", html_v1, None, None)
    assert step1.page_changed is False
    assert step1.diff_summary is None
    assert step1.new_linked_urls == ["https://tsmc.com/english/news/n2-update"]

    html_v2 = """
    <html><body>
      <p>TSMC N2 process node enters volume production in Q4 with 85% yield.</p>
      <a href="/english/news/n2-update">N2 Update</a>
      <a href="/english/news/a16-roadmap">A16 Roadmap</a>
    </body></html>
    """
    step2 = await frontier.step(
        domain,
        "https://tsmc.com/english/news",
        html_v2,
        step1.new_hash,
        step1.new_text_snapshot,
    )
    assert step2.page_changed is True
    assert step2.diff_summary is not None
    assert "-TSMC N2 process node enters risk production in Q4." in step2.diff_summary
    expected_added = "+TSMC N2 process node enters volume production in Q4 with 85% yield."
    assert expected_added in step2.diff_summary
    assert "https://tsmc.com/english/news/a16-roadmap" in step2.new_linked_urls
    assert step2.updated_heat_score > step1.updated_heat_score
    assert step2.next_check_sec < step1.next_check_sec

    # Unchanged re-check decays heat and increases interval
    step3 = await frontier.step(
        domain,
        "https://tsmc.com/english/news",
        html_v2,
        step2.new_hash,
        step2.new_text_snapshot,
        current_heat_score=step2.updated_heat_score,
    )
    assert step3.page_changed is False
    assert step3.diff_summary is None
    assert step3.updated_heat_score < step2.updated_heat_score
    assert step3.next_check_sec > step2.next_check_sec

    # SitemapLastmodDiffTrigger caps at MAX_LASTMOD_DIFFS_PER_POLL = 25
    storage = FakeStorageAdapter()
    source_id = uuid4()
    old_ts = now - timedelta(days=2)
    new_ts = now - timedelta(hours=1)

    seen_items: list[SeenItem] = []
    entries: list[SitemapEntry] = []
    for i in range(35):
        url = f"https://tsmc.com/english/news/item-{i}"
        seen_items.append(
            SeenItem(
                source_id=source_id,
                canonical_url=url,
                content_hash="a" * 64,
                last_lastmod_at=old_ts,
                first_seen_at=old_ts,
            )
        )
        entries.append(SitemapEntry(loc=url, lastmod=new_ts + timedelta(minutes=i)))

    # Add 2 unchanged items and 1 trap .pdf item
    unchanged_url = "https://tsmc.com/english/news/unchanged"
    seen_items.append(
        SeenItem(
            source_id=source_id,
            canonical_url=unchanged_url,
            content_hash="b" * 64,
            last_lastmod_at=old_ts,
            first_seen_at=old_ts,
        )
    )
    entries.append(SitemapEntry(loc=unchanged_url, lastmod=old_ts))
    entries.append(SitemapEntry(loc="https://tsmc.com/files/doc.pdf", lastmod=new_ts))

    await storage.bulk_insert_seen_items(source_id, seen_items)

    trigger = SitemapLastmodDiffTrigger(storage)
    enqueued_count = await trigger.enqueue_lastmod_diffs(domain, source_id, entries)
    assert enqueued_count == 25
    assert len(storage.frontier_pages) == 25
