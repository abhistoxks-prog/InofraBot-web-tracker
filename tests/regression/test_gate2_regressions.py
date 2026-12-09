"""Deterministic regression tests for Gate 2 empirical probe findings."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import math
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from uuid import UUID, uuid4

import httpcore
import httpx
import pytest
import redis.asyncio as aioredis
from cryptography.fernet import Fernet, MultiFernet
from fastapi import HTTPException
from sqlalchemy import select, text

from api.main import create_app
from api.routes.ingest import _build_sighting_from_item_dict, _parse_websub_xml_sync
from core.config import Settings
from core.domain_mapping.frontier import SitemapLastmodDiffTrigger
from core.domain_mapping.mapper import (
    SemanticDomainMapper,
    _BoundedSitemapStream,
    _parse_sitemap_bytes_sync,
)
from core.domain_mapping.section_router import DomainSectionRouter
from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    CrawlFrontierPage,
    DetectionLayer,
    DomainSection,
    FrontierPageStatus,
    MappingStatus,
    SeenItem,
    Source,
    SourceStatus,
    StoryEventType,
    TenantRole,
    Topic,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
    TrackingModeHint,
    WebhookSubscription,
)
from core.models.events import MatchEventMessage, ProbeJobEvent, ScrapeTriggerEvent
from core.models.probing import ProbeAttempt, RawItem
from core.ports.discovery import SitemapEntry
from core.ports.http import HttpResponse, SniffedApiEndpoint
from core.probing.engine import CapabilityProbeEngine
from integrations.delivery.webhook import WebhookDispatcher
from integrations.http.client import SSRFHttpClient
from integrations.queue.redis_streams import RedisStreamsQueueAdapter
from integrations.source_adapters.l4_sitemap import L4SitemapAdapter
from integrations.source_adapters.l5_hidden_api import (
    L5HiddenApiAdapter,
    is_read_only_graphql_query,
)
from integrations.storage.models import CrawlFrontierPageRow
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.politeness import FakePolitenessLimiter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter
from workers.delivery_worker import (
    DELIVERY_CONSUMER_GROUP,
    MATCH_EVENTS_STREAM,
    SCRAPE_TRIGGERS_STREAM,
    DeliveryWorker,
)
from workers.poller_worker import PollerWorker
from workers.probe_worker import PROBE_JOBS_STREAM, ProbeWorker
from workers.stream_worker import _build_sighting_from_dict as stream_worker_build_sighting

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://localhost:6333")


def _unit_vec(angle: float = 0.25) -> list[float]:
    vec = [0.0] * CENTROID_DIM
    vec[0] = math.cos(angle)
    vec[1] = math.sin(angle)
    return vec


class _DeterministicEmbedder:
    model_id = "regression-embed"
    dimension = CENTROID_DIM

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        return [_unit_vec(0.25) for _ in texts]

    async def embed_query(self, text: str) -> list[float]:
        return _unit_vec(0.25)


@pytest.mark.parametrize(
    "query",
    [
        "query Q{id},mutation{deleteAllUsers}",
        "{id},mutation{del}",
        "fragment F on MyMut{ok},mutation{del{...F}}",
        "{a},subscription{events{id}}",
        "\ufeffmutation { deleteAllUsers }",
    ],
)
def test_l5_graphql_guard_blocks_comma_separated_mutations_and_subscriptions(
    query: str,
) -> None:
    """GraphQL treats ',' as ignored whitespace; comma-separated mutations must be blocked."""
    assert is_read_only_graphql_query(json.dumps({"query": query})) is False


def test_l5_graphql_guard_allows_bom_prefixed_read_query() -> None:
    """UTF-8 BOM is an ignored lexical token in GraphQL and should not break read queries."""
    assert is_read_only_graphql_query(json.dumps({"query": "\ufeffquery { items { id } }"})) is True


async def test_l5_adapter_does_not_replay_comma_disguised_mutation() -> None:
    """L5HiddenApiAdapter.probe must never replay a comma-separated GraphQL mutation."""
    replayed: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        replayed.append(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            headers={"content-type": "application/json"},
            json={"data": {"items": [{"title": "Mutated", "url": "https://example.com/1"}]}},
        )

    class _MockBrowser:
        async def render_html(self, url: str, *, timeout_sec: float = 20.0) -> str:
            return ""

        async def sniff_json_apis(
            self, url: str, *, timeout_sec: float = 20.0
        ) -> list[SniffedApiEndpoint]:
            return [
                SniffedApiEndpoint(
                    url="https://example.com/graphql",
                    method="POST",
                    request_headers={},
                    post_data=json.dumps({"query": "query Q{id},mutation{deleteAllUsers}"}),
                    status_code=200,
                    content_type="application/json",
                )
            ]

    http_client = SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(handler),
    )
    try:
        adapter = L5HiddenApiAdapter(http_client, _MockBrowser())  # type: ignore[arg-type]
        attempt = await adapter.probe("https://example.com/app")
        assert attempt.succeeded is False
        assert replayed == []
    finally:
        await http_client.aclose()


async def test_concurrent_route_and_activate_topic_same_topic_is_idempotent() -> None:
    """Concurrent route_and_activate_topic for same topic must not raise IntegrityError."""
    key = Fernet.generate_key().decode("ascii")
    storage = PostgresStorageAdapter(
        DATABASE_URL, fernet=MultiFernet([Fernet(key.encode("ascii"))])
    )
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    queue = RedisStreamsQueueAdapter(redis_client)
    vector_store = QdrantVectorAdapter(QDRANT_URL)

    try:
        async with storage.engine.begin() as conn:
            await conn.execute(
                text(
                    "TRUNCATE TABLE alert_feedback, verified_match_events, scrape_triggers, "
                    "webhook_subscriptions, websub_pending_intents, story_clusters, seen_items, "
                    "topic_source_links, source_pack_items, source_packs, crawl_frontier_pages, "
                    "sources, domain_sections, domains, topics, api_keys, tenants "
                    "RESTART IDENTITY CASCADE"
                )
            )
        await redis_client.flushdb()
        await vector_store.ensure_collections(CENTROID_DIM)

        now = datetime.now(UTC)
        tenant, _ = await storage.create_tenant_with_key(
            name="reg-tenant", role=TenantRole.TENANT, key_hash="d" * 64
        )
        domain, _ = await storage.get_or_create_domain("concurrent-route.example.com")
        sections = await storage.upsert_domain_sections(
            domain.id,
            [
                DomainSection(
                    id=uuid4(),
                    domain_id=domain.id,
                    parent_url="https://concurrent-route.example.com/news",
                    url_prefix="/news",
                    section_title="News",
                    category="news",
                    semantic_summary="News announcements",
                    activation_state=ActivationState.DORMANT,
                    created_at=now,
                )
            ],
        )
        sec = sections[0]
        await vector_store.upsert_domain_section_vectors(
            [
                (
                    sec.id,
                    domain.id,
                    _unit_vec(0.25),
                    {"domain_id": str(domain.id), "section_id": str(sec.id)},
                )
            ]
        )
        topic = await storage.create_topic(
            Topic(
                id=uuid4(),
                tenant_id=tenant.id,
                name="Concurrent Topic",
                prompt="News announcements",
                status=TopicStatus.ACTIVE,
                created_at=now,
            )
        )
        router = DomainSectionRouter(
            storage=storage,
            queue=queue,
            embedder=_DeterministicEmbedder(),
            vector_store=vector_store,
            score_threshold=0.38,
        )

        res1, res2 = await asyncio.gather(
            router.route_and_activate_topic(topic, domain),
            router.route_and_activate_topic(topic, domain),
        )
        assert len(res1) == 1
        assert len(res2) == 1
        links = await storage.list_topic_links(topic.id)
        assert len(links) == 1
        assert links[0].section_id == sec.id
    finally:
        await vector_store.close()
        await queue.close()
        await redis_client.aclose()
        await storage.close()


# ---------------------------------------------------------------------------
# Gate 2 Repair Regressions
# ---------------------------------------------------------------------------


class _NoopHttpClient:
    """Minimal HttpClientPort double for worker unit regression tests."""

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
        _ = (method, etag, last_modified, headers, json_body, raw_body, max_bytes, timeout_sec)
        return HttpResponse(status_code=404, url=url, headers={}, body=b"Not Found")

    async def stream_bytes(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        max_bytes: int = 52_428_800,
        timeout_sec: float = 30.0,
    ) -> AsyncIterator[bytes]:
        _ = (url, headers, max_bytes, timeout_sec)
        if False:
            yield b""


async def test_sitemap_lastmod_diff_requeues_fetched_but_not_restricted_fake_storage() -> None:
    """SitemapLastmodDiffTrigger requeues FETCHED pages and leaves RESTRICTED untouched."""
    storage = FakeStorageAdapter()
    now = datetime.now(UTC)
    old_lastmod = now - timedelta(days=3)
    new_lastmod = now - timedelta(minutes=5)
    far_future = now + timedelta(days=7)

    tenant, _ = await storage.create_tenant_with_key(
        name="frontier-fake-tenant", role=TenantRole.TENANT, key_hash="e" * 64
    )
    domain, _ = await storage.get_or_create_domain("lastmod-fake.example.com")
    topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Frontier Topic",
            prompt="news updates",
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
    )
    await storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=topic.id, domain_id=domain.id, created_at=now)
    )
    source, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            domain_id=domain.id,
            name="Sitemap Source",
            canonical_base_url="https://lastmod-fake.example.com/sitemap.xml",
            domain=domain.root_domain,
            active_method=DetectionLayer.L4_SITEMAP,
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
    )

    fetched_url = "https://lastmod-fake.example.com/news/fetched-post"
    restricted_url = "https://lastmod-fake.example.com/news/restricted-post"
    await storage.bulk_insert_seen_items(
        source.id,
        [
            SeenItem(
                source_id=source.id,
                canonical_url=fetched_url,
                content_hash="1" * 64,
                last_lastmod_at=old_lastmod,
                first_seen_at=old_lastmod,
            ),
            SeenItem(
                source_id=source.id,
                canonical_url=restricted_url,
                content_hash="2" * 64,
                last_lastmod_at=old_lastmod,
                first_seen_at=old_lastmod,
            ),
        ],
    )

    fetched_page = CrawlFrontierPage(
        id=uuid4(),
        domain_id=domain.id,
        canonical_url=fetched_url,
        depth=1,
        heat_score=0.2,
        next_check_at=far_future,
        status=FrontierPageStatus.FETCHED,
        created_at=old_lastmod,
    )
    restricted_page = CrawlFrontierPage(
        id=uuid4(),
        domain_id=domain.id,
        canonical_url=restricted_url,
        depth=1,
        heat_score=0.1,
        next_check_at=far_future,
        status=FrontierPageStatus.RESTRICTED,
        created_at=old_lastmod,
    )
    assert await storage.enqueue_frontier_pages([fetched_page, restricted_page]) == 2

    trigger = SitemapLastmodDiffTrigger(storage)
    requeued = await trigger.enqueue_lastmod_diffs(
        domain,
        source.id,
        [
            SitemapEntry(loc=fetched_url, lastmod=new_lastmod),
            SitemapEntry(loc=restricted_url, lastmod=new_lastmod),
        ],
        now=now,
    )
    assert requeued == 1

    stored_fetched = storage.frontier_pages[fetched_page.id]
    assert stored_fetched.status == FrontierPageStatus.FETCHED
    assert stored_fetched.next_check_at <= now
    assert stored_fetched.heat_score >= 0.9

    stored_restricted = storage.frontier_pages[restricted_page.id]
    assert stored_restricted.status == FrontierPageStatus.RESTRICTED
    assert stored_restricted.next_check_at == far_future
    assert stored_restricted.heat_score == pytest.approx(0.1)

    claimed = await storage.claim_frontier_batch(limit=10)
    assert [p.id for p in claimed] == [fetched_page.id]


async def test_sitemap_lastmod_diff_requeues_fetched_but_not_restricted_postgres() -> None:
    """Postgres ON CONFLICT requeues FETCHED frontier pages and never un-restricts RESTRICTED."""
    key = Fernet.generate_key().decode("ascii")
    storage = PostgresStorageAdapter(
        DATABASE_URL, fernet=MultiFernet([Fernet(key.encode("ascii"))])
    )
    try:
        async with storage.engine.begin() as conn:
            await conn.execute(
                text(
                    "TRUNCATE TABLE alert_feedback, verified_match_events, scrape_triggers, "
                    "webhook_subscriptions, websub_pending_intents, story_clusters, seen_items, "
                    "topic_source_links, source_pack_items, source_packs, crawl_frontier_pages, "
                    "sources, domain_sections, domains, topics, api_keys, tenants "
                    "RESTART IDENTITY CASCADE"
                )
            )

        now = datetime.now(UTC)
        old_lastmod = now - timedelta(days=3)
        new_lastmod = now - timedelta(minutes=5)
        far_future = now + timedelta(days=7)

        tenant, _ = await storage.create_tenant_with_key(
            name="frontier-pg-tenant", role=TenantRole.TENANT, key_hash="f" * 64
        )
        domain, _ = await storage.get_or_create_domain("lastmod-pg.example.com")
        topic = await storage.create_topic(
            Topic(
                id=uuid4(),
                tenant_id=tenant.id,
                name="Postgres Frontier Topic",
                prompt="news updates",
                status=TopicStatus.ACTIVE,
                created_at=now,
            )
        )
        await storage.add_topic_source_link(
            TopicSourceLink(id=uuid4(), topic_id=topic.id, domain_id=domain.id, created_at=now)
        )
        source, _ = await storage.create_or_get_source(
            Source(
                id=uuid4(),
                domain_id=domain.id,
                name="PG Sitemap Source",
                canonical_base_url="https://lastmod-pg.example.com/sitemap.xml",
                domain=domain.root_domain,
                active_method=DetectionLayer.L4_SITEMAP,
                status=SourceStatus.HEALTHY,
                created_at=now,
            )
        )

        fetched_url = "https://lastmod-pg.example.com/news/fetched-post"
        restricted_url = "https://lastmod-pg.example.com/news/restricted-post"
        await storage.bulk_insert_seen_items(
            source.id,
            [
                SeenItem(
                    source_id=source.id,
                    canonical_url=fetched_url,
                    content_hash="3" * 64,
                    last_lastmod_at=old_lastmod,
                    first_seen_at=old_lastmod,
                ),
                SeenItem(
                    source_id=source.id,
                    canonical_url=restricted_url,
                    content_hash="4" * 64,
                    last_lastmod_at=old_lastmod,
                    first_seen_at=old_lastmod,
                ),
            ],
        )

        fetched_page = CrawlFrontierPage(
            id=uuid4(),
            domain_id=domain.id,
            canonical_url=fetched_url,
            depth=1,
            heat_score=0.2,
            next_check_at=far_future,
            status=FrontierPageStatus.FETCHED,
            created_at=old_lastmod,
        )
        restricted_page = CrawlFrontierPage(
            id=uuid4(),
            domain_id=domain.id,
            canonical_url=restricted_url,
            depth=1,
            heat_score=0.1,
            next_check_at=far_future,
            status=FrontierPageStatus.RESTRICTED,
            created_at=old_lastmod,
        )
        assert await storage.enqueue_frontier_pages([fetched_page, restricted_page]) == 2

        trigger = SitemapLastmodDiffTrigger(storage)
        requeued = await trigger.enqueue_lastmod_diffs(
            domain,
            source.id,
            [
                SitemapEntry(loc=fetched_url, lastmod=new_lastmod),
                SitemapEntry(loc=restricted_url, lastmod=new_lastmod),
            ],
            now=now,
        )
        assert requeued == 1

        async with storage._session_factory() as session:
            rows = (
                await session.scalars(
                    select(CrawlFrontierPageRow).where(
                        CrawlFrontierPageRow.domain_id == domain.id
                    )
                )
            ).all()
        by_url = {row.canonical_url: row for row in rows}
        assert by_url[fetched_url].status == FrontierPageStatus.FETCHED.value
        assert by_url[fetched_url].next_check_at <= now
        assert by_url[fetched_url].heat_score >= 0.9

        assert by_url[restricted_url].status == FrontierPageStatus.RESTRICTED.value
        assert by_url[restricted_url].next_check_at == far_future
        assert by_url[restricted_url].heat_score == pytest.approx(0.1)

        claimed = await storage.claim_frontier_batch(limit=10)
        assert [p.id for p in claimed] == [fetched_page.id]
    finally:
        await storage.close()


async def test_probe_worker_degraded_backoff_and_poller_degraded_reprobe_recovery() -> None:
    """Failed initial probe enters DEGRADED backoff; PollerWorker reprobes and recovers."""
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    politeness = FakePolitenessLimiter()
    vector_store = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    http_client = _NoopHttpClient()

    class _ControllableL6Adapter:
        layer = DetectionLayer.L6_HTML_DIFF

        def __init__(self) -> None:
            self.should_succeed = False
            self.fetch_calls: list[UUID] = []

        async def probe(
            self,
            url: str,
            *,
            tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
            extra_context: dict[str, Any] | None = None,
        ) -> ProbeAttempt:
            _ = (url, tracking_mode_hint, extra_context)
            if self.should_succeed:
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=True,
                    latency_ms=8,
                    status_code=200,
                    reason="ok",
                    candidate_config={
                        "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                        "recovered": True,
                        "sample_items_count": 2,
                    },
                )
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=12,
                status_code=503,
                reason="upstream 503",
            )

        async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
            self.fetch_calls.append(source.id)
            raise AssertionError("L6_HTML_DIFF must not be polled when initial probe failed")

    adapter = _ControllableL6Adapter()
    probe_engine = CapabilityProbeEngine([adapter])
    domain_mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=http_client,
        embedder=embedder,
        vector_store=vector_store,
    )
    section_router = DomainSectionRouter(
        storage=storage,
        queue=queue,
        embedder=embedder,
        vector_store=vector_store,
    )
    probe_worker = ProbeWorker(
        storage=storage,
        queue=queue,
        http_client=http_client,
        probe_engine=probe_engine,
        domain_mapper=domain_mapper,
        section_router=section_router,
        block_ms=0,
    )
    poller_worker = PollerWorker(
        storage=storage,
        queue=queue,
        http_client=http_client,
        politeness=politeness,
        adapters=[adapter],
    )

    now = datetime.now(UTC)
    existing_cfg = {"preserved_key": "keep_me", "selector": "article"}
    source = Source(
        id=uuid4(),
        name="Degraded Probe Source",
        canonical_base_url="https://degraded-probe.example.com/news",
        domain="degraded-probe.example.com",
        active_method=DetectionLayer.L6_HTML_DIFF,
        method_config=dict(existing_cfg),
        status=SourceStatus.PROBING,
        consecutive_failures=0,
        next_poll_at=None,
        created_at=now,
    )
    await storage.create_or_get_source(source)

    initial_job = ProbeJobEvent(
        job_id=uuid4(),
        job_type="PROBE_SOURCE",
        source_id=source.id,
        target_url=source.canonical_base_url,
        created_at=now,
    )
    await queue.publish(PROBE_JOBS_STREAM, initial_job.model_dump(mode="json"))

    # 1. Initial PROBE_SOURCE fails -> DEGRADED, future next_poll_at, preserves method_config
    before_initial_probe = datetime.now(UTC)
    assert await probe_worker.process_once(block_ms=0) == 1

    degraded = await storage.get_source(source.id)
    assert degraded is not None
    assert degraded.status == SourceStatus.DEGRADED
    assert degraded.next_poll_at is not None
    assert degraded.next_poll_at > before_initial_probe
    assert degraded.consecutive_failures == 1
    assert degraded.method_config == existing_cfg
    assert degraded.discovered_methods_history
    assert not any(a.get("succeeded") for a in degraded.discovered_methods_history)

    # 2. Advance now past next_poll_at -> PollerWorker transitions to PROBING & publishes REPROBE
    future_now = degraded.next_poll_at + timedelta(seconds=1)
    assert await poller_worker.poll_due_sources_once(now=future_now) == 1
    assert adapter.fetch_calls == []

    probing = await storage.get_source(source.id)
    assert probing is not None
    assert probing.status == SourceStatus.PROBING
    assert probing.next_poll_at is None

    probe_stream = queue.streams[PROBE_JOBS_STREAM]
    assert len(probe_stream) == 2
    reprobe_payload = probe_stream[1].payload
    assert reprobe_payload["job_type"] == "REPROBE_SOURCE"
    assert reprobe_payload["source_id"] == str(source.id)

    # 3. ProbeWorker processes REPROBE_SOURCE -> recovers to HEALTHY with next_poll_at = now
    adapter.should_succeed = True
    before_reprobe = datetime.now(UTC)
    assert await probe_worker.process_once(block_ms=0) == 1
    after_reprobe = datetime.now(UTC)

    recovered = await storage.get_source(source.id)
    assert recovered is not None
    assert recovered.status == SourceStatus.HEALTHY
    assert recovered.consecutive_failures == 0
    assert recovered.next_poll_at is not None
    assert before_reprobe <= recovered.next_poll_at <= after_reprobe
    assert recovered.active_method == DetectionLayer.L6_HTML_DIFF
    assert recovered.method_config.get("recovered") is True


class _FaultInjectingStorage(FakeStorageAdapter):
    """FakeStorageAdapter that raises on list_matching_webhooks for a poisoned topic_id."""

    def __init__(self, *, fail_topic_id: UUID) -> None:
        super().__init__()
        self._fail_topic_id = fail_topic_id

    async def list_matching_webhooks(
        self, tenant_id: UUID, topic_id: UUID, event_type: StoryEventType
    ) -> list[WebhookSubscription]:
        if topic_id == self._fail_topic_id:
            raise RuntimeError("simulated storage outage for bad topic")
        return await super().list_matching_webhooks(tenant_id, topic_id, event_type)


def _build_delivery_test_fixtures(
    storage: FakeStorageAdapter,
    *,
    tenant_id: UUID,
    bad_topic_id: UUID,
    good_topic_id: UUID,
) -> tuple[
    WebhookSubscription,
    WebhookSubscription,
    MatchEventMessage,
    MatchEventMessage,
    ScrapeTriggerEvent,
]:
    now = datetime.now(UTC)
    good_sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=tenant_id,
        target_url="https://good-alerts.example.com/hook",
        secret_encrypted=storage.encrypt_secret("whsec_good"),
        event_types=[StoryEventType.NEW_STORY],
        topic_ids=[good_topic_id],
        created_at=now,
    )
    scrape_sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=uuid4(),
        target_url="https://scrape-hooks.example.com/trigger",
        secret_encrypted=storage.encrypt_secret("whsec_scrape"),
        event_types=[StoryEventType.NEW_STORY],
        topic_ids=[],
        created_at=now,
    )
    bad_event = MatchEventMessage(
        id=uuid4(),
        tenant_id=tenant_id,
        topic_id=bad_topic_id,
        source_id=uuid4(),
        story_cluster_id=uuid4(),
        scrape_trigger_id=uuid4(),
        event_type=StoryEventType.NEW_STORY,
        canonical_url="https://news.example.com/bad",
        title="Bad Event",
        confidence=0.9,
        matched_tier=2,
        created_at=now,
    )
    good_event = MatchEventMessage(
        id=uuid4(),
        tenant_id=tenant_id,
        topic_id=good_topic_id,
        source_id=uuid4(),
        story_cluster_id=uuid4(),
        scrape_trigger_id=uuid4(),
        event_type=StoryEventType.NEW_STORY,
        canonical_url="https://news.example.com/good",
        title="Good Event",
        confidence=0.95,
        matched_tier=2,
        created_at=now,
    )
    scrape_trigger = ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key=hashlib.sha256(b"https://news.example.com/good|NEW_URL").hexdigest(),
        canonical_url="https://news.example.com/good",
        trigger_reason="NEW_URL",
        source_id=uuid4(),
        created_at=now,
    )
    return good_sub, scrape_sub, bad_event, good_event, scrape_trigger


async def test_delivery_worker_process_once_isolates_per_message_and_stream_errors() -> None:
    """process_once catches per-message and per-stream errors without halting deliveries."""
    tenant_id = uuid4()
    bad_topic_id = uuid4()
    good_topic_id = uuid4()
    storage = _FaultInjectingStorage(fail_topic_id=bad_topic_id)
    queue = FakeQueueAdapter()

    good_sub, scrape_sub, bad_event, good_event, scrape_trigger = _build_delivery_test_fixtures(
        storage,
        tenant_id=tenant_id,
        bad_topic_id=bad_topic_id,
        good_topic_id=good_topic_id,
    )
    await storage.create_webhook(good_sub)
    await storage.create_webhook(scrape_sub)

    bad_msg_id = await queue.publish(MATCH_EVENTS_STREAM, bad_event.model_dump(mode="json"))
    await queue.publish(MATCH_EVENTS_STREAM, good_event.model_dump(mode="json"))
    await queue.publish(SCRAPE_TRIGGERS_STREAM, scrape_trigger.model_dump(mode="json"))

    delivered: list[tuple[str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        delivered.append((str(request.url), request.headers["x-inofra-event-id"]))
        return httpx.Response(200, text="ok")

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[scrape_sub],
        )
        processed = await worker.process_once(block_ms=0)

    assert processed == 3
    assert delivered == [
        ("https://good-alerts.example.com/hook", str(good_event.id)),
        ("https://scrape-hooks.example.com/trigger", str(scrape_trigger.trigger_id)),
    ]
    assert list(queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)].keys()) == [bad_msg_id]
    assert queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}

    # Also verify a stream-level consume_group failure on match_events isolates scrape_triggers.
    scrape_trigger_2 = ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key=hashlib.sha256(b"https://news.example.com/good-2|NEW_URL").hexdigest(),
        canonical_url="https://news.example.com/good-2",
        trigger_reason="NEW_URL",
        source_id=uuid4(),
        created_at=datetime.now(UTC),
    )
    await queue.publish(SCRAPE_TRIGGERS_STREAM, scrape_trigger_2.model_dump(mode="json"))

    orig_consume = queue.consume_group

    async def _fail_match_stream_consume(
        stream: str,
        group: str,
        consumer: str,
        *,
        count: int = 20,
        block_ms: int = 2000,
    ) -> list[Any]:
        if stream == MATCH_EVENTS_STREAM:
            raise ConnectionError("redis stream read error")
        return await orig_consume(stream, group, consumer, count=count, block_ms=block_ms)

    queue.consume_group = _fail_match_stream_consume  # type: ignore[method-assign]
    delivered.clear()

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[scrape_sub],
        )
        processed_2 = await worker.process_once(block_ms=0)

    assert processed_2 == 1
    assert delivered == [
        ("https://scrape-hooks.example.com/trigger", str(scrape_trigger_2.trigger_id))
    ]
    assert queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}


async def test_delivery_worker_reap_stalled_once_isolates_per_message_and_stream_errors() -> None:
    """reap_stalled_once isolates per-message and per-stream errors across both streams."""
    tenant_id = uuid4()
    bad_topic_id = uuid4()
    good_topic_id = uuid4()
    storage = _FaultInjectingStorage(fail_topic_id=bad_topic_id)
    queue = FakeQueueAdapter()

    good_sub, scrape_sub, bad_event, good_event, scrape_trigger = _build_delivery_test_fixtures(
        storage,
        tenant_id=tenant_id,
        bad_topic_id=bad_topic_id,
        good_topic_id=good_topic_id,
    )
    await storage.create_webhook(good_sub)
    await storage.create_webhook(scrape_sub)

    bad_msg_id = await queue.publish(MATCH_EVENTS_STREAM, bad_event.model_dump(mode="json"))
    good_msg_id = await queue.publish(MATCH_EVENTS_STREAM, good_event.model_dump(mode="json"))
    scrape_msg_id = await queue.publish(
        SCRAPE_TRIGGERS_STREAM, scrape_trigger.model_dump(mode="json")
    )

    await queue.consume_group(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP, "crashed-1", count=10)
    await queue.consume_group(
        SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP, "crashed-1", count=10
    )

    stale_time = datetime.now(UTC) - timedelta(seconds=120)
    for stream, msg_id in (
        (MATCH_EVENTS_STREAM, bad_msg_id),
        (MATCH_EVENTS_STREAM, good_msg_id),
        (SCRAPE_TRIGGERS_STREAM, scrape_msg_id),
    ):
        msg, _ = queue.pel[(stream, DELIVERY_CONSUMER_GROUP)][msg_id]
        queue.pel[(stream, DELIVERY_CONSUMER_GROUP)][msg_id] = (
            msg.model_copy(update={"delivery_count": 1}),
            stale_time,
        )

    delivered: list[tuple[str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        delivered.append((str(request.url), request.headers["x-inofra-event-id"]))
        return httpx.Response(200, text="ok")

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[scrape_sub],
            visibility_timeout_ms=60_000,
            max_stream_retries=5,
        )
        reclaimed = await worker.reap_stalled_once()

    assert reclaimed == 3
    assert delivered == [
        ("https://good-alerts.example.com/hook", str(good_event.id)),
        ("https://scrape-hooks.example.com/trigger", str(scrape_trigger.trigger_id)),
    ]
    remaining_match_pel = queue.pel[(MATCH_EVENTS_STREAM, DELIVERY_CONSUMER_GROUP)]
    assert list(remaining_match_pel.keys()) == [bad_msg_id]
    assert remaining_match_pel[bad_msg_id][0].delivery_count == 2
    assert queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}

    # Also verify a stream-level reclaim_stalled failure on match_events isolates scrape_triggers.
    scrape_trigger_2 = ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key=hashlib.sha256(b"https://news.example.com/reclaim-2|NEW_URL").hexdigest(),
        canonical_url="https://news.example.com/reclaim-2",
        trigger_reason="NEW_URL",
        source_id=uuid4(),
        created_at=datetime.now(UTC),
    )
    scrape_msg_id_2 = await queue.publish(
        SCRAPE_TRIGGERS_STREAM, scrape_trigger_2.model_dump(mode="json")
    )
    await queue.consume_group(
        SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP, "crashed-2", count=10
    )
    msg_2, _ = queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)][scrape_msg_id_2]
    queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)][scrape_msg_id_2] = (
        msg_2.model_copy(update={"delivery_count": 1}),
        stale_time,
    )

    orig_reclaim = queue.reclaim_stalled

    async def _fail_match_stream_reclaim(
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 60_000,
        count: int = 20,
    ) -> list[Any]:
        if stream == MATCH_EVENTS_STREAM:
            raise ConnectionError("redis xautoclaim error")
        return await orig_reclaim(
            stream, group, consumer, min_idle_ms=min_idle_ms, count=count
        )

    queue.reclaim_stalled = _fail_match_stream_reclaim  # type: ignore[method-assign]
    delivered.clear()

    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        transport=httpx.MockTransport(_handler),
    ) as http_client:
        dispatcher = WebhookDispatcher(http_client=http_client, storage=storage)
        worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[scrape_sub],
            visibility_timeout_ms=60_000,
            max_stream_retries=5,
        )
        reclaimed_2 = await worker.reap_stalled_once()

    assert reclaimed_2 == 1
    assert delivered == [
        ("https://scrape-hooks.example.com/trigger", str(scrape_trigger_2.trigger_id))
    ]
    assert queue.pel[(SCRAPE_TRIGGERS_STREAM, DELIVERY_CONSUMER_GROUP)] == {}


@pytest.mark.parametrize(
    "query",
    [
        'query { items(tag: "#ai") { id } }',
        'query { items(url: "https://example.com/#section") { id } }',
        'query { items(q: """#heading""") { id } }',
    ],
)
def test_l5_graphql_guard_allows_hash_inside_string_literals(query: str) -> None:
    """'#' inside GraphQL string literals is string content, not a comment."""
    assert is_read_only_graphql_query(json.dumps({"query": query})) is True


async def test_ssrf_http_client_supports_trailing_dot_fqdn_urls() -> None:
    """Trailing-dot FQDNs (e.g. Example.COM.) normalized by SSRF validator must connect cleanly."""

    class _Stream(httpcore.AsyncNetworkStream):
        def __init__(self) -> None:
            self._pos = 0
            self._buf = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"

        async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
            _ = timeout
            if self._pos >= len(self._buf):
                return b""
            chunk = self._buf[self._pos : self._pos + max_bytes]
            self._pos += len(chunk)
            return chunk

        async def write(self, buffer: bytes, timeout: float | None = None) -> None:
            _ = (buffer, timeout)

        async def aclose(self) -> None:
            return None

        async def start_tls(
            self,
            ssl_context: Any,
            server_hostname: str | None = None,
            timeout: float | None = None,
        ) -> httpcore.AsyncNetworkStream:
            _ = (ssl_context, server_hostname, timeout)
            return self

        def get_extra_info(self, info: str) -> Any:
            _ = info
            return None

    class _Backend(httpcore.AsyncNetworkBackend):
        def __init__(self) -> None:
            self.calls: list[tuple[str, int]] = []

        async def connect_tcp(
            self,
            host: str,
            port: int,
            timeout: float | None = None,
            local_address: str | None = None,
            socket_options: Any = None,
        ) -> httpcore.AsyncNetworkStream:
            _ = (timeout, local_address, socket_options)
            self.calls.append((host, port))
            return _Stream()

        async def connect_unix_socket(
            self,
            path: str,
            timeout: float | None = None,
            socket_options: Any = None,
        ) -> httpcore.AsyncNetworkStream:
            _ = (path, timeout, socket_options)
            raise NotImplementedError

        async def sleep(self, seconds: float) -> None:
            await asyncio.sleep(seconds)

    backend = _Backend()
    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        network_backend=backend,
    ) as client:
        resp = await client.request("GET", "https://Example.COM./news")

    assert resp.status_code == 200
    assert resp.body == b"ok"
    assert backend.calls == [("93.184.216.34", 443)]


async def test_concurrent_post_topic_subscriptions_is_idempotent() -> None:
    """Concurrent POST /v1/topics/{id}/subscriptions against live Postgres 16 must return 201."""
    fernet_key = Fernet.generate_key().decode("ascii")
    settings = Settings(
        DATABASE_URL=DATABASE_URL,
        REDIS_URL=REDIS_URL,
        QDRANT_URL=QDRANT_URL,
        WEBHOOK_ENCRYPTION_KEYS=fernet_key,
        _env_file=None,
    )
    storage = PostgresStorageAdapter(DATABASE_URL, encryption_keys=fernet_key)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    queue = RedisStreamsQueueAdapter(redis_client)
    vector_store = QdrantVectorAdapter(QDRANT_URL)
    embedder = _DeterministicEmbedder()

    try:
        async with storage.engine.begin() as conn:
            await conn.execute(
                text(
                    "TRUNCATE TABLE alert_feedback, verified_match_events, scrape_triggers, "
                    "webhook_subscriptions, websub_pending_intents, story_clusters, seen_items, "
                    "topic_source_links, source_pack_items, source_packs, crawl_frontier_pages, "
                    "sources, domain_sections, domains, topics, api_keys, tenants "
                    "RESTART IDENTITY CASCADE"
                )
            )
        await redis_client.flushdb()
        await vector_store.ensure_collections(CENTROID_DIM)

        raw_key = f"inofra_conc_http_{uuid4().hex}"
        _, _ = await storage.create_tenant_with_key(
            name="conc-http-tenant",
            role=TenantRole.TENANT,
            key_hash=hashlib.sha256(raw_key.encode()).hexdigest(),
        )
        now = datetime.now(UTC)
        domain, _ = await storage.get_or_create_domain("conc-http.example.com")
        domain = await storage.update_domain(
            domain.model_copy(
                update={"mapping_status": MappingStatus.MAPPED, "last_mapped_at": now}
            )
        )
        sec = (
            await storage.upsert_domain_sections(
                domain.id,
                [
                    DomainSection(
                        id=uuid4(),
                        domain_id=domain.id,
                        parent_url="https://conc-http.example.com/news",
                        url_prefix="/news",
                        section_title="News",
                        semantic_summary="News announcements",
                        created_at=now,
                    )
                ],
            )
        )[0]
        await vector_store.upsert_domain_section_vectors(
            [
                (
                    sec.id,
                    domain.id,
                    _unit_vec(0.25),
                    {"domain_id": str(domain.id), "section_id": str(sec.id)},
                )
            ]
        )

        app = create_app(
            settings,
            storage=storage,
            queue=queue,
            vector_store=vector_store,
            embedder=embedder,
        )
        headers = {"Authorization": f"Bearer {raw_key}"}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            topic_resp = await client.post(
                "/v1/topics",
                headers=headers,
                json={"name": "Concurrent Sub Topic", "prompt": "News announcements"},
            )
            assert topic_resp.status_code == 201
            topic_id = topic_resp.json()["topic"]["id"]

            dom_resps = await asyncio.gather(
                *[
                    client.post(
                        f"/v1/topics/{topic_id}/subscriptions",
                        headers=headers,
                        json={"domain_id": str(domain.id)},
                    )
                    for _ in range(6)
                ]
            )
            assert all(r.status_code == 201 for r in dom_resps)

            url_resps = await asyncio.gather(
                *[
                    client.post(
                        f"/v1/topics/{topic_id}/subscriptions",
                        headers=headers,
                        json={"url": "https://93.184.216.34/feed.xml"},
                    )
                    for _ in range(6)
                ]
            )
            assert all(r.status_code == 201 for r in url_resps)

        links = await storage.list_topic_links(UUID(topic_id))
        assert len(links) == 3  # 1 domain + 1 section + 1 source
    finally:
        await vector_store.close()
        await queue.close()
        await redis_client.aclose()
        await storage.close()


# ---------------------------------------------------------------------------
# Gate 2 Reviewer Findings Regressions
# ---------------------------------------------------------------------------


async def test_l4_streaming_sitemap_early_exit_and_gzip_bomb_do_not_deadlock() -> None:
    """L4SitemapAdapter terminates promptly (>30 chunks) on max_entries and gzip-bomb cap."""

    class _ChunkedGzipStreamHttpClient:
        def __init__(self, chunks: list[bytes]) -> None:
            self._chunks = chunks
            self.chunks_yielded = 0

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
            _ = (method, etag, last_modified, headers, json_body, raw_body, max_bytes, timeout_sec)
            return HttpResponse(status_code=404, url=url, headers={}, body=b"")

        async def stream_bytes(
            self,
            url: str,
            *,
            headers: dict[str, str] | None = None,
            max_bytes: int = 52_428_800,
            timeout_sec: float = 30.0,
        ) -> AsyncIterator[bytes]:
            _ = (url, headers, max_bytes, timeout_sec)
            for chunk in self._chunks:
                self.chunks_yielded += 1
                yield chunk
                await asyncio.sleep(0)

    def _split_chunks(data: bytes, *, min_chunks: int) -> list[bytes]:
        step = max(1, len(data) // min_chunks)
        chunks = [data[i : i + step] for i in range(0, len(data), step)]
        assert len(chunks) > 30
        return chunks

    now = datetime.now(UTC)
    source = Source(
        id=uuid4(),
        name="Chunked Sitemap",
        canonical_base_url="https://l4-deadlock.example.com/sitemap.xml.gz",
        domain="l4-deadlock.example.com",
        active_method=DetectionLayer.L4_SITEMAP,
        method_config={"sitemap_url": "https://l4-deadlock.example.com/sitemap.xml.gz"},
        status=SourceStatus.HEALTHY,
        created_at=now,
    )

    # 1. Early exit on max_entries=1 across >30 chunks
    urls_xml = "".join(
        f"<url><loc>https://l4-deadlock.example.com/news/item-{i}</loc></url>"
        for i in range(60)
    )
    sitemap_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"{urls_xml}</urlset>"
    ).encode()
    gz_many_entries = gzip.compress(sitemap_xml, compresslevel=1)
    chunks_many = _split_chunks(gz_many_entries, min_chunks=40)

    http_early = _ChunkedGzipStreamHttpClient(chunks_many)
    adapter_early = L4SitemapAdapter(
        http_early, max_entries=1, max_decompressed_bytes=65_536
    )
    items, meta = await asyncio.wait_for(adapter_early.fetch_items(source), timeout=3.0)
    assert len(items) == 1
    assert items[0].canonical_url == "https://l4-deadlock.example.com/news/item-0"
    assert meta["status_code"] == 200

    # 2. >30-chunk gzip bomb hitting max_decompressed_bytes=4096 early
    early_entry = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        b"<url><loc>https://l4-deadlock.example.com/news/early-entry</loc></url>"
    )
    bomb_padding = (b"<!-- " + b"A" * 200 + b" -->\n") * 400  # >80 KB uncompressed
    bomb_tail = (
        b"<url><loc>https://l4-deadlock.example.com/news/beyond-cap</loc></url></urlset>"
    )
    gz_bomb = gzip.compress(early_entry + bomb_padding + bomb_tail, compresslevel=6)
    bomb_chunks = _split_chunks(gz_bomb, min_chunks=36)

    http_bomb = _ChunkedGzipStreamHttpClient(bomb_chunks)
    adapter_bomb = L4SitemapAdapter(
        http_bomb, max_entries=5000, max_decompressed_bytes=4096
    )
    bomb_items, _ = await asyncio.wait_for(adapter_bomb.fetch_items(source), timeout=3.0)
    assert [it.canonical_url for it in bomb_items] == [
        "https://l4-deadlock.example.com/news/early-entry"
    ]


def test_domain_mapper_bounded_gzip_decompression_enforces_cap() -> None:
    """_parse_sitemap_bytes_sync bounds gzip bomb decompression to max_decompressed_bytes."""
    early_urls = "".join(
        f"<url><loc>https://mapper-bomb.example.com/news/item-{i}</loc></url>"
        for i in range(3)
    )
    padding = ("<!-- " + ("Z" * 512) + " -->\n") * 300  # >150 KB uncompressed
    tail_url = "<url><loc>https://mapper-bomb.example.com/news/after-cap</loc></url>"
    xml_bomb = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"{early_urls}{padding}{tail_url}</urlset>"
    ).encode()
    gz_bomb = gzip.compress(xml_bomb, compresslevel=6)

    # Direct _BoundedSitemapStream invariant check: never decompresses past cap
    stream = _BoundedSitemapStream(gz_bomb, max_decompressed_bytes=4096, chunk_size=512)
    decompressed = stream.read()
    assert stream.cap_exceeded is True
    assert len(decompressed) <= 4096

    # _parse_sitemap_bytes_sync parses early entries cleanly and never reaches after-cap
    _children, page_urls = _parse_sitemap_bytes_sync(
        gz_bomb,
        root_domain="mapper-bomb.example.com",
        allow_patterns=[],
        deny_patterns=[],
        max_urls=1000,
        max_decompressed_bytes=4096,
    )
    assert page_urls == [
        "https://mapper-bomb.example.com/news/item-0",
        "https://mapper-bomb.example.com/news/item-1",
        "https://mapper-bomb.example.com/news/item-2",
    ]
    assert "https://mapper-bomb.example.com/news/after-cap" not in page_urls


@pytest.mark.parametrize(
    "bad_url",
    [
        "javascript:alert(1)",
        "data:text/html,<script>",
    ],
)
def test_ingest_webhook_item_rejects_xss_url_schemes_with_422(bad_url: str) -> None:
    """_build_sighting_from_item_dict rejects javascript:/data: URLs with HTTP 422."""
    now = datetime.now(UTC)
    source = Source(
        id=uuid4(),
        name="Webhook Source",
        canonical_base_url="https://hooks-src.example.com/events",
        domain="hooks-src.example.com",
        active_method=DetectionLayer.L1_WEBHOOK,
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    with pytest.raises(HTTPException) as exc_info:
        _build_sighting_from_item_dict(
            source,
            {"url": bad_url, "title": "XSS Attempt"},
            now=now,
        )
    assert exc_info.value.status_code == 422


def test_ingest_websub_xml_skips_xss_links_and_keeps_https() -> None:
    """_parse_websub_xml_sync skips javascript: links while keeping valid https:// entries."""
    now = datetime.now(UTC)
    source = Source(
        id=uuid4(),
        name="WebSub Feed",
        canonical_base_url="https://feed-src.example.com/rss.xml",
        domain="feed-src.example.com",
        active_method=DetectionLayer.L1_WEBSUB,
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    xml_payload = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<rss version="2.0"><channel><title>Updates</title>'
        b"<item><title>XSS Entry</title><link>javascript:alert(1)</link></item>"
        b"<item><title>Valid Entry</title>"
        b"<link>https://feed-src.example.com/posts/valid-1</link></item>"
        b"</channel></rss>"
    )
    sightings = _parse_websub_xml_sync(xml_payload, source, now)
    assert len(sightings) == 1
    assert sightings[0].canonical_url == "https://feed-src.example.com/posts/valid-1"
    assert sightings[0].title == "Valid Entry"


def test_stream_worker_discards_xss_url_schemes_and_accepts_https() -> None:
    """stream_worker._build_sighting_from_dict drops javascript:/data: items and keeps https://."""
    now = datetime.now(UTC)
    source = Source(
        id=uuid4(),
        name="Stream Source",
        canonical_base_url="https://stream-src.example.com/sse",
        domain="stream-src.example.com",
        active_method=DetectionLayer.L1_STREAM,
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    assert (
        stream_worker_build_sighting(
            source,
            {"url": "javascript:alert(1)", "title": "Bad JS"},
            event_name="message",
            sighted_at=now,
        )
        is None
    )
    assert (
        stream_worker_build_sighting(
            source,
            {"url": "data:text/html,hi", "title": "Bad Data"},
            event_name="message",
            sighted_at=now,
        )
        is None
    )
    accepted = stream_worker_build_sighting(
        source,
        {"url": "https://stream-src.example.com/items/42", "title": "Valid Item"},
        event_name="message",
        sighted_at=now,
    )
    assert accepted is not None
    assert accepted.canonical_url == "https://stream-src.example.com/items/42"
    assert accepted.title == "Valid Item"
