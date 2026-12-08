"""Full real-infrastructure E2E pipeline tests for Milestone M9 (Task 10).

Tests ProbeWorker, PollerWorker, MatcherWorker, and DeliveryWorker end-to-end against
live Postgres 16, Redis 7, Qdrant, and real ONNX models (BAAI/bge-small-en-v1.5 and
Xenova/ms-marco-MiniLM-L-6-v2) WITHOUT truncating tables or deleting shared Qdrant
collections.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import typing
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpcore
import pytest
import redis.asyncio as aioredis
from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy import select, text

from core.config import get_settings
from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    DetectionLayer,
    DomainScope,
    MappingStatus,
    SeenItem,
    Source,
    SourceStatus,
    StoryEventType,
    TenantRole,
    Topic,
    TopicSensitivity,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
    WebhookStatus,
    WebhookSubscription,
)
from core.models.events import ProbeJobEvent
from core.ports.http import HttpResponse
from integrations.delivery.webhook import WebhookDispatcher, compute_hmac_signature
from integrations.http.client import SSRFHttpClient
from integrations.http.politeness import DomainPolitenessLimiter
from integrations.ml.onnx_embedder import OnnxEmbeddingAdapter
from integrations.ml.onnx_reranker import OnnxRerankerAdapter
from integrations.queue.redis_streams import RedisPolitenessStore, RedisStreamsQueueAdapter
from integrations.source_adapters.registry import build_default_adapters
from integrations.storage.models import (
    CrawlFrontierPageRow,
    ScrapeTriggerRow,
    SeenItemRow,
    WebSubPendingIntentRow,
)
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://localhost:6333")
FASTEMBED_CACHE = os.environ.get("FASTEMBED_CACHE_PATH", r"D:\web-tracker\.cache\fastembed")


# ---------------------------------------------------------------------------
# Test HTTP Doubles (External Website Router + Recording Webhook Backend)
# ---------------------------------------------------------------------------


class ScriptedExternalHttpClient:
    """In-memory HttpClientPort simulating external websites and recording every request."""

    def __init__(self) -> None:
        self.routes: dict[tuple[str, str], HttpResponse | list[HttpResponse] | Exception] = {}
        self.requests: list[dict[str, Any]] = []

    def set_route(
        self,
        url: str,
        *,
        method: str = "GET",
        status_code: int = 200,
        body: bytes | str = b"",
        headers: dict[str, str] | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> None:
        raw = body.encode("utf-8") if isinstance(body, str) else body
        self.routes[(method.upper(), url)] = HttpResponse(
            status_code=status_code,
            url=url,
            headers=headers or {},
            body=raw,
            not_modified=False,
            etag=etag,
            last_modified=last_modified,
        )

    def set_sequence(self, url: str, responses: list[HttpResponse], *, method: str = "GET") -> None:
        self.routes[(method.upper(), url)] = list(responses)

    def count_requests_containing(self, substring: str) -> int:
        return sum(1 for r in self.requests if substring in r["url"])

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
        self.requests.append(
            {
                "method": method.upper(),
                "url": url,
                "etag": etag,
                "last_modified": last_modified,
                "headers": dict(headers or {}),
                "json_body": json_body,
                "raw_body": raw_body,
            }
        )
        entry = self.routes.get((method.upper(), url))
        if entry is None:
            return HttpResponse(status_code=404, url=url, headers={}, body=b"Not Found")
        if isinstance(entry, Exception):
            raise entry
        if isinstance(entry, list):
            resp = entry.pop(0) if len(entry) > 1 else entry[0]
        else:
            resp = entry
        if etag and resp.etag and etag == resp.etag:
            return HttpResponse(
                status_code=304,
                url=url,
                headers=resp.headers,
                body=b"",
                not_modified=True,
                etag=resp.etag,
                last_modified=resp.last_modified,
            )
        return resp

    async def stream_bytes(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        max_bytes: int = 52_428_800,
        timeout_sec: float = 30.0,
    ) -> AsyncIterator[bytes]:
        resp = await self.request("GET", url, headers=headers, max_bytes=max_bytes)
        if resp.status_code >= 400:
            raise RuntimeError(f"HTTP {resp.status_code} for {url}")
        if resp.body:
            yield resp.body[:max_bytes]


class _InMemoryStream(httpcore.AsyncNetworkStream):
    def __init__(self, response_bytes: bytes, writes_bucket: list[bytes]) -> None:
        self._buf = response_bytes
        self._pos = 0
        self._writes_bucket = writes_bucket

    async def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        _ = timeout
        if self._pos >= len(self._buf):
            return b""
        chunk = self._buf[self._pos : self._pos + max_bytes]
        self._pos += len(chunk)
        return chunk

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        _ = timeout
        self._writes_bucket.append(buffer)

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


class _RecordingWebhookBackend(httpcore.AsyncNetworkBackend):
    def __init__(self) -> None:
        self.deliveries: list[list[bytes]] = []
        self.connect_calls: list[tuple[str, int]] = []

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: typing.Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        _ = (timeout, local_address, socket_options)
        self.connect_calls.append((host, port))
        bucket: list[bytes] = []
        self.deliveries.append(bucket)
        raw_resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
        return _InMemoryStream(raw_resp, bucket)

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: typing.Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise NotImplementedError

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


def _parse_raw_http_request(chunks: list[bytes]) -> tuple[dict[str, str], bytes]:
    wire = b"".join(chunks)
    head_bytes, body_bytes = wire.split(b"\r\n\r\n", 1)
    lines = head_bytes.decode("latin1").split("\r\n")
    headers = {
        k.strip().lower(): v.strip()
        for line in lines[1:]
        for k, _, v in [line.partition(":")]
    }
    return headers, body_bytes


def _build_rss(
    *,
    title: str,
    link: str,
    items: list[tuple[str, str, str, str | None]],
) -> str:
    entries_xml = []
    for item_title, item_link, item_desc, pub_date in items:
        pub_tag = f"<pubDate>{pub_date}</pubDate>" if pub_date else ""
        entries_xml.append(
            f"<item><title>{item_title}</title><link>{item_link}</link>"
            f"<description>{item_desc}</description>{pub_tag}</item>"
        )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f'<rss version="2.0"><channel><title>{title}</title><link>{link}</link>'
        + "".join(entries_xml)
        + "</channel></rss>"
    )


# ---------------------------------------------------------------------------
# Shared Infra Fixtures (NO TRUNCATE / NO flushdb / NO delete_collection)
# ---------------------------------------------------------------------------


@pytest.fixture
async def infra_handles():
    try:
        fernet_key = get_settings().WEBHOOK_ENCRYPTION_KEYS.split(",")[0].strip()
    except Exception:
        fernet_key = Fernet.generate_key().decode("ascii")

    storage = PostgresStorageAdapter(
        DATABASE_URL,
        fernet=MultiFernet([Fernet(fernet_key.encode("ascii"))]),
    )
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    queue = RedisStreamsQueueAdapter(redis_client)
    politeness_store = RedisPolitenessStore(redis_client)
    qdrant = QdrantVectorAdapter(QDRANT_URL)
    await qdrant.ensure_collections(CENTROID_DIM)

    embedder = OnnxEmbeddingAdapter(
        model_id="BAAI/bge-small-en-v1.5",
        cache_dir=FASTEMBED_CACHE,
    )
    reranker = OnnxRerankerAdapter(
        model_id="Xenova/ms-marco-MiniLM-L-6-v2",
        cache_dir=FASTEMBED_CACHE,
    )

    created_tenant_ids: list[UUID] = []
    created_domain_ids: list[UUID] = []
    created_source_ids: list[UUID] = []
    created_topic_ids: list[UUID] = []

    try:
        yield {
            "storage": storage,
            "redis": redis_client,
            "queue": queue,
            "politeness_store": politeness_store,
            "qdrant": qdrant,
            "embedder": embedder,
            "reranker": reranker,
            "created_tenant_ids": created_tenant_ids,
            "created_domain_ids": created_domain_ids,
            "created_source_ids": created_source_ids,
            "created_topic_ids": created_topic_ids,
        }
    finally:
        for tid in created_topic_ids:
            try:
                await qdrant.delete_topic_vector(tid)
            except Exception:
                pass
        async with storage.engine.begin() as conn:
            if created_tenant_ids:
                await conn.execute(
                    text("DELETE FROM tenants WHERE id = ANY(:ids)").bindparams(
                        ids=created_tenant_ids
                    )
                )
            if created_domain_ids:
                await conn.execute(
                    text("DELETE FROM scrape_triggers WHERE domain_id = ANY(:ids)").bindparams(
                        ids=created_domain_ids
                    )
                )
                await conn.execute(
                    text(
                        "DELETE FROM scrape_triggers WHERE source_id IN "
                        "(SELECT id FROM sources WHERE domain_id = ANY(:ids))"
                    ).bindparams(ids=created_domain_ids)
                )
                await conn.execute(
                    text("DELETE FROM sources WHERE domain_id = ANY(:ids)").bindparams(
                        ids=created_domain_ids
                    )
                )
            if created_source_ids:
                await conn.execute(
                    text("DELETE FROM scrape_triggers WHERE source_id = ANY(:ids)").bindparams(
                        ids=created_source_ids
                    )
                )
                await conn.execute(
                    text("DELETE FROM sources WHERE id = ANY(:ids)").bindparams(
                        ids=created_source_ids
                    )
                )
            if created_domain_ids:
                await conn.execute(
                    text("DELETE FROM domains WHERE id = ANY(:ids)").bindparams(
                        ids=created_domain_ids
                    )
                )
        embedder.close()
        reranker.close()
        await qdrant.close()
        await redis_client.aclose()
        await storage.close()


# ---------------------------------------------------------------------------
# Test 1: Full E2E Domain Radar -> Zero-Waste -> Poll #1 Baseline ->
#         Breaking Zero-Keyword Match -> Corroboration + 1x ScrapeTrigger ->
#         Sitemap <lastmod> + Frontier Diff -> Signed HMAC Webhook Delivery
# ---------------------------------------------------------------------------


async def test_full_pipeline_e2e_domain_baseline_corroboration_frontier_and_webhook(
    infra_handles: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from core.clustering.engine import StoryClusterEngine
    from core.domain_mapping.mapper import SemanticDomainMapper
    from core.domain_mapping.section_router import DomainSectionRouter
    from core.matching.router import SemanticRouter
    from core.normalization.dedup import CrossSourceDedupChecker, PollerBaseliner
    from core.probing.engine import CapabilityProbeEngine, SelfHealingPolicy
    from integrations.ml.keyword_index import ScopedKeywordEntityIndex
    from workers.delivery_worker import DeliveryWorker
    from workers.matcher_worker import MatcherWorker, build_scope_loader
    from workers.poller_worker import PollerWorker
    from workers.probe_worker import ProbeWorker

    storage: PostgresStorageAdapter = infra_handles["storage"]
    queue: RedisStreamsQueueAdapter = infra_handles["queue"]
    politeness_store: RedisPolitenessStore = infra_handles["politeness_store"]
    qdrant: QdrantVectorAdapter = infra_handles["qdrant"]
    embedder: OnnxEmbeddingAdapter = infra_handles["embedder"]
    reranker: OnnxRerankerAdapter = infra_handles["reranker"]

    run_tag = uuid4().hex[:10]
    tsmc_domain_name = f"tsmc-{run_tag}.com"
    reuters_domain_name = f"reuters-{run_tag}.com"
    sitemap_domain_name = f"fabnotes-{run_tag}.com"
    now = datetime.now(UTC) - timedelta(hours=1)

    http = ScriptedExternalHttpClient()
    politeness = DomainPolitenessLimiter(store=politeness_store, http_client=http)
    adapters = build_default_adapters(http_client=http, contact_email="alerts@inofra.local")
    probe_engine = CapabilityProbeEngine(adapters)
    domain_mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=http,
        embedder=embedder,
        vector_store=qdrant,
    )
    section_router = DomainSectionRouter(
        storage=storage,
        queue=queue,
        embedder=embedder,
        vector_store=qdrant,
        score_threshold=0.62,
    )

    probe_worker = ProbeWorker(
        storage=storage,
        queue=queue,
        http_client=http,
        probe_engine=probe_engine,
        domain_mapper=domain_mapper,
        section_router=section_router,
        public_base_url="https://inofra-test.example.com",
        block_ms=10,
    )
    poller_worker = PollerWorker(
        storage=storage,
        queue=queue,
        http_client=http,
        politeness=politeness,
        adapters=adapters,
        self_healing=SelfHealingPolicy(),
        baseliner=PollerBaseliner(storage),
    )

    kw_index = ScopedKeywordEntityIndex(
        queue=queue,
        scope_loader=build_scope_loader(storage),
    )
    semantic_router = SemanticRouter(
        storage=storage,
        queue=queue,
        vector_store=qdrant,
        embedder=embedder,
        reranker=reranker,
        keyword_index=kw_index,
    )
    cluster_engine = StoryClusterEngine(storage=storage, queue=queue)
    matcher_worker = MatcherWorker(
        storage=storage,
        queue=queue,
        dedup_checker=CrossSourceDedupChecker(queue),
        semantic_router=semantic_router,
        cluster_engine=cluster_engine,
        keyword_index=kw_index,
        block_ms=10,
    )

    # 1. Create Tenant + Topic + Signed Webhook Subscription
    key_hash = hashlib.sha256(f"key-{run_tag}".encode()).hexdigest()
    tenant, _api_key = await storage.create_tenant_with_key(
        name=f"e2e-tenant-{run_tag}",
        role=TenantRole.TENANT,
        key_hash=key_hash,
    )
    infra_handles["created_tenant_ids"].append(tenant.id)

    webhook_secret = f"whsec_{run_tag}"
    await storage.create_webhook(
        WebhookSubscription(
            id=uuid4(),
            tenant_id=tenant.id,
            target_url=f"https://hooks-{run_tag}.example.com/inofra",
            secret_encrypted=storage.encrypt_secret(webhook_secret),
            event_types=[
                StoryEventType.NEW_STORY,
                StoryEventType.STORY_CORROBORATED,
                StoryEventType.PAGE_CHANGED,
            ],
            topic_ids=[],
            status=WebhookStatus.ACTIVE,
            created_at=now,
        )
    )

    topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Advanced Semiconductor Foundry & Lithography",
            prompt=(
                "TSMC advanced semiconductor manufacturing, wafer foundry expansion, "
                "EUV lithography, and 2nm chip production capacity"
            ),
            keywords=["TSMC"],
            sensitivity=TopicSensitivity.BALANCED,
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
    )
    infra_handles["created_topic_ids"].append(topic.id)

    # 2. Seed External Routes for bare-domain mapping of tsmc-{run_tag}.com
    tsmc_home = f"https://{tsmc_domain_name}/"
    tsmc_news_url = f"https://{tsmc_domain_name}/news"
    tsmc_news_feed = f"https://{tsmc_domain_name}/news/feed.xml"
    tsmc_careers_url = f"https://{tsmc_domain_name}/careers"

    http.set_route(
        f"https://{tsmc_domain_name}/robots.txt",
        status_code=200,
        body="User-agent: *\nAllow: /\n",
    )
    http.set_route(
        tsmc_home,
        status_code=200,
        headers={"Content-Type": "text/html"},
        body=(
            "<html><head>"
            f'<link rel="sitemap" href="https://{tsmc_domain_name}/sitemap.xml" />'
            "</head><body>"
            "<nav>"
            f'<a href="{tsmc_news_url}">Semiconductor Manufacturing & Foundry Newsroom</a>'
            f'<a href="{tsmc_careers_url}">Careers & Job Openings</a>'
            "</nav>"
            "</body></html>"
        ),
    )
    http.set_route(
        f"https://{tsmc_domain_name}/sitemap.xml",
        status_code=200,
        headers={"Content-Type": "application/xml"},
        body=(
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            f"<url><loc>https://{tsmc_domain_name}/news/2nm-fab-update</loc></url>"
            f"<url><loc>https://{tsmc_domain_name}/news/euv-lithography-report</loc></url>"
            f"<url><loc>https://{tsmc_domain_name}/careers/benefits-guide</loc></url>"
            f"<url><loc>https://{tsmc_domain_name}/careers/open-roles</loc></url>"
            "</urlset>"
        ),
    )
    http.set_route(
        tsmc_news_url,
        status_code=200,
        headers={"Content-Type": "text/html"},
        body=(
            "<html><head>"
            f'<link rel="alternate" type="application/rss+xml" href="{tsmc_news_feed}" />'
            "</head><body><h1>Newsroom</h1></body></html>"
        ),
    )
    http.set_route(
        tsmc_careers_url,
        status_code=200,
        headers={"Content-Type": "text/html"},
        body="<html><body><h1>Careers</h1><p>Open positions</p></body></html>",
    )

    # 50 historical RSS items for Poll #1 cold-start baseline
    historical_items = [
        (
            f"TSMC Foundry Quarterly Archive Update #{i}",
            f"https://{tsmc_domain_name}/news/archive-{i}",
            "Historical foundry capacity update and quarterly silicon shipment report.",
            "Mon, 01 Jan 2024 10:00:00 GMT",
        )
        for i in range(50)
    ]
    breaking_article_url = f"https://{tsmc_domain_name}/news/2nm-gate-all-around-breakthrough"
    breaking_title = "Hsinchu silicon wafer foundry launches 2nm gate-all-around lithography ramp"
    breaking_snippet = (
        "Next-generation semiconductor wafer fabrication lines begin high-volume EUV "
        "chip manufacturing with improved transistor density."
    )

    poll1_rss = _build_rss(
        title="Semiconductor News",
        link=tsmc_news_url,
        items=historical_items,
    )
    poll2_rss = _build_rss(
        title="Semiconductor News",
        link=tsmc_news_url,
        items=[
            (
                breaking_title,
                breaking_article_url,
                breaking_snippet,
                "Tue, 08 Dec 2026 12:00:00 GMT",
            ),
            *historical_items,
        ],
    )
    # Probe + Poll #1 both read poll1_rss, Poll #2 reads poll2_rss
    http.set_sequence(
        tsmc_news_feed,
        [
            HttpResponse(
                status_code=200,
                url=tsmc_news_feed,
                headers={"Content-Type": "application/rss+xml"},
                body=poll1_rss.encode("utf-8"),
            ),
            HttpResponse(
                status_code=200,
                url=tsmc_news_feed,
                headers={"Content-Type": "application/rss+xml"},
                body=poll1_rss.encode("utf-8"),
            ),
            HttpResponse(
                status_code=200,
                url=tsmc_news_feed,
                headers={"Content-Type": "application/rss+xml"},
                body=poll2_rss.encode("utf-8"),
            ),
        ],
    )

    # 3. Create Domain + subscribe Topic to Domain + publish MAP_DOMAIN
    domain, _ = await storage.get_or_create_domain(tsmc_domain_name)
    infra_handles["created_domain_ids"].append(domain.id)
    await storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=topic.id,
            domain_id=domain.id,
            created_at=now,
        )
    )
    await queue.publish(
        "inofra:probe_jobs",
        ProbeJobEvent(
            job_id=uuid4(),
            job_type="MAP_DOMAIN",
            domain_id=domain.id,
            target_url=tsmc_domain_name,
            requested_by_tenant_id=tenant.id,
            created_at=now,
        ).model_dump(mode="json"),
    )

    # Process MAP_DOMAIN + resulting PROBE_SOURCE jobs
    for _ in range(10):
        n = await probe_worker.process_once(block_ms=10)
        if n == 0:
            break

    mapped_domain = await storage.get_domain(domain.id)
    assert mapped_domain is not None
    assert mapped_domain.mapping_status == MappingStatus.MAPPED

    sections = await storage.list_domain_sections(domain.id, tenant_id=tenant.id, is_admin=False)
    news_sec = next(s for s, _ in sections if "/news" in s.parent_url)
    careers_sec = next(s for s, _ in sections if "/careers" in s.parent_url)
    assert news_sec.activation_state == ActivationState.ACTIVE
    assert careers_sec.activation_state == ActivationState.DORMANT
    assert await storage.get_source_by_section_id(careers_sec.id) is None

    news_source = await storage.get_source_by_section_id(news_sec.id)
    assert news_source is not None
    infra_handles["created_source_ids"].append(news_source.id)
    assert news_source.status == SourceStatus.HEALTHY
    assert news_source.active_method == DetectionLayer.L3_FEED
    assert len(news_source.discovered_methods_history) >= 1
    assert any(
        entry["layer"] == DetectionLayer.L3_FEED.value and entry["succeeded"] is True
        for entry in news_source.discovered_methods_history
    )

    # Upsert topic vector scoped to news_source + domain
    topic_vec = await embedder.embed_query(topic.prompt)
    await qdrant.upsert_topic_vector(
        topic.id,
        topic_vec,
        tenant_id=tenant.id,
        source_ids=[news_source.id],
        domain_ids=[domain.id],
        pack_ids=[],
    )

    # 4. Poll #1: Cold-start baseline of 50 items -> 0 RawSightings & 0 VerifiedMatchEvents
    await storage.update_source(
        news_source.model_copy(update={"next_poll_at": now - timedelta(seconds=5)})
    )
    await poller_worker.poll_due_sources_once(now=now)

    baselined_src = await storage.get_source(news_source.id)
    assert baselined_src is not None
    assert baselined_src.baselined_at is not None

    async with storage.engine.connect() as conn:
        seen_count = (
            await conn.execute(
                select(SeenItemRow).where(SeenItemRow.source_id == news_source.id)
            )
        ).all()
    assert len(seen_count) == 50

    # Zero polls/requests ever hit /careers for this domain
    assert http.count_requests_containing(tsmc_careers_url) == 0

    # Drain matcher (should yield 0 events for Poll #1)
    await matcher_worker.process_once(block_ms=10)
    assert await storage.list_events(tenant.id) == []

    # 5. Poll #2: Breaking zero-keyword-overlap item ("Hsinchu silicon wafer...")
    poll2_time = now + timedelta(minutes=10)
    await storage.update_source(
        baselined_src.model_copy(update={"next_poll_at": poll2_time - timedelta(seconds=1)})
    )
    await poller_worker.poll_due_sources_once(now=poll2_time)

    # Also zero requests to /careers
    assert http.count_requests_containing(tsmc_careers_url) == 0

    for _ in range(5):
        if await matcher_worker.process_once(block_ms=10) == 0:
            break

    events_after_poll2 = await storage.list_events(tenant.id)
    assert len(events_after_poll2) == 1
    first_event = events_after_poll2[0]
    assert first_event.event_type == StoryEventType.NEW_STORY
    assert first_event.canonical_url == breaking_article_url

    # 6. Cross-source corroboration from second source reporting the SAME story
    reuters_feed_url = f"https://{reuters_domain_name}/tech/rss.xml"
    http.set_route(
        f"https://{reuters_domain_name}/robots.txt",
        status_code=200,
        body="User-agent: *\nAllow: /\n",
    )
    http.set_route(
        reuters_feed_url,
        status_code=200,
        headers={"Content-Type": "application/rss+xml"},
        body=_build_rss(
            title="Reuters Tech",
            link=f"https://{reuters_domain_name}/tech",
            items=[
                (
                    breaking_title,
                    breaking_article_url,
                    breaking_snippet,
                    "Tue, 08 Dec 2026 12:05:00 GMT",
                )
            ],
        ),
    )
    reuters_src, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="Reuters Semiconductor Wire",
            canonical_base_url=reuters_feed_url,
            domain=reuters_domain_name,
            active_method=DetectionLayer.L3_FEED,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            method_config={"feed_url": reuters_feed_url},
            status=SourceStatus.HEALTHY,
            baselined_at=now - timedelta(hours=1),
            next_poll_at=poll2_time - timedelta(seconds=1),
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(reuters_src.id)
    await storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=topic.id,
            source_id=reuters_src.id,
            created_at=now,
        )
    )
    await qdrant.upsert_topic_vector(
        topic.id,
        topic_vec,
        tenant_id=tenant.id,
        source_ids=[news_source.id, reuters_src.id],
        domain_ids=[domain.id],
        pack_ids=[],
    )

    await poller_worker.poll_due_sources_once(now=poll2_time)
    for _ in range(5):
        if await matcher_worker.process_once(block_ms=10) == 0:
            break

    events_after_corrob = await storage.list_events(tenant.id)
    assert len(events_after_corrob) == 2
    event_types = {e.event_type for e in events_after_corrob}
    assert event_types == {StoryEventType.NEW_STORY, StoryEventType.STORY_CORROBORATED}

    # Strictly 1 ScrapeTrigger in Postgres for this breaking URL
    async with storage.engine.connect() as conn:
        triggers = (
            await conn.execute(
                select(ScrapeTriggerRow).where(
                    ScrapeTriggerRow.canonical_url == breaking_article_url
                )
            )
        ).scalars().all()
    assert len(triggers) == 1

    # 7. Sitemap <lastmod> advance -> CrawlFrontierPage -> frontier_sweep_tick() -> PAGE_CHANGED
    sm_domain, _ = await storage.get_or_create_domain(sitemap_domain_name)
    infra_handles["created_domain_ids"].append(sm_domain.id)
    sm_domain = await storage.update_domain(
        sm_domain.model_copy(
            update={"scope": DomainScope.DEEP_CRAWL, "mapping_status": MappingStatus.MAPPED}
        )
    )
    sm_url = f"https://{sitemap_domain_name}/sitemap.xml"
    sm_page_url = f"https://{sitemap_domain_name}/roadmap-2nm"
    sm_linked_url = f"https://{sitemap_domain_name}/roadmap-euv-details"

    sm_src, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            domain_id=sm_domain.id,
            name="Fab Notes Sitemap",
            canonical_base_url=sm_url,
            domain=sitemap_domain_name,
            active_method=DetectionLayer.L4_SITEMAP,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            method_config={"sitemap_url": sm_url},
            status=SourceStatus.HEALTHY,
            baselined_at=now - timedelta(hours=1),
            next_poll_at=poll2_time - timedelta(seconds=1),
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(sm_src.id)
    await storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=topic.id,
            domain_id=sm_domain.id,
            created_at=now,
        )
    )
    await qdrant.upsert_topic_vector(
        topic.id,
        topic_vec,
        tenant_id=tenant.id,
        source_ids=[news_source.id, reuters_src.id],
        domain_ids=[domain.id, sm_domain.id],
        pack_ids=[],
    )

    await storage.bulk_insert_seen_items(
        sm_src.id,
        [
            SeenItem(
                source_id=sm_src.id,
                canonical_url=sm_page_url,
                content_hash="0" * 64,
                last_lastmod_at=now - timedelta(days=2),
                first_seen_at=now - timedelta(days=2),
            )
        ],
    )
    # Seed initial snapshot on frontier page (poll enqueues, first sweep baselines)
    http.set_route(
        f"https://{sitemap_domain_name}/robots.txt",
        status_code=200,
        body="User-agent: *\nAllow: /\n",
    )
    http.set_route(
        sm_url,
        status_code=200,
        headers={"Content-Type": "application/xml"},
        body=(
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            f"<url><loc>{sm_page_url}</loc><lastmod>2026-12-08T12:00:00Z</lastmod></url>"
            "</urlset>"
        ),
    )
    http.set_sequence(
        sm_page_url,
        [
            HttpResponse(
                status_code=200,
                url=sm_page_url,
                headers={"Content-Type": "text/html"},
                body=(
                    b"<html><head><title>TSMC 2nm Lithography Roadmap</title></head>"
                    b"<body><p>Initial semiconductor wafer manufacturing schedule.</p>"
                    b"</body></html>"
                ),
            ),
            HttpResponse(
                status_code=200,
                url=sm_page_url,
                headers={"Content-Type": "text/html"},
                body=(
                    "<html><head><title>TSMC 2nm Lithography Roadmap</title></head>"
                    "<body><p>Updated: Hsinchu 2nm EUV chip production accelerated to Q1.</p>"
                    f'<a href="{sm_linked_url}">EUV Details</a></body></html>'
                ).encode(),
            ),
        ],
    )
    http.set_route(
        sm_linked_url,
        status_code=200,
        headers={"Content-Type": "text/html"},
        body="<html><body><p>EUV wafer specs</p></body></html>",
    )

    # Poll sitemap -> SitemapLastmodDiffTrigger enqueues sm_page_url into crawl_frontier_pages
    await poller_worker.poll_due_sources_once(now=poll2_time)
    # Sweep #1 baselines sm_page_url
    swept1 = await poller_worker.frontier_sweep_tick(now=poll2_time)
    assert swept1 >= 1

    # Advance next_check_at so Sweep #2 fetches updated HTML -> PAGE_CHANGED + linked URL discovered
    async with storage.engine.begin() as conn:
        await conn.execute(
            text(
                "UPDATE crawl_frontier_pages SET next_check_at = :ts "
                "WHERE domain_id = :did AND canonical_url = :url"
            ).bindparams(ts=poll2_time - timedelta(seconds=1), did=sm_domain.id, url=sm_page_url)
        )
    swept2 = await poller_worker.frontier_sweep_tick(now=poll2_time)
    assert swept2 >= 1

    # Verify linked child URL was discovered and lease was cleared
    async with storage._session_factory() as session:
        frontier_rows = (
            await session.scalars(
                select(CrawlFrontierPageRow).where(
                    CrawlFrontierPageRow.domain_id == sm_domain.id
                )
            )
        ).all()
    urls_in_frontier = {r.canonical_url: r for r in frontier_rows}
    assert sm_page_url in urls_in_frontier
    assert urls_in_frontier[sm_page_url].leased_until is None
    assert urls_in_frontier[sm_page_url].change_count == 1
    assert sm_linked_url in urls_in_frontier

    for _ in range(5):
        if await matcher_worker.process_once(block_ms=10) == 0:
            break

    all_events = await storage.list_events(tenant.id)
    assert any(
        e.event_type == StoryEventType.PAGE_CHANGED
        and e.canonical_url == sm_page_url
        and e.diff_summary is not None
        for e in all_events
    )

    # 8. DeliveryWorker dispatches IP-pinned HMAC-SHA256 webhooks for our events & ScrapeTrigger
    def _fail_os_dns(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("SSRFHttpClient must not call OS DNS when resolver is pinned")

    monkeypatch.setattr(socket, "getaddrinfo", _fail_os_dns)
    webhook_backend = _RecordingWebhookBackend()
    trigger_webhook_sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=tenant.id,
        target_url=f"https://scraper-{run_tag}.example.com/trigger",
        secret_encrypted=storage.encrypt_secret(webhook_secret),
        event_types=[StoryEventType.NEW_STORY],
        status=WebhookStatus.ACTIVE,
        created_at=now,
    )
    async with SSRFHttpClient(
        resolver=lambda h, p: ["93.184.216.34"],
        network_backend=webhook_backend,
    ) as ssrf_client:
        dispatcher = WebhookDispatcher(http_client=ssrf_client, storage=storage)
        delivery_worker = DeliveryWorker(
            queue=queue,
            storage=storage,
            dispatcher=dispatcher,
            scrape_trigger_webhooks=[trigger_webhook_sub],
            block_ms=10,
        )
        for _ in range(10):
            if await delivery_worker.process_once(block_ms=10) == 0:
                break

    # Verify signed HMAC deliveries (match events + 1 scrape trigger for breaking URL)
    matched_deliveries = 0
    trigger_deliveries_for_breaking_url = 0
    for chunks in webhook_backend.deliveries:
        hdrs, body = _parse_raw_http_request(chunks)
        payload = json.loads(body)
        sig = hdrs["x-inofra-signature"]
        ts = hdrs["x-inofra-timestamp"]
        assert sig == compute_hmac_signature(webhook_secret, ts, body)
        if hdrs.get("x-inofra-event-type") in {"NEW_STORY", "STORY_CORROBORATED", "PAGE_CHANGED"}:
            if payload.get("tenant_id") == str(tenant.id):
                matched_deliveries += 1
        elif hdrs.get("x-inofra-event-type", "").startswith("SCRAPE_TRIGGER_"):
            if payload.get("canonical_url") == breaking_article_url:
                trigger_deliveries_for_breaking_url += 1

    assert matched_deliveries == 3
    assert trigger_deliveries_for_breaking_url == 1


# ---------------------------------------------------------------------------
# Test 2: Self-Healing (429 Backoff, 403 Restricted, 3x Parse -> Reprobe),
#         WebSub Subscribe Intent & Renewal, Remap Tick, XAUTOCLAIM DLQ,
#         and Keyword Index Invalidation Sync
# ---------------------------------------------------------------------------


async def test_workers_self_healing_websub_dlq_and_kw_sync(
    infra_handles: dict[str, Any],
) -> None:
    from core.clustering.engine import StoryClusterEngine
    from core.domain_mapping.mapper import SemanticDomainMapper
    from core.domain_mapping.section_router import DomainSectionRouter
    from core.matching.router import SemanticRouter
    from core.normalization.dedup import CrossSourceDedupChecker, PollerBaseliner
    from core.probing.engine import CapabilityProbeEngine, SelfHealingPolicy
    from integrations.ml.keyword_index import ScopedKeywordEntityIndex
    from workers.matcher_worker import MatcherWorker, build_scope_loader
    from workers.poller_worker import PollerWorker
    from workers.probe_worker import ProbeWorker

    storage: PostgresStorageAdapter = infra_handles["storage"]
    queue: RedisStreamsQueueAdapter = infra_handles["queue"]
    politeness_store: RedisPolitenessStore = infra_handles["politeness_store"]
    qdrant: QdrantVectorAdapter = infra_handles["qdrant"]
    embedder: OnnxEmbeddingAdapter = infra_handles["embedder"]
    reranker: OnnxRerankerAdapter = infra_handles["reranker"]

    run_tag = uuid4().hex[:10]
    now = datetime.now(UTC) - timedelta(hours=1)

    http = ScriptedExternalHttpClient()
    politeness = DomainPolitenessLimiter(store=politeness_store, http_client=http)
    adapters = build_default_adapters(http_client=http, contact_email="alerts@inofra.local")
    probe_engine = CapabilityProbeEngine(adapters)
    domain_mapper = SemanticDomainMapper(
        storage=storage,
        queue=queue,
        http_client=http,
        embedder=embedder,
        vector_store=qdrant,
    )
    section_router = DomainSectionRouter(
        storage=storage,
        queue=queue,
        embedder=embedder,
        vector_store=qdrant,
    )

    probe_worker = ProbeWorker(
        storage=storage,
        queue=queue,
        http_client=http,
        probe_engine=probe_engine,
        domain_mapper=domain_mapper,
        section_router=section_router,
        public_base_url="https://inofra-test.example.com",
        visibility_timeout_ms=50,
        max_stream_retries=2,
        block_ms=10,
    )
    poller_worker = PollerWorker(
        storage=storage,
        queue=queue,
        http_client=http,
        politeness=politeness,
        adapters=adapters,
        self_healing=SelfHealingPolicy(reprobe_threshold=3),
        baseliner=PollerBaseliner(storage),
    )

    # 1. HTTP 429 -> RETRY_BACKOFF honoring Retry-After, NEVER RESTRICTED
    d_429 = f"rate-{run_tag}.com"
    u_429 = f"https://{d_429}/feed.xml"
    http.set_route(f"https://{d_429}/robots.txt", status_code=200, body="User-agent: *\nAllow: /\n")
    http.set_route(
        u_429,
        status_code=429,
        headers={"Retry-After": "120"},
        body=b"Slow down",
    )
    src_429, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="Rate Limited Feed",
            canonical_base_url=u_429,
            domain=d_429,
            active_method=DetectionLayer.L3_FEED,
            method_config={"feed_url": u_429},
            status=SourceStatus.HEALTHY,
            baselined_at=now,
            next_poll_at=now - timedelta(seconds=1),
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(src_429.id)

    # 2. HTTP 403 -> RESTRICTED
    d_403 = f"walled-{run_tag}.com"
    u_403 = f"https://{d_403}/feed.xml"
    http.set_route(f"https://{d_403}/robots.txt", status_code=200, body="User-agent: *\nAllow: /\n")
    http.set_route(u_403, status_code=403, body=b"Forbidden")
    src_403, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="Walled Feed",
            canonical_base_url=u_403,
            domain=d_403,
            active_method=DetectionLayer.L3_FEED,
            method_config={"feed_url": u_403},
            status=SourceStatus.HEALTHY,
            baselined_at=now,
            next_poll_at=now - timedelta(seconds=1),
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(src_403.id)

    # 3. 3+ parse failures -> REPROBE_SOURCE enqueued
    d_parse = f"broken-{run_tag}.com"
    u_parse = f"https://{d_parse}/feed.xml"
    http.set_route(
        f"https://{d_parse}/robots.txt",
        status_code=200,
        body="User-agent: *\nAllow: /\n",
    )
    http.set_route(
        u_parse,
        status_code=200,
        headers={"Content-Type": "text/html"},
        body=b"<html><body>Not an XML feed anymore</body></html>",
    )
    src_parse, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="Broken Feed",
            canonical_base_url=u_parse,
            domain=d_parse,
            active_method=DetectionLayer.L3_FEED,
            method_config={"feed_url": u_parse},
            status=SourceStatus.HEALTHY,
            consecutive_failures=2,
            baselined_at=now,
            next_poll_at=now - timedelta(seconds=1),
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(src_parse.id)

    await poller_worker.poll_due_sources_once(now=now)

    updated_429 = await storage.get_source(src_429.id)
    assert updated_429 is not None
    assert updated_429.status != SourceStatus.RESTRICTED
    assert updated_429.poll_interval_sec >= 120

    updated_403 = await storage.get_source(src_403.id)
    assert updated_403 is not None
    assert updated_403.status == SourceStatus.RESTRICTED

    updated_parse = await storage.get_source(src_parse.id)
    assert updated_parse is not None
    assert updated_parse.status == SourceStatus.PROBING

    # ProbeWorker processes REPROBE_SOURCE -> L6_HTML_DIFF fallback recovers broken feed
    for _ in range(5):
        if await probe_worker.process_once(block_ms=10) == 0:
            break
    reprobed = await storage.get_source(src_parse.id)
    assert reprobed is not None
    assert reprobed.active_method == DetectionLayer.L6_HTML_DIFF
    assert reprobed.status == SourceStatus.HEALTHY
    assert len(reprobed.discovered_methods_history) >= 1

    # 4. WebSub discovery -> WebSubPendingIntent + POST subscribe + renewal
    ws_domain = f"websub-{run_tag}.com"
    ws_feed_url = f"https://{ws_domain}/feed.xml"
    ws_hub_url = f"https://hub-{run_tag}.example.com/subscribe"
    http.set_route(
        ws_feed_url,
        status_code=200,
        headers={
            "Content-Type": "text/html",
            "Link": f'<{ws_hub_url}>; rel="hub", <{ws_feed_url}>; rel="self"',
        },
        body=b"<html><body>Feed with WebSub hub</body></html>",
    )
    http.set_route(ws_hub_url, method="POST", status_code=202, body=b"Accepted")
    ws_src, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="WebSub Feed",
            canonical_base_url=ws_feed_url,
            domain=ws_domain,
            status=SourceStatus.PROBING,
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(ws_src.id)
    await queue.publish(
        "inofra:probe_jobs",
        ProbeJobEvent(
            job_id=uuid4(),
            job_type="PROBE_SOURCE",
            source_id=ws_src.id,
            target_url=ws_feed_url,
            created_at=now,
        ).model_dump(mode="json"),
    )
    for _ in range(5):
        if await probe_worker.process_once(block_ms=10) == 0:
            break

    probed_ws = await storage.get_source(ws_src.id)
    assert probed_ws is not None
    assert probed_ws.active_method == DetectionLayer.L1_WEBSUB
    assert probed_ws.websub_hub_url == ws_hub_url
    assert probed_ws.baselined_at is not None
    assert any(r["method"] == "POST" and r["url"] == ws_hub_url for r in http.requests)

    async with storage.engine.connect() as conn:
        intents = (
            await conn.execute(
                select(WebSubPendingIntentRow).where(
                    WebSubPendingIntentRow.source_id == ws_src.id
                )
            )
        ).scalars().all()
    assert len(intents) == 1

    # Simulate verified WebSub lease nearing expiry -> renew_due_websub_leases()
    await storage.update_source(
        probed_ws.model_copy(
            update={"websub_lease_expires_at": now + timedelta(minutes=10)}
        )
    )
    renewed = await probe_worker.renew_due_websub_leases(ahead_seconds=3600)
    assert renewed >= 1

    # 5. XAUTOCLAIM Poisoned Message -> DLQ on inofra:probe_jobs & inofra:raw_sightings
    await queue.publish("inofra:probe_jobs", {"bad_payload": True})
    for _ in range(5):
        if await probe_worker.process_once(block_ms=10) == 0:
            break
    dlq_probe = await queue.list_dlq("inofra:probe_jobs", count=20)
    assert any(
        m.payload.get("original_message", {}).get("payload", {}).get("bad_payload")
        for m in dlq_probe
    )

    # Simulate stalled message exceeding max_stream_retries via XAUTOCLAIM
    kw_index = ScopedKeywordEntityIndex(
        queue=queue,
        scope_loader=build_scope_loader(storage),
    )
    matcher_worker = MatcherWorker(
        storage=storage,
        queue=queue,
        dedup_checker=CrossSourceDedupChecker(queue),
        semantic_router=SemanticRouter(
            storage=storage,
            queue=queue,
            vector_store=qdrant,
            embedder=embedder,
            reranker=reranker,
            keyword_index=kw_index,
        ),
        cluster_engine=StoryClusterEngine(storage=storage, queue=queue),
        keyword_index=kw_index,
        visibility_timeout_ms=20,
        max_stream_retries=1,
        block_ms=10,
    )
    # Publish a raw sighting and consume without acking using a crashed consumer
    crashed_consumer = f"crashed-{run_tag}"
    await queue.publish(
        "inofra:raw_sightings",
        {"sighting_id": str(uuid4()), "source_id": str(uuid4()), "invalid": "poison"},
    )
    # Use a consumer that reads and drops without acking
    stalled_msgs = await queue.consume_group(
        "inofra:raw_sightings", "matcher_workers", crashed_consumer, count=10, block_ms=10
    )
    assert len(stalled_msgs) >= 1
    await asyncio.sleep(0.05)
    # Reclaim with min_idle_ms=20 and delivery_count=2 > max_stream_retries=1 -> DLQ
    reaped = await matcher_worker.reap_stalled_once()
    assert reaped >= 1
    dlq_raw = await queue.list_dlq("inofra:raw_sightings", count=20)
    assert any("max_stream_retries_exceeded" in str(m.payload.get("error", "")) for m in dlq_raw)

    # 6. Keyword Index sync via inofra:kw_ver / inofra:kw_invalidations
    key_hash = hashlib.sha256(f"kw-tenant-{run_tag}".encode()).hexdigest()
    kw_tenant, _ = await storage.create_tenant_with_key(
        name=f"kw-tenant-{run_tag}", role=TenantRole.TENANT, key_hash=key_hash
    )
    infra_handles["created_tenant_ids"].append(kw_tenant.id)
    kw_src, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="KW Sync Source",
            canonical_base_url=f"https://kw-{run_tag}.example.com/rss",
            domain=f"kw-{run_tag}.example.com",
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
    )
    infra_handles["created_source_ids"].append(kw_src.id)
    kw_topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=kw_tenant.id,
            name="ASML EUV",
            prompt="ASML High NA EUV lithography systems",
            keywords=["ASML"],
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
    )
    infra_handles["created_topic_ids"].append(kw_topic.id)
    await storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=kw_topic.id, source_id=kw_src.id, created_at=now)
    )
    scope_key = f"source:{kw_src.id}"
    await kw_index.invalidate_scope(scope_key)
    matches = await kw_index.match_scopes([scope_key], "ASML ships High-NA EUV scanner")
    assert any(m.topic_id == kw_topic.id and "ASML" in m.matched_terms for m in matches)

    # 7. Periodic remap_due_domains() maintenance tick
    remap_domain_name = f"remap-{run_tag}.com"
    http.set_route(
        f"https://{remap_domain_name}/",
        status_code=200,
        headers={"Content-Type": "text/html"},
        body=(
            "<html><body><nav>"
            f'<a href="https://{remap_domain_name}/news">Semiconductor News</a>'
            "</nav></body></html>"
        ),
    )
    remap_dom, _ = await storage.get_or_create_domain(remap_domain_name)
    infra_handles["created_domain_ids"].append(remap_dom.id)
    remap_dom = await storage.update_domain(
        remap_dom.model_copy(
            update={
                "mapping_status": MappingStatus.MAPPED,
                "last_mapped_at": now - timedelta(days=10),
                "remap_interval_hours": 24,
            }
        )
    )
    remapped_count = await probe_worker.remap_due_domains(limit=20)
    assert remapped_count >= 1
    refreshed_dom = await storage.get_domain(remap_dom.id)
    assert refreshed_dom is not None
    assert refreshed_dom.last_mapped_at is not None
    assert refreshed_dom.last_mapped_at > now - timedelta(minutes=5)
