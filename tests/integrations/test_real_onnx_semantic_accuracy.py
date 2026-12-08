"""Real-ONNX & real-infra integration tests for Milestone M7 (Review Focus #8)."""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime
from uuid import uuid4

import pytest
import redis.asyncio as aioredis
from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy import func, select, text

from core.models.domain import (
    CENTROID_DIM,
    Source,
    SourceStatus,
    StoryEventType,
    TenantRole,
    Topic,
    TopicStatus,
    TrackingMode,
)
from core.models.events import RawSighting
from integrations.queue.redis_streams import RedisStreamsQueueAdapter
from integrations.storage.models import ScrapeTriggerRow, StoryClusterRow, VerifiedMatchEventRow
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://localhost:6333")


@pytest.fixture
async def pg_storage() -> PostgresStorageAdapter:
    key1 = Fernet.generate_key().decode("ascii")
    storage = PostgresStorageAdapter(
        DATABASE_URL,
        fernet=MultiFernet([Fernet(key1.encode("ascii"))]),
    )
    async with storage.engine.begin() as conn:
        await conn.execute(
            text(
                """
                TRUNCATE TABLE
                    alert_feedback,
                    verified_match_events,
                    scrape_triggers,
                    webhook_subscriptions,
                    websub_pending_intents,
                    story_clusters,
                    seen_items,
                    topic_source_links,
                    source_pack_items,
                    source_packs,
                    crawl_frontier_pages,
                    sources,
                    domain_sections,
                    domains,
                    topics,
                    api_keys,
                    tenants
                RESTART IDENTITY CASCADE
                """
            )
        )
    try:
        yield storage
    finally:
        await storage.close()


@pytest.fixture
async def redis_queue() -> RedisStreamsQueueAdapter:
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    await client.flushdb()
    adapter = RedisStreamsQueueAdapter(client)
    try:
        yield adapter
    finally:
        await client.flushdb()
        await client.aclose()


@pytest.fixture
async def qdrant_adapter() -> QdrantVectorAdapter:
    adapter = QdrantVectorAdapter(QDRANT_URL)
    for name in ("inofra_topics", "inofra_domain_sections"):
        if await adapter.client.collection_exists(name):
            await adapter.client.delete_collection(name)
    await adapter.ensure_collections(CENTROID_DIM)
    try:
        yield adapter
    finally:
        await adapter.close()


async def test_real_onnx_100_topic_fanout_zero_keyword_overlap(
    pg_storage: PostgresStorageAdapter,
    redis_queue: RedisStreamsQueueAdapter,
    qdrant_adapter: QdrantVectorAdapter,
) -> None:
    """Review Focus #8: 100 topics embedded via real BAAI/bge-small-en-v1.5, matched via
    query_points(limit=1000, hnsw_ef=512) + OnnxRerankerAdapter with zero keyword overlap."""
    from core.matching.router import SemanticRouter
    from integrations.ml.keyword_index import ScopedKeywordEntityIndex
    from integrations.ml.onnx_embedder import OnnxEmbeddingAdapter
    from integrations.ml.onnx_reranker import OnnxRerankerAdapter

    cache_dir = os.environ.get("FASTEMBED_CACHE_PATH", r"D:\web-tracker\.cache\fastembed")
    embedder = OnnxEmbeddingAdapter(
        model_id="BAAI/bge-small-en-v1.5",
        cache_dir=cache_dir,
    )
    reranker = OnnxRerankerAdapter(
        model_id="Xenova/ms-marco-MiniLM-L-6-v2",
        cache_dir=cache_dir,
    )
    kw_index = ScopedKeywordEntityIndex(queue=redis_queue)

    try:
        now = datetime.now(UTC)
        tenant, _ = await pg_storage.create_tenant_with_key(
            name="onnx-fanout", role=TenantRole.TENANT, key_hash="e" * 64
        )
        src = Source(
            id=uuid4(),
            name="Semiconductor Wire",
            canonical_base_url="https://wire.example.com/rss",
            domain="example.com",
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
        await pg_storage.create_or_get_source(src)

        # 60 relevant semiconductor/foundry topics + 40 unrelated noise topics = 100 topics total
        relevant_topics: list[Topic] = []
        noise_topics: list[Topic] = []
        noise_prompts = [
            "Sourdough bread baking fermentation hydration and oven spring",
            "Premier League football transfer window striker contracts",
            "Backyard vegetable gardening tomato pruning and compost soil",
            "Classical piano sonata fingering and Beethoven tempo markings",
            "Banff National Park alpine backpacking trails and bear safety",
        ]

        all_topics: list[Topic] = []
        for i in range(60):
            t = await pg_storage.create_topic(
                Topic(
                    id=uuid4(),
                    tenant_id=tenant.id,
                    name=f"TSMC Foundry #{i}",
                    prompt=(
                        f"TSMC advanced semiconductor manufacturing and foundry expansion #{i}"
                    ),
                    status=TopicStatus.ACTIVE,
                    created_at=now,
                )
            )
            relevant_topics.append(t)
            all_topics.append(t)

        for i in range(40):
            t = await pg_storage.create_topic(
                Topic(
                    id=uuid4(),
                    tenant_id=tenant.id,
                    name=f"Noise #{i}",
                    prompt=f"{noise_prompts[i % len(noise_prompts)]} #{i}",
                    status=TopicStatus.ACTIVE,
                    created_at=now,
                )
            )
            noise_topics.append(t)
            all_topics.append(t)

        embeddings = await embedder.embed_texts([t.prompt for t in all_topics])
        for t, vec in zip(all_topics, embeddings, strict=True):
            assert len(vec) == CENTROID_DIM
            await qdrant_adapter.upsert_topic_vector(
                t.id,
                vec,
                tenant_id=tenant.id,
                source_ids=[src.id],
                domain_ids=[],
                pack_ids=[],
            )

        router = SemanticRouter(
            storage=pg_storage,
            queue=redis_queue,
            vector_store=qdrant_adapter,
            embedder=embedder,
            reranker=reranker,
            keyword_index=kw_index,
        )

        # Zero-keyword-overlap news (no "TSMC", "semiconductor", "manufacturing", "expansion")
        sighting = RawSighting(
            sighting_id=uuid4(),
            source_id=src.id,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            canonical_url="https://wire.example.com/articles/kaohsiung-gaa",
            raw_url="https://wire.example.com/articles/kaohsiung-gaa",
            title=(
                "Taiwanese contract chipmaker reports breakthrough gate-all-around "
                "lithography yields at Kaohsiung plant"
            ),
            snippet="",
            content_hash="f" * 64,
            entities=["Kaohsiung"],
            sighted_at=now,
        )

        result = await router.route_sighting(sighting)
        matched_ids = {m.topic.id for m in result.matches}
        relevant_ids = {t.id for t in relevant_topics}
        noise_ids = {t.id for t in noise_topics}

        # Must surpass K=50 cutoff and match all 60 relevant topics with 0 noise false positives!
        assert len(matched_ids & relevant_ids) == 60
        assert len(matched_ids & noise_ids) == 0
    finally:
        embedder.close()
        reranker.close()


async def test_concurrent_story_cluster_race_and_single_scrape_trigger(
    pg_storage: PostgresStorageAdapter,
    redis_queue: RedisStreamsQueueAdapter,
) -> None:
    """Review Focus #8: Concurrent StoryClusterEngine executions on real Postgres + Redis produce
    strictly 1 NEW_STORY + 1 STORY_CORROBORATED, 1 ScrapeTriggerEvent, and 0 FK errors."""
    from core.clustering.engine import StoryClusterEngine
    from core.matching.router import SemanticRouteResult, TopicMatchDecision
    from integrations.ml.onnx_embedder import OnnxEmbeddingAdapter

    cache_dir = os.environ.get("FASTEMBED_CACHE_PATH", r"D:\web-tracker\.cache\fastembed")
    embedder = OnnxEmbeddingAdapter(
        model_id="BAAI/bge-small-en-v1.5",
        cache_dir=cache_dir,
    )
    try:
        now = datetime.now(UTC)
        tenant, _ = await pg_storage.create_tenant_with_key(
            name="race-tenant", role=TenantRole.TENANT, key_hash="0" * 64
        )
        topic = await pg_storage.create_topic(
            Topic(
                id=uuid4(),
                tenant_id=tenant.id,
                name="TSMC N2",
                prompt="TSMC 2nm wafer fab milestone",
                created_at=now,
            )
        )
        hn_src = Source(
            id=uuid4(),
            name="HN",
            canonical_base_url="https://news.ycombinator.com/rss",
            domain="ycombinator.com",
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
        reuters_src = Source(
            id=uuid4(),
            name="Reuters",
            canonical_base_url="https://www.reuters.com/technology/rss",
            domain="reuters.com",
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
        await pg_storage.create_or_get_source(hn_src)
        await pg_storage.create_or_get_source(reuters_src)

        shared_url = "https://pr.tsmc.com/english/news/2nm-fab"
        title_hn = "TSMC reaches 70% N2 2nm trial wafer yield in Hsinchu"
        title_reuters = "TSMC hits 70% 2nm trial production yield at Hsinchu fab"
        vecs = await embedder.embed_texts([title_hn, title_reuters])

        engine = StoryClusterEngine(storage=pg_storage, queue=redis_queue)

        r1 = SemanticRouteResult(
            sighting=RawSighting(
                sighting_id=uuid4(),
                source_id=hn_src.id,
                tracking_mode=TrackingMode.FEED_DISCOVERY,
                canonical_url=shared_url,
                raw_url=shared_url,
                title=title_hn,
                snippet="Hsinchu Fab 20 milestone",
                content_hash="1" * 64,
                entities=["TSMC", "Hsinchu"],
                sighted_at=now,
            ),
            evaluated_text=title_hn,
            embedding=vecs[0],
            matches=[TopicMatchDecision(topic=topic, confidence=0.89, matched_tier=2)],
        )
        r2 = SemanticRouteResult(
            sighting=RawSighting(
                sighting_id=uuid4(),
                source_id=reuters_src.id,
                tracking_mode=TrackingMode.FEED_DISCOVERY,
                canonical_url=shared_url,
                raw_url=shared_url,
                title=title_reuters,
                snippet="Reuters confirms Hsinchu 2nm yield",
                content_hash="2" * 64,
                entities=["TSMC", "Hsinchu"],
                sighted_at=now,
            ),
            evaluated_text=title_reuters,
            embedding=vecs[1],
            matches=[TopicMatchDecision(topic=topic, confidence=0.87, matched_tier=2)],
        )

        res1, res2 = await asyncio.gather(
            engine.process_matches(r1),
            engine.process_matches(r2),
        )
        events = res1 + res2
        assert len(events) == 2
        assert {e.event_type for e in events} == {
            StoryEventType.NEW_STORY,
            StoryEventType.STORY_CORROBORATED,
        }
        assert events[0].scrape_trigger_id == events[1].scrape_trigger_id
        assert events[0].story_cluster_id == events[1].story_cluster_id

        # Verify Postgres tables and Redis stream counts
        async with pg_storage.engine.connect() as conn:
            cluster_cnt = await conn.scalar(select(func.count(StoryClusterRow.id)))
            trig_cnt = await conn.scalar(select(func.count(ScrapeTriggerRow.id)))
            ev_cnt = await conn.scalar(select(func.count(VerifiedMatchEventRow.id)))
            assert cluster_cnt == 1
            assert trig_cnt == 1
            assert ev_cnt == 2

        stream_msgs = await redis_queue.consume_group(
            "inofra:scrape_triggers", "test_group", "c1", count=10, block_ms=50
        )
        assert len(stream_msgs) == 1
        assert stream_msgs[0].payload["trigger_id"] == str(events[0].scrape_trigger_id)
    finally:
        embedder.close()
