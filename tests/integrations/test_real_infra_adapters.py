"""Real-infrastructure integration tests for Postgres 16, Redis 7, and Qdrant adapters."""

from __future__ import annotations

import asyncio
import math
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import redis.asyncio as aioredis
from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    CrawlFrontierPage,
    DomainSection,
    FrontierPageStatus,
    ScrapeTrigger,
    SeenItem,
    Source,
    SourcePack,
    SourceStatus,
    StoryEventType,
    TenantRole,
    Topic,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
    VerifiedMatchEvent,
)
from core.models.events import MatchEventMessage, ScrapeTriggerEvent
from integrations.queue.leases import DistributedLease
from integrations.queue.redis_streams import RedisPolitenessStore, RedisStreamsQueueAdapter
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://localhost:6333")
REPO_ROOT = Path(__file__).resolve().parents[2]


def _unit_vec(angle: float, dim: int = CENTROID_DIM) -> list[float]:
    vec = [0.0] * dim
    vec[0] = math.cos(angle)
    vec[1] = math.sin(angle)
    return vec


@pytest.fixture
async def pg_storage() -> PostgresStorageAdapter:
    key1 = Fernet.generate_key().decode("ascii")
    storage = PostgresStorageAdapter(
        DATABASE_URL,
        fernet=MultiFernet([Fernet(key1.encode("ascii"))]),
    )
    # Clean tables between tests while preserving schema from Alembic.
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
async def redis_client() -> aioredis.Redis:
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    await client.flushdb()
    try:
        yield client
    finally:
        await client.flushdb()
        await client.aclose()


@pytest.fixture
async def qdrant_adapter() -> QdrantVectorAdapter:
    adapter = QdrantVectorAdapter(QDRANT_URL)
    # Recreate collections cleanly for deterministic assertions.
    for name in ("inofra_topics", "inofra_domain_sections"):
        if await adapter.client.collection_exists(name):
            await adapter.client.delete_collection(name)
    await adapter.ensure_collections(CENTROID_DIM)
    try:
        yield adapter
    finally:
        await adapter.close()


# ---------------------------------------------------------------------------
# Postgres 16 + Alembic Tests
# ---------------------------------------------------------------------------


async def test_alembic_upgrade_head_and_schema_constraints() -> None:
    env = os.environ.copy()
    env["DATABASE_URL"] = DATABASE_URL
    proc = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"alembic failed:\n{proc.stdout}\n{proc.stderr}"

    engine = create_async_engine(DATABASE_URL)
    try:
        async with engine.connect() as conn:
            rows = (
                await conn.execute(
                    text(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = 'public'
                        """
                    )
                )
            ).scalars().all()
            expected_tables = {
                "tenants",
                "api_keys",
                "topics",
                "domains",
                "domain_sections",
                "sources",
                "crawl_frontier_pages",
                "source_packs",
                "source_pack_items",
                "topic_source_links",
                "seen_items",
                "story_clusters",
                "websub_pending_intents",
                "webhook_subscriptions",
                "scrape_triggers",
                "verified_match_events",
                "alert_feedback",
                "alembic_version",
            }
            assert expected_tables.issubset(set(rows))

            src_cols = (
                await conn.execute(
                    text(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = 'sources'
                        """
                    )
                )
            ).scalars().all()
            assert "owner_tenant_id" in src_cols
            assert "last_text_snapshot" in src_cols

            sec_cols = (
                await conn.execute(
                    text(
                        """
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_schema = 'public' AND table_name = 'domain_sections'
                        """
                    )
                )
            ).scalars().all()
            assert "source_id" not in sec_cols
    finally:
        await engine.dispose()


async def test_postgres_check_constraints_and_partial_unique_indexes(
    pg_storage: PostgresStorageAdapter,
) -> None:
    now = datetime.now(UTC)
    tenant, _ = await pg_storage.create_tenant_with_key(
        name="acme", role=TenantRole.TENANT, key_hash="a" * 64
    )
    domain, created = await pg_storage.get_or_create_domain("https://news.tsmc.com/press")
    assert created is True
    assert domain.root_domain == "tsmc.com"

    topic = await pg_storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="TSMC Fab",
            prompt="TSMC wafer fab expansion",
            keywords=["TSMC"],
            created_at=now,
        )
    )
    sections = await pg_storage.upsert_domain_sections(
        domain.id,
        [
            DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url="https://tsmc.com/press",
                url_prefix="https://tsmc.com/press",
                section_title="Press Releases",
                created_at=now,
            ),
            DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url="https://tsmc.com/investor",
                url_prefix="https://tsmc.com/investor",
                section_title="Investor Relations",
                created_at=now,
            ),
        ],
    )
    pack, _ = await pg_storage.create_pack(
        SourcePack(
            id=uuid4(),
            name="Semis",
            is_global=False,
            tenant_id=tenant.id,
            created_at=now,
        ),
        domain_ids=[domain.id],
    )

    # Multiple sections under the SAME (topic_id, pack_id) must NOT collide.
    link_pack = await pg_storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=topic.id, pack_id=pack.id, created_at=now)
    )
    link_sec1 = await pg_storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=topic.id,
            domain_id=domain.id,
            section_id=sections[0].id,
            pack_id=pack.id,
            created_at=now,
        )
    )
    link_sec2 = await pg_storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=topic.id,
            domain_id=domain.id,
            section_id=sections[1].id,
            pack_id=pack.id,
            created_at=now,
        )
    )
    assert len({link_pack.id, link_sec1.id, link_sec2.id}) == 3

    # Duplicate (topic_id, pack_id) with null target columns MUST collide.
    with pytest.raises(IntegrityError):
        await pg_storage.add_topic_source_link(
            TopicSourceLink(id=uuid4(), topic_id=topic.id, pack_id=pack.id, created_at=now)
        )

    # Duplicate (topic_id, domain_id, section_id) MUST collide.
    with pytest.raises(IntegrityError):
        await pg_storage.add_topic_source_link(
            TopicSourceLink(
                id=uuid4(),
                topic_id=topic.id,
                domain_id=domain.id,
                section_id=sections[0].id,
                created_at=now,
            )
        )

    # ScrapeTrigger & VerifiedMatchEvent allow nullable source_id when domain_id is present.
    cluster, event_type, is_new = await pg_storage.cluster_and_record_match(
        topic_id=topic.id,
        tracking_mode=TrackingMode.PAGE_DIFF,
        canonical_url="https://tsmc.com/press/2026-fab",
        title="TSMC Fab Update",
        embedding=_unit_vec(0.1),
        entities=["TSMC"],
    )
    assert event_type == StoryEventType.PAGE_CHANGED
    assert is_new is True

    trigger = await pg_storage.record_scrape_trigger(
        ScrapeTrigger(
            id=uuid4(),
            dedup_key="b" * 64,
            canonical_url="https://tsmc.com/press/2026-fab",
            trigger_reason="PAGE_CHANGED",
            content_hash="c" * 64,
            diff_summary="+ added line",
            source_id=None,
            domain_id=domain.id,
            created_at=now,
        )
    )
    assert trigger.source_id is None
    assert trigger.domain_id == domain.id

    event = await pg_storage.record_verified_match_event(
        VerifiedMatchEvent(
            id=uuid4(),
            tenant_id=tenant.id,
            topic_id=topic.id,
            source_id=None,
            domain_id=domain.id,
            section_id=sections[0].id,
            story_cluster_id=cluster.id,
            scrape_trigger_id=trigger.id,
            event_type=StoryEventType.PAGE_CHANGED,
            canonical_url="https://tsmc.com/press/2026-fab",
            title="TSMC Fab Update",
            diff_summary="+ added line",
            confidence=0.95,
            matched_tier=2,
            matched_keywords=["TSMC"],
            created_at=now,
        )
    )
    assert event.source_id is None

    # DB-level CHECK (source_id IS NOT NULL OR domain_id IS NOT NULL) rejects both NULL.
    async with pg_storage.engine.begin() as conn:
        with pytest.raises(IntegrityError):
            await conn.execute(
                text(
                    """
                    INSERT INTO scrape_triggers (
                        id, dedup_key, canonical_url, trigger_reason, source_id, domain_id
                    ) VALUES (:id, :dk, :url, 'NEW_URL', NULL, NULL)
                    """
                ),
                {"id": uuid4(), "dk": "d" * 64, "url": "https://example.com/x"},
            )


async def test_postgres_section_activation_deactivation_and_domain_topics(
    pg_storage: PostgresStorageAdapter,
) -> None:
    now = datetime.now(UTC)
    tenant, _ = await pg_storage.create_tenant_with_key(
        name="t1", role=TenantRole.TENANT, key_hash="e" * 64
    )
    domain, _ = await pg_storage.get_or_create_domain("tsmc.com")
    sec = (
        await pg_storage.upsert_domain_sections(
            domain.id,
            [
                DomainSection(
                    id=uuid4(),
                    domain_id=domain.id,
                    parent_url="https://tsmc.com/news",
                    url_prefix="https://tsmc.com/news",
                    section_title="TSMC News",
                    created_at=now,
                )
            ],
        )
    )[0]
    assert sec.activation_state == ActivationState.DORMANT

    active_sec, src, created = await pg_storage.activate_section_and_ensure_source(sec.id)
    assert created is True
    assert active_sec.activation_state == ActivationState.ACTIVE
    assert src.status == SourceStatus.PROBING
    assert src.section_id == sec.id

    looked_up = await pg_storage.get_source_by_section_id(sec.id)
    assert looked_up is not None
    assert looked_up.id == src.id

    # Second activation reuses existing source.
    _, src_again, created_again = await pg_storage.activate_section_and_ensure_source(sec.id)
    assert created_again is False
    assert src_again.id == src.id

    # Subscribe active + paused topics to the domain.
    active_topic = await pg_storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Active Topic",
            prompt="TSMC news",
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
    )
    paused_topic = await pg_storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Paused Topic",
            prompt="TSMC paused",
            status=TopicStatus.PAUSED,
            created_at=now,
        )
    )
    await pg_storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=active_topic.id, domain_id=domain.id, created_at=now)
    )
    await pg_storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=paused_topic.id, domain_id=domain.id, created_at=now)
    )
    subscribed = await pg_storage.list_topics_subscribed_to_domain(domain.id)
    assert [t.id for t in subscribed] == [active_topic.id]

    sec_link = await pg_storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=active_topic.id,
            domain_id=domain.id,
            section_id=sec.id,
            created_at=now,
        )
    )
    # Still referenced -> cannot deactivate.
    assert await pg_storage.deactivate_unused_surface(src.id) is False

    await pg_storage.remove_topic_source_link(active_topic.id, sec_link.id)
    assert await pg_storage.deactivate_unused_surface(src.id) is True

    refreshed_src = await pg_storage.get_source(src.id)
    assert refreshed_src is not None
    assert refreshed_src.status == SourceStatus.DORMANT
    sections_after = await pg_storage.list_domain_sections(domain.id, tenant_id=None, is_admin=True)
    assert sections_after[0][0].activation_state == ActivationState.DORMANT


async def test_postgres_multifernet_rotation_and_source_ownership(
    pg_storage: PostgresStorageAdapter,
) -> None:
    key_old = Fernet.generate_key()
    key_new = Fernet.generate_key()
    old_storage = PostgresStorageAdapter(DATABASE_URL, fernet=MultiFernet([Fernet(key_old)]))
    rotated_storage = PostgresStorageAdapter(
        DATABASE_URL, fernet=MultiFernet([Fernet(key_new), Fernet(key_old)])
    )
    new_only_storage = PostgresStorageAdapter(DATABASE_URL, fernet=MultiFernet([Fernet(key_new)]))
    try:
        ct_old = old_storage.encrypt_secret("super-secret-hmac")
        assert rotated_storage.decrypt_secret(ct_old) == "super-secret-hmac"
        ct_new = rotated_storage.encrypt_secret("super-secret-hmac")
        assert new_only_storage.decrypt_secret(ct_new) == "super-secret-hmac"
    finally:
        await old_storage.close()
        await rotated_storage.close()
        await new_only_storage.close()

    now = datetime.now(UTC)
    t1, _ = await pg_storage.create_tenant_with_key(
        name="t1", role=TenantRole.TENANT, key_hash="1" * 64
    )
    t2, _ = await pg_storage.create_tenant_with_key(
        name="t2", role=TenantRole.TENANT, key_hash="2" * 64
    )
    s1, _ = await pg_storage.create_or_get_source(
        Source(
            id=uuid4(),
            owner_tenant_id=t1.id,
            name="Private Hook",
            canonical_base_url="https://private.example.com/hook",
            domain="example.com",
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
    )
    assert len(await pg_storage.list_sources_for_tenant(t1.id, is_admin=False)) == 1
    assert len(await pg_storage.list_sources_for_tenant(t2.id, is_admin=False)) == 0
    assert len(await pg_storage.list_sources_for_tenant(t2.id, is_admin=True)) == 1
    assert (await pg_storage.get_source(s1.id)).owner_tenant_id == t1.id


async def test_postgres_frontier_short_tx_lease_and_clear(
    pg_storage: PostgresStorageAdapter,
) -> None:
    now = datetime.now(UTC)
    tenant, _ = await pg_storage.create_tenant_with_key(
        name="t1", role=TenantRole.TENANT, key_hash="f" * 64
    )
    linked_dom, _ = await pg_storage.get_or_create_domain("linked.org")
    unlinked_dom, _ = await pg_storage.get_or_create_domain("unlinked.net")
    topic = await pg_storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Linked",
            prompt="linked domain",
            created_at=now,
        )
    )
    await pg_storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=topic.id, domain_id=linked_dom.id, created_at=now)
    )

    due = now - timedelta(seconds=10)
    added = await pg_storage.enqueue_frontier_pages(
        [
            CrawlFrontierPage(
                id=uuid4(),
                domain_id=linked_dom.id,
                canonical_url="https://linked.org/page-1",
                next_check_at=due,
                created_at=now,
            ),
            CrawlFrontierPage(
                id=uuid4(),
                domain_id=unlinked_dom.id,
                canonical_url="https://unlinked.net/page-1",
                next_check_at=due,
                created_at=now,
            ),
        ]
    )
    assert added == 2

    batch1 = await pg_storage.claim_frontier_batch(limit=10, lease_seconds=60)
    assert len(batch1) == 1
    assert batch1[0].domain_id == linked_dom.id
    assert batch1[0].leased_until is not None and batch1[0].leased_until > now

    # Already leased -> second claim returns empty.
    assert await pg_storage.claim_frontier_batch(limit=10, lease_seconds=60) == []

    updated = batch1[0].model_copy(
        update={
            "etag": '"v2"',
            "content_hash": "9" * 64,
            "last_text_snapshot": b"hello frontier",
            "status": FrontierPageStatus.FETCHED,
            "next_check_at": now - timedelta(seconds=1),
        }
    )
    await pg_storage.update_frontier_page_after_fetch(updated)

    # Lease cleared -> eligible again when next_check_at <= now.
    batch2 = await pg_storage.claim_frontier_batch(limit=10, lease_seconds=60)
    assert len(batch2) == 1
    assert batch2[0].etag == '"v2"'
    assert batch2[0].last_text_snapshot == b"hello frontier"


async def test_postgres_concurrent_advisory_lock_clustering_and_trigger_dedup(
    pg_storage: PostgresStorageAdapter,
) -> None:
    now = datetime.now(UTC)
    tenant, _ = await pg_storage.create_tenant_with_key(
        name="t1", role=TenantRole.TENANT, key_hash="7" * 64
    )
    src1, _ = await pg_storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="HN",
            canonical_base_url="https://hn.example.com",
            domain="example.com",
            created_at=now,
        )
    )
    src2, _ = await pg_storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="Reuters",
            canonical_base_url="https://reuters.example.com",
            domain="example.com",
            created_at=now,
        )
    )
    topic = await pg_storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Semiconductors",
            prompt="TSMC CoWoS packaging capacity",
            created_at=now,
        )
    )

    emb1 = _unit_vec(0.20)
    emb2 = _unit_vec(0.22)  # cosine ~ 0.9998 >= 0.88

    r1, r2 = await asyncio.gather(
        pg_storage.cluster_and_record_match(
            topic_id=topic.id,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            canonical_url="https://news.example.com/tsmc-1",
            title="TSMC expands CoWoS",
            embedding=emb1,
            entities=["TSMC", "CoWoS"],
        ),
        pg_storage.cluster_and_record_match(
            topic_id=topic.id,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            canonical_url="https://reuters.example.com/tsmc-2",
            title="TSMC boosts CoWoS packaging",
            embedding=emb2,
            entities=["TSMC", "CoWoS"],
        ),
    )
    event_types = sorted([r1[1].value, r2[1].value])
    assert event_types == ["NEW_STORY", "STORY_CORROBORATED"]
    assert {r1[2], r2[2]} == {True, False}
    assert r1[0].id == r2[0].id
    corroborated = r1[0] if r1[0].source_count >= r2[0].source_count else r2[0]
    assert corroborated.source_count == 2

    # Concurrent idempotent record_scrape_trigger on same dedup_key.
    shared_dk = "8" * 64
    trig_a = ScrapeTrigger(
        id=uuid4(),
        dedup_key=shared_dk,
        canonical_url="https://news.example.com/tsmc-1",
        trigger_reason="NEW_URL",
        source_id=src1.id,
        created_at=now,
    )
    trig_b = ScrapeTrigger(
        id=uuid4(),
        dedup_key=shared_dk,
        canonical_url="https://news.example.com/tsmc-1",
        trigger_reason="NEW_URL",
        source_id=src2.id,
        created_at=now,
    )
    saved_a, saved_b = await asyncio.gather(
        pg_storage.record_scrape_trigger(trig_a),
        pg_storage.record_scrape_trigger(trig_b),
    )
    assert saved_a.id == saved_b.id

    # Seen items bulk insert deduplicates.
    inserted = await pg_storage.bulk_insert_seen_items(
        src1.id,
        [
            SeenItem(
                source_id=src1.id,
                canonical_url="https://news.example.com/tsmc-1",
                content_hash="a" * 64,
                first_seen_at=now,
            ),
            SeenItem(
                source_id=src1.id,
                canonical_url="https://news.example.com/tsmc-2",
                content_hash="b" * 64,
                first_seen_at=now,
            ),
        ],
    )
    assert inserted == {"https://news.example.com/tsmc-1", "https://news.example.com/tsmc-2"}
    inserted_again = await pg_storage.bulk_insert_seen_items(
        src1.id,
        [
            SeenItem(
                source_id=src1.id,
                canonical_url="https://news.example.com/tsmc-1",
                content_hash="a" * 64,
                first_seen_at=now,
            )
        ],
    )
    assert inserted_again == set()


# ---------------------------------------------------------------------------
# Redis 7 Streams, XAUTOCLAIM, Lua Dedup, Fenced Leases & Politeness Tests
# ---------------------------------------------------------------------------


async def test_redis_streams_xautoclaim_dlq_and_replay(redis_client: aioredis.Redis) -> None:
    queue = RedisStreamsQueueAdapter(redis_client)
    stream = "inofra:raw_sightings"
    group = "matcher_workers"

    await queue.publish(stream, {"sighting": "s1"})
    batch = await queue.consume_group(stream, group, "worker-dead", count=10, block_ms=50)
    assert len(batch) == 1
    assert batch[0].payload == {"sighting": "s1"}

    # Simulate crash: worker-dead does not ack; worker-alive reclaims after min_idle_ms.
    await asyncio.sleep(0.08)
    reclaimed_1 = await queue.reclaim_stalled(
        stream, group, "worker-alive", min_idle_ms=40, count=10
    )
    assert len(reclaimed_1) == 1
    assert reclaimed_1[0].message_id == batch[0].message_id
    assert reclaimed_1[0].delivery_count >= 2

    # Second reclaim bumps delivery_count > max_retries (=2), so move to .dlq.
    await asyncio.sleep(0.08)
    reclaimed_2 = await queue.reclaim_stalled(
        stream, group, "worker-alive-2", min_idle_ms=40, count=10
    )
    assert len(reclaimed_2) == 1
    assert reclaimed_2[0].delivery_count > 2

    dlq_id = await queue.move_to_dlq(stream, group, reclaimed_2[0], error="max_retries exceeded")
    assert dlq_id

    # Original PEL is now clean.
    assert await queue.reclaim_stalled(stream, group, "worker-alive-3", min_idle_ms=0) == []

    dlq_items = await queue.list_dlq(stream)
    assert len(dlq_items) == 1
    assert dlq_items[0].payload["error"] == "max_retries exceeded"

    replayed = await queue.replay_dlq(stream)
    assert replayed == 1
    assert await queue.list_dlq(stream) == []

    replayed_batch = await queue.consume_group(stream, group, "worker-alive", count=10, block_ms=50)
    assert len(replayed_batch) == 1
    assert replayed_batch[0].payload == {"sighting": "s1"}
    await queue.ack(stream, group, replayed_batch[0].message_id)


async def test_redis_atomic_lua_scrape_trigger_and_fenced_lease(
    redis_client: aioredis.Redis,
) -> None:
    queue = RedisStreamsQueueAdapter(redis_client)
    now = datetime.now(UTC)
    dedup_key = "c" * 64
    ev1 = ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key=dedup_key,
        canonical_url="https://example.com/article",
        trigger_reason="NEW_URL",
        source_id=uuid4(),
        created_at=now,
    )
    ev2 = ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key=dedup_key,
        canonical_url="https://example.com/article",
        trigger_reason="NEW_URL",
        source_id=uuid4(),
        created_at=now,
    )

    res1, res2 = await asyncio.gather(
        queue.claim_and_publish_scrape_trigger(dedup_key=dedup_key, candidate_trigger=ev1),
        queue.claim_and_publish_scrape_trigger(dedup_key=dedup_key, candidate_trigger=ev2),
    )
    assert {res1[0], res2[0]} == {True, False}
    assert res1[1] == res2[1]
    assert await redis_client.xlen("inofra:scrape_triggers") == 1

    # Fenced DistributedLease
    lease_a = DistributedLease(redis_client, "lease:stream:test", ttl_ms=150)
    lease_b = DistributedLease(redis_client, "lease:stream:test", ttl_ms=500)
    assert await lease_a.acquire() is True
    assert await lease_b.acquire() is False

    # Let lease_a expire, then lease_b acquires.
    await asyncio.sleep(0.20)
    assert await lease_b.acquire() is True

    # Stale owner token cannot renew or release lease_b's lock.
    assert await lease_a.renew() is False
    assert await lease_a.release() is False
    assert await lease_b.renew() is True
    assert await lease_b.release() is True


async def test_redis_cache_getdel_kw_pubsub_sse_and_politeness(
    redis_client: aioredis.Redis,
) -> None:
    queue = RedisStreamsQueueAdapter(redis_client)

    await queue.cache_set("inofra:sse_ticket:tok1", '{"tenant_id":"x"}', ttl_sec=60)
    assert await queue.cache_getdel("inofra:sse_ticket:tok1") == '{"tenant_id":"x"}'
    assert await queue.cache_getdel("inofra:sse_ticket:tok1") is None

    assert await queue.get_kw_version("source:1") == 0
    assert await queue.incr_kw_version("source:1") == 1
    assert await queue.incr_kw_version("source:1") == 2

    # SSE Pub/Sub roundtrip
    tenant_id = uuid4()
    received_sse: list[MatchEventMessage] = []

    async def _listen_sse() -> None:
        async for msg in queue.subscribe_sse_events(tenant_id):
            received_sse.append(msg)
            break

    task = asyncio.create_task(_listen_sse())
    await asyncio.sleep(0.05)
    evt = MatchEventMessage(
        id=uuid4(),
        tenant_id=tenant_id,
        topic_id=uuid4(),
        source_id=uuid4(),
        story_cluster_id=uuid4(),
        scrape_trigger_id=uuid4(),
        event_type=StoryEventType.NEW_STORY,
        canonical_url="https://example.com/news",
        title="TSMC news",
        confidence=0.91,
        matched_tier=2,
        created_at=datetime.now(UTC),
    )
    await queue.publish_sse_event(tenant_id, evt)
    await asyncio.wait_for(task, timeout=2.0)
    assert len(received_sse) == 1
    assert received_sse[0].id == evt.id

    # RedisPolitenessStore
    store = RedisPolitenessStore(redis_client)
    t1 = await store.acquire_domain_slot("example.com", max_concurrency=1, ttl_sec=10)
    assert t1 is not None
    assert await store.acquire_domain_slot("example.com", max_concurrency=1, ttl_sec=10) is None
    await store.release_domain_slot("example.com", t1)
    t2 = await store.acquire_domain_slot("example.com", max_concurrency=1, ttl_sec=10)
    assert t2 is not None
    await store.release_domain_slot("example.com", t2)

    ok1, _ = await store.consume_rate_token("example.com", rpm=2)
    ok2, _ = await store.consume_rate_token("example.com", rpm=2)
    ok3, retry_after = await store.consume_rate_token("example.com", rpm=2)
    assert ok1 is True and ok2 is True and ok3 is False and retry_after >= 1

    until = datetime.now(UTC) + timedelta(seconds=15)
    await store.set_backoff_until("example.com", until)
    got_until = await store.get_backoff_until("example.com")
    assert got_until is not None and got_until > datetime.now(UTC)


# ---------------------------------------------------------------------------
# Qdrant Vector Adapter Tests
# ---------------------------------------------------------------------------


async def test_qdrant_75_topics_fanout_packs_and_domain_sections(
    qdrant_adapter: QdrantVectorAdapter,
) -> None:
    tenant_id = uuid4()
    source_id = uuid4()
    domain_id = uuid4()
    global_pack_id = uuid4()
    private_pack_id = uuid4()

    target_vec = _unit_vec(0.15)
    unrelated_vec = _unit_vec(2.8)

    matching_topic_ids: set[UUID] = set()
    # 25 via source_id, 25 via domain_id, 15 via global_pack_id, 10 via private_pack_id = 75
    for idx in range(75):
        tid = uuid4()
        matching_topic_ids.add(tid)
        if idx < 25:
            s_ids, d_ids, p_ids = [source_id], [], []
        elif idx < 50:
            s_ids, d_ids, p_ids = [], [domain_id], []
        elif idx < 65:
            s_ids, d_ids, p_ids = [], [], [global_pack_id]
        else:
            s_ids, d_ids, p_ids = [], [], [private_pack_id]

        await qdrant_adapter.upsert_topic_vector(
            tid,
            target_vec,
            tenant_id=tenant_id,
            source_ids=s_ids,
            domain_ids=d_ids,
            pack_ids=p_ids,
        )

    # Add 25 noise topics (different target or orthogonal embedding)
    other_source_id = uuid4()
    for idx in range(25):
        await qdrant_adapter.upsert_topic_vector(
            uuid4(),
            target_vec if idx < 15 else unrelated_vec,
            tenant_id=tenant_id,
            source_ids=[other_source_id],
            domain_ids=[],
            pack_ids=[],
        )

    matches = await qdrant_adapter.query_matching_topics(
        target_vec,
        source_id=source_id,
        domain_id=domain_id,
        pack_ids=[global_pack_id, private_pack_id],
        score_threshold=0.42,
        limit=1000,
        hnsw_ef=512,
    )
    matched_ids = {m.topic_id for m in matches}
    assert len(matched_ids) == 75
    assert matched_ids == matching_topic_ids

    # Deleting one topic removes it from future queries.
    victim = next(iter(matching_topic_ids))
    await qdrant_adapter.delete_topic_vector(victim)
    matches_after = await qdrant_adapter.query_matching_topics(
        target_vec,
        source_id=source_id,
        domain_id=domain_id,
        pack_ids=[global_pack_id, private_pack_id],
        score_threshold=0.42,
        limit=1000,
        hnsw_ef=512,
    )
    assert len(matches_after) == 74
    assert victim not in {m.topic_id for m in matches_after}

    # Domain sections indexing & query
    sec1_id = uuid4()
    sec2_id = uuid4()
    other_dom_id = uuid4()
    await qdrant_adapter.upsert_domain_section_vectors(
        [
            (sec1_id, domain_id, target_vec, {"title": "Press"}),
            (sec2_id, other_dom_id, target_vec, {"title": "Other"}),
        ]
    )
    sec_matches = await qdrant_adapter.query_domain_sections(
        domain_id, target_vec, score_threshold=0.35, limit=100
    )
    assert [m.section_id for m in sec_matches] == [sec1_id]
