"""Task 6 TDD: Online-learning feedback API & source intelligence endpoint."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from uuid import uuid4

import httpx
from cryptography.fernet import Fernet

from api.auth import hash_api_key
from api.main import create_app
from core.config import Settings
from core.models.domain import (
    SiteDnaType,
    Source,
    SourceStatus,
    StoryEventType,
    Tenant,
    TenantRole,
    Topic,
    TopicStatus,
    VerifiedMatchEvent,
)
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter


@asynccontextmanager
async def _authed_app() -> AsyncIterator[
    tuple[httpx.AsyncClient, FakeStorageAdapter, Tenant, dict[str, str]]
]:
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    raw_key = "inofra_feedback_test_key"
    tenant, _ = await storage.create_tenant_with_key(
        name="Inofra",
        role=TenantRole.ADMIN,
        key_hash=hash_api_key(raw_key),
        llm_daily_quota=50,
    )
    settings = Settings(
        DATABASE_URL="postgresql+asyncpg://inofra:inofra@localhost:5432/inofra",
        REDIS_URL="redis://localhost:6379/0",
        QDRANT_URL="http://localhost:6333",
        WEBHOOK_ENCRYPTION_KEYS=Fernet.generate_key().decode("ascii"),
        AUTH_MODE="standalone",
        INOFRA_CONTACT_EMAIL="test@inofra.local",
        PUBLIC_BASE_URL="http://localhost:8000",
    )
    app = create_app(
        settings=settings,
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=embedder,
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client, storage, tenant, {"Authorization": f"Bearer {raw_key}"}


async def test_feedback_api_updates_centroids_bandit_and_is_idempotent() -> None:
    async with _authed_app() as (client, storage, tenant, headers):
        now = datetime.now(UTC)
        source, _ = await storage.create_or_get_source(
            Source(
                id=uuid4(),
                name="OpenAI News",
                canonical_base_url="https://openai.com/news/rss.xml",
                domain="openai.com",
                site_dna=SiteDnaType.NEWSROOM,
                status=SourceStatus.HEALTHY,
                created_at=now,
            )
        )
        topic = await storage.create_topic(
            Topic(
                id=uuid4(),
                tenant_id=tenant.id,
                name="AI Launches",
                prompt="New AI model releases",
                status=TopicStatus.ACTIVE,
                created_at=now,
            )
        )
        event = await storage.record_verified_match_event(
            VerifiedMatchEvent(
                id=uuid4(),
                tenant_id=tenant.id,
                topic_id=topic.id,
                source_id=source.id,
                story_cluster_id=uuid4(),
                scrape_trigger_id=uuid4(),
                event_type=StoryEventType.NEW_STORY,
                canonical_url="https://openai.com/news/new-model",
                title="OpenAI Releases New Reasoning Model",
                snippet="Today we are launching our newest model for developers.",
                confidence=0.92,
                matched_tier=2,
                created_at=now,
            )
        )

        # First USEFUL feedback updates topic positive centroid + source bandit stats
        r1 = await client.post(
            f"/v1/events/{event.id}/feedback",
            json={
                "feedback_type": "USEFUL",
                "origin": "PIPELINE_AUTO",
                "reason": "card_published",
            },
            headers=headers,
        )
        assert r1.status_code == 201
        d1 = r1.json()
        assert d1["deduplicated"] is False
        assert d1["topic"]["positive_feedback_count"] == 1

        # Duplicate retry with same (event_id, origin) MUST NOT double-count
        r2 = await client.post(
            f"/v1/events/{event.id}/feedback",
            json={"feedback_type": "USEFUL", "origin": "PIPELINE_AUTO"},
            headers=headers,
        )
        assert r2.status_code == 201
        assert r2.json()["deduplicated"] is True
        assert r2.json()["topic"]["positive_feedback_count"] == 1

        # Source intelligence endpoint exposes Site DNA + bandit stats
        intel = await client.get(f"/v1/sources/{source.id}/intelligence", headers=headers)
        assert intel.status_code == 200
        body = intel.json()
        assert body["site_dna"] == "NEWSROOM"
        assert body["useful_events_count"] == 1
        assert body["bandit_alpha"] > 2.0
