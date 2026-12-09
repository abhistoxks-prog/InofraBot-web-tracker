"""TDD tests for the Manager Agent: TrackingPlanner, SystemAuditor, guardrails, and API."""

from __future__ import annotations

import pytest

from core.manager.planner import plan_tracking


def test_planner_routes_known_aggregators_to_direct_url() -> None:
    plan = plan_tracking(
        prompt="Track Nano Banana 3 updates",
        target="news.ycombinator.com",
    )
    assert plan.strategy == "DIRECT_URL"
    assert plan.normalized_target == "https://news.ycombinator.com/"
    assert plan.root_domain == "ycombinator.com"
    assert plan.derived_name == "Track Nano Banana 3 updates"


def test_planner_routes_specific_paths_and_feeds_to_direct_url() -> None:
    feed_plan = plan_tracking(
        prompt="Track OpenAI releases",
        target="https://openai.com/news/rss.xml",
    )
    assert feed_plan.strategy == "DIRECT_URL"
    assert feed_plan.normalized_target == "https://openai.com/news/rss.xml"

    blog_plan = plan_tracking(
        prompt="Track Google AI blog",
        target="https://blog.google/technology/ai/",
    )
    assert blog_plan.strategy == "DIRECT_URL"
    assert blog_plan.normalized_target == "https://blog.google/technology/ai"


def test_planner_routes_bare_company_domain_to_domain_map() -> None:
    plan = plan_tracking(
        prompt="Track OpenAI model releases and API updates",
        target="openai.com",
    )
    assert plan.strategy == "DOMAIN_MAP"
    assert plan.root_domain == "openai.com"
    assert plan.normalized_target == "https://openai.com/"


def test_planner_respects_explicit_mode_override() -> None:
    plan = plan_tracking(
        prompt="Track OpenAI homepage only",
        target="openai.com",
        mode_override="DIRECT_URL",
        custom_name="OpenAI Home",
    )
    assert plan.strategy == "DIRECT_URL"
    assert plan.derived_name == "OpenAI Home"


def test_planner_rejects_empty_or_unsafe_scheme_inputs() -> None:
    with pytest.raises(ValueError):
        plan_tracking(prompt="", target="openai.com")
    with pytest.raises(ValueError):
        plan_tracking(prompt="Track AI", target="javascript:alert(1)")
    with pytest.raises(ValueError):
        plan_tracking(prompt="Track AI", target="   ")


async def test_auditor_detects_incidents_auto_reprobes_with_cooldown_and_never_deletes() -> None:
    from datetime import UTC, datetime, timedelta
    from unittest.mock import AsyncMock
    from uuid import uuid4

    from core.manager.auditor import SystemAuditor
    from core.models.domain import DetectionLayer, Source, SourceStatus
    from core.ports.queue import StreamMessage
    from tests.fakes.queue import FakeQueueAdapter
    from tests.fakes.storage import FakeStorageAdapter

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    now = datetime.now(UTC)

    # Guardrail spies: must NEVER be called by Manager
    storage.delete_source = AsyncMock(  # type: ignore[method-assign]
        side_effect=AssertionError("Manager must never delete sources")
    )
    storage.delete_topic = AsyncMock(  # type: ignore[method-assign]
        side_effect=AssertionError("Manager must never delete topics")
    )
    queue.purge_stream = AsyncMock(  # type: ignore[method-assign]
        side_effect=AssertionError("Manager must never purge queues")
    )

    # Only 2 of 5 workers alive
    await queue.cache_set("inofra:worker:heartbeat:probe", '{"role":"probe"}', ttl_sec=45)
    await queue.cache_set("inofra:worker:heartbeat:poller", '{"role":"poller"}', ttl_sec=45)

    # 1 DLQ message + degraded source with 4 consecutive failures
    await queue.move_to_dlq(
        "inofra:raw_sightings",
        "matcher_workers",
        StreamMessage(stream="inofra:raw_sightings", message_id="1-0", payload={"bad": True}),
        error="parse_error",
    )
    degraded = Source(
        id=uuid4(),
        name="Flaky Blog",
        canonical_base_url="https://flaky.example.com/feed.xml",
        domain="flaky.example.com",
        active_method=DetectionLayer.L3_FEED,
        status=SourceStatus.DEGRADED,
        consecutive_failures=4,
        created_at=now - timedelta(hours=2),
    )
    await storage.create_or_get_source(degraded)

    auditor = SystemAuditor(storage=storage, queue=queue, reprobe_cooldown_sec=1800)
    snap1 = await auditor.run_audit(auto_heal=True, now=now)

    assert snap1.healthy is False
    assert snap1.workers_alive == 2
    assert snap1.workers_total == 5
    categories = {inc.category for inc in snap1.incidents}
    assert {"worker_offline", "dlq_non_empty", "source_degraded"}.issubset(categories)
    assert len(snap1.auto_actions) == 1
    assert await queue.stream_length("inofra:probe_jobs") == 1

    # Second audit within cooldown must NOT enqueue a duplicate reprobe
    snap2 = await auditor.run_audit(auto_heal=True, now=now + timedelta(seconds=60))
    assert snap2.auto_actions == []
    assert await queue.stream_length("inofra:probe_jobs") == 1


async def test_auditor_builds_daily_digest_report() -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from core.manager.auditor import SystemAuditor
    from core.models.domain import (
        DetectionLayer,
        Source,
        SourceStatus,
        StoryEventType,
        Topic,
        TopicStatus,
        VerifiedMatchEvent,
    )
    from tests.fakes.queue import FakeQueueAdapter
    from tests.fakes.storage import FakeStorageAdapter

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    now = datetime.now(UTC)
    tenant_id = uuid4()

    for role in ("probe", "poller", "matcher", "stream", "delivery"):
        await queue.cache_set(f"inofra:worker:heartbeat:{role}", f'{{"role":"{role}"}}', ttl_sec=45)

    topic = Topic(
        id=uuid4(),
        tenant_id=tenant_id,
        name="AI Models",
        prompt="Track AI models",
        status=TopicStatus.ACTIVE,
        created_at=now - timedelta(hours=5),
    )
    await storage.create_topic(topic)

    src = Source(
        id=uuid4(),
        name="HN",
        canonical_base_url="https://news.ycombinator.com/",
        domain="ycombinator.com",
        active_method=DetectionLayer.L2_PUBLIC_API,
        status=SourceStatus.HEALTHY,
        created_at=now - timedelta(hours=5),
    )
    await storage.create_or_get_source(src)

    await storage.record_verified_match_event(
        VerifiedMatchEvent(
            id=uuid4(),
            tenant_id=tenant_id,
            topic_id=topic.id,
            story_cluster_id=uuid4(),
            scrape_trigger_id=uuid4(),
            source_id=src.id,
            event_type=StoryEventType.NEW_STORY,
            canonical_url="https://blog.google/nano-banana-3",
            title="Nano Banana 3",
            matched_tier=2,
            confidence=0.99,
            created_at=now - timedelta(hours=1),
        )
    )

    auditor = SystemAuditor(storage=storage, queue=queue)
    report = await auditor.build_daily_report(tenant_id=tenant_id, now=now)

    assert report.active_topics == 1
    assert report.total_sources == 1
    assert report.healthy_sources == 1
    assert report.degraded_sources == 0
    assert report.detections_last_24h == 1
    assert report.open_incidents == 0
    assert "1 active topic" in report.summary.lower()


async def test_manager_api_unified_track_and_audit_endpoints() -> None:
    from uuid import uuid4

    from cryptography.fernet import Fernet
    from fastapi import FastAPI
    from httpx import ASGITransport, AsyncClient

    from api.auth import AuthContext, get_auth_context
    from api.deps import ControlPlaneServices
    from api.routes.manager import router as manager_router
    from core.config import Settings
    from core.domain_mapping.section_router import DomainSectionRouter
    from core.models.domain import TenantRole
    from tests.fakes.ml import FakeEmbeddingAdapter
    from tests.fakes.queue import FakeQueueAdapter
    from tests.fakes.storage import FakeStorageAdapter
    from tests.fakes.vector import FakeVectorStoreAdapter

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector_store = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    settings = Settings(
        WEBHOOK_ENCRYPTION_KEYS=Fernet.generate_key().decode("ascii"),
        INOFRA_CONTACT_EMAIL="test@inofra.local",
        PUBLIC_BASE_URL="http://localhost:8000",
    )
    tenant_id = uuid4()

    app = FastAPI()
    app.state.services = ControlPlaneServices(
        settings=settings,
        storage=storage,
        queue=queue,
        vector_store=vector_store,
        embedder=embedder,
        section_router=DomainSectionRouter(
            storage=storage, queue=queue, vector_store=vector_store, embedder=embedder
        ),
    )
    app.dependency_overrides[get_auth_context] = lambda: AuthContext(
        tenant_id=tenant_id,
        role=TenantRole.ADMIN,
        llm_daily_quota=100,
        auth_method="standalone_key",
    )
    app.include_router(manager_router)

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. SSRF target rejected before creating any topic
        bad = await client.post(
            "/v1/track",
            json={"prompt": "Local secrets", "target": "http://127.0.0.1:8000/secret"},
        )
        assert bad.status_code == 422
        assert await storage.list_topics(tenant_id) == []

        # 2. Aggregator URL -> DIRECT_URL strategy
        r1 = await client.post(
            "/v1/track",
            json={
                "prompt": "Nano Banana 3 releases",
                "target": "https://93.184.216.34/news",
                "lookback_hours": 24,
            },
        )
        assert r1.status_code == 201
        d1 = r1.json()
        assert d1["plan"]["strategy"] == "DIRECT_URL"
        assert d1["source"] is not None
        assert d1["source"]["emit_recent_hours"] == 24
        assert await queue.stream_length("inofra:probe_jobs") == 1

        # 3. Manager status, audit, and daily report
        st = await client.get("/v1/manager/status")
        assert st.status_code == 200
        assert st.json()["workers_total"] == 5

        au = await client.post("/v1/manager/audit", json={"auto_heal": True})
        assert au.status_code == 200
        assert "incidents" in au.json()

        rep = await client.get("/v1/manager/report")
        assert rep.status_code == 200
        assert rep.json()["active_topics"] == 1


