"""v2 upgrade tests: targeted queries, poll leasing, webhook idempotency, worker health."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from cryptography.fernet import Fernet
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from api.auth import AuthContext, get_auth_context
from api.deps import ControlPlaneServices
from api.routes.admin import router as admin_router
from api.routes.ingest import router as ingest_router
from api.routes.topics import router as topics_router
from core.config import Settings
from core.domain_mapping.section_router import DomainSectionRouter
from core.models.domain import (
    DetectionLayer,
    Source,
    SourceStatus,
    StoryEventType,
    TenantRole,
    Topic,
    TopicSourceLink,
    TopicStatus,
    WebhookStatus,
    WebhookSubscription,
)
from core.models.events import MatchEventMessage
from core.ports.delivery import DeliveryResult
from core.ports.http import HttpResponse
from integrations.delivery.webhook import WebhookDispatcher
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter
from workers.delivery_worker import MATCH_EVENTS_STREAM, DeliveryWorker


def _make_settings() -> Settings:
    return Settings(
        WEBHOOK_ENCRYPTION_KEYS=Fernet.generate_key().decode("ascii"),
        INOFRA_CONTACT_EMAIL="test@inofra.local",
        PUBLIC_BASE_URL="http://localhost:8000",
    )


async def test_targeted_topic_lookup_and_scope_join() -> None:
    storage = FakeStorageAdapter()
    tenant_id = uuid4()
    source_id = uuid4()
    other_source_id = uuid4()
    now = datetime.now(UTC)

    t1 = Topic(
        id=uuid4(),
        tenant_id=tenant_id,
        name="AI Chips",
        prompt="AI chip announcements",
        keywords=["H200", "Blackwell"],
        status=TopicStatus.ACTIVE,
        created_at=now,
    )
    t2 = Topic(
        id=uuid4(),
        tenant_id=tenant_id,
        name="Paused Topic",
        prompt="Paused",
        keywords=["PausedKw"],
        status=TopicStatus.PAUSED,
        created_at=now,
    )
    t3 = Topic(
        id=uuid4(),
        tenant_id=tenant_id,
        name="Other Source Topic",
        prompt="Other",
        keywords=["OtherKw"],
        status=TopicStatus.ACTIVE,
        created_at=now,
    )
    for t in (t1, t2, t3):
        await storage.create_topic(t)

    await storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=t1.id, source_id=source_id, created_at=now)
    )
    await storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=t2.id, source_id=source_id, created_at=now)
    )
    await storage.add_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=t3.id, source_id=other_source_id, created_at=now)
    )

    by_ids = await storage.get_topics_by_ids([t1.id, t2.id])
    assert [t.id for t in by_ids] == [t1.id]

    scoped = await storage.list_keyword_topics_for_scope(kind="source", target_id=source_id)
    assert scoped == {t1.id: ["H200", "Blackwell"]}


async def test_claim_due_sources_batch_prevents_double_polling() -> None:
    storage = FakeStorageAdapter()
    now = datetime.now(UTC)
    src = Source(
        id=uuid4(),
        name="Due Source",
        canonical_base_url="https://example.com/feed.xml",
        domain="example.com",
        active_method=DetectionLayer.L3_FEED,
        status=SourceStatus.HEALTHY,
        next_poll_at=now - timedelta(seconds=10),
        created_at=now,
    )
    await storage.create_or_get_source(src)

    first_claim = await storage.claim_due_sources_batch(now, limit=10, lease_seconds=120)
    assert len(first_claim) == 1
    assert first_claim[0].leased_until is not None

    # A second concurrent poller replica gets zero overlapping sources while lease is active
    second_claim = await storage.claim_due_sources_batch(now, limit=10, lease_seconds=120)
    assert second_claim == []

    # After lease expires, it becomes claimable again
    after_expiry = await storage.claim_due_sources_batch(
        now + timedelta(seconds=121), limit=10, lease_seconds=120
    )
    assert len(after_expiry) == 1


async def test_webhook_dispatcher_respects_total_elapsed_budget() -> None:
    storage = FakeStorageAdapter()
    now = datetime.now(UTC)
    sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=uuid4(),
        target_url="https://hooks.example.com/events",
        secret_encrypted=storage.encrypt_secret("topsecret"),
        event_types=[StoryEventType.NEW_STORY],
        status=WebhookStatus.ACTIVE,
        created_at=now,
    )
    await storage.create_webhook(sub)

    class Always503Http:
        def __init__(self) -> None:
            self.calls = 0

        async def request(self, *args, **kwargs) -> HttpResponse:
            self.calls += 1
            return HttpResponse(
                url="https://hooks.example.com/events",
                status_code=503,
                headers={},
                body=b"unavailable",
            )

    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    http = Always503Http()
    dispatcher = WebhookDispatcher(
        http_client=http,  # type: ignore[arg-type]
        storage=storage,
        max_retries=5,
        base_backoff_sec=0.05,
        max_backoff_sec=0.05,
        max_total_elapsed_sec=1.0,
        sleep_fn=fake_sleep,
    )
    res = await dispatcher.dispatch(
        sub,
        event_id=uuid4(),
        event_type="NEW_STORY",
        payload={"ok": True},
    )
    assert not res.succeeded
    assert http.calls == 6
    assert all(s <= 1.0 for s in sleeps)


async def test_delivery_worker_idempotent_per_subscription_on_replay() -> None:
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    tenant_id = uuid4()
    topic_id = uuid4()
    now = datetime.now(UTC)

    sub_ok = WebhookSubscription(
        id=uuid4(),
        tenant_id=tenant_id,
        target_url="https://ok.example.com/hook",
        secret_encrypted=storage.encrypt_secret("s1"),
        event_types=[StoryEventType.NEW_STORY],
        status=WebhookStatus.ACTIVE,
        created_at=now,
    )
    sub_flaky = WebhookSubscription(
        id=uuid4(),
        tenant_id=tenant_id,
        target_url="https://flaky.example.com/hook",
        secret_encrypted=storage.encrypt_secret("s2"),
        event_types=[StoryEventType.NEW_STORY],
        status=WebhookStatus.ACTIVE,
        created_at=now,
    )
    await storage.create_webhook(sub_ok)
    await storage.create_webhook(sub_flaky)

    calls: dict[str, int] = {str(sub_ok.id): 0, str(sub_flaky.id): 0}
    flaky_should_succeed = False

    class FlakyDispatcher:
        async def dispatch(self, subscription, *, event_id, event_type, payload) -> DeliveryResult:
            calls[str(subscription.id)] += 1
            if subscription.id == sub_flaky.id and not flaky_should_succeed:
                return DeliveryResult(succeeded=False, status_code=503, error="http_503")
            return DeliveryResult(succeeded=True, status_code=200)

    worker = DeliveryWorker(
        queue=queue,
        storage=storage,
        dispatcher=FlakyDispatcher(),  # type: ignore[arg-type]
    )

    event = MatchEventMessage(
        id=uuid4(),
        tenant_id=tenant_id,
        topic_id=topic_id,
        story_cluster_id=uuid4(),
        scrape_trigger_id=uuid4(),
        source_id=uuid4(),
        event_type=StoryEventType.NEW_STORY,
        title="Test Story",
        canonical_url="https://news.example.com/story-1",
        confidence=0.92,
        matched_tier=2,
        created_at=now,
    )
    await queue.publish(MATCH_EVENTS_STREAM, event.model_dump(mode="json"))

    # First pass: sub_ok succeeds, sub_flaky fails -> event moves to DLQ
    await worker.process_once()
    assert calls[str(sub_ok.id)] == 1
    assert calls[str(sub_flaky.id)] == 1

    # Replay DLQ after sub_flaky recovers: sub_ok MUST NOT receive a duplicate!
    flaky_should_succeed = True
    replayed = await queue.replay_dlq(MATCH_EVENTS_STREAM)
    assert replayed == 1
    await worker.process_once()
    assert calls[str(sub_ok.id)] == 1
    assert calls[str(sub_flaky.id)] == 2


async def test_websub_fails_closed_without_secret_and_admin_workers_endpoint() -> None:
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    settings = _make_settings()
    vector_store = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    now = datetime.now(UTC)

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
    admin_tenant_id = uuid4()
    app.dependency_overrides[get_auth_context] = lambda: AuthContext(
        tenant_id=admin_tenant_id,
        role=TenantRole.ADMIN,
        llm_daily_quota=100,
        auth_method="standalone_key",
    )
    app.include_router(ingest_router)
    app.include_router(admin_router)
    app.include_router(topics_router)

    # Create a WebSub source with NO ingest_secret_encrypted
    ws_source = Source(
        id=uuid4(),
        name="Unsigned WebSub",
        canonical_base_url="https://blog.example.com/atom.xml",
        domain="blog.example.com",
        active_method=DetectionLayer.L1_WEBSUB,
        ingest_secret_encrypted=None,
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    await storage.create_or_get_source(ws_source)

    # Seed one alive worker heartbeat in Redis cache
    await queue.cache_set(
        "inofra:worker:heartbeat:poller",
        json.dumps(
            {
                "role": "poller",
                "consumer": "poller-1",
                "pid": 12345,
                "updated_at": now.isoformat(),
            }
        ),
        ttl_sec=45,
    )

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # WebSub without secret MUST fail closed (401)
        resp = await client.post(
            f"/v1/ingest/websub/{ws_source.id}",
            content=b'{"url": "https://blog.example.com/p1", "title": "Hi"}',
            headers={"Content-Type": "application/json"},
        )
        assert resp.status_code == 401

        # /v1/admin/workers returns all 5 roles with poller alive=True and others alive=False
        w_resp = await client.get("/v1/admin/workers")
        assert w_resp.status_code == 200
        workers = {w["role"]: w for w in w_resp.json()["workers"]}
        assert set(workers.keys()) == {"probe", "poller", "matcher", "stream", "delivery"}
        assert workers["poller"]["alive"] is True
        assert workers["poller"]["pid"] == 12345
        assert workers["matcher"]["alive"] is False

        # Admin queue list & purge
        await queue.publish(
            "inofra:probe_jobs", {"source_id": str(ws_source.id), "job_type": "PROBE_SOURCE"}
        )
        q_resp = await client.get("/v1/admin/queues")
        assert q_resp.status_code == 200
        probe_q = next(q for q in q_resp.json()["queues"] if q["stream"] == "inofra:probe_jobs")
        assert probe_q["length"] == 1

        p_resp = await client.post("/v1/admin/queues/inofra:probe_jobs/purge")
        assert p_resp.status_code == 200
        assert p_resp.json()["purged_count"] == 1
        assert await queue.stream_length("inofra:probe_jobs") == 0

        # Deleting a topic purges unused source jobs from the queue
        t = Topic(
            id=uuid4(),
            tenant_id=admin_tenant_id,
            name="Temp Topic",
            prompt="Temp",
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
        await storage.create_topic(t)
        await storage.add_topic_source_link(
            TopicSourceLink(id=uuid4(), topic_id=t.id, source_id=ws_source.id, created_at=now)
        )
        await queue.publish(
            "inofra:probe_jobs", {"source_id": str(ws_source.id), "job_type": "PROBE_SOURCE"}
        )
        del_resp = await client.delete(f"/v1/topics/{t.id}")
        assert del_resp.status_code == 204
        assert await queue.stream_length("inofra:probe_jobs") == 0
