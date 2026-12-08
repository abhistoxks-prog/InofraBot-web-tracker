"""Tests for Milestone M1: config, models, URL normalization, AST boundary, and fakes."""

from __future__ import annotations

import ast
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import numpy as np
import pytest
from cryptography.fernet import Fernet
from pydantic import ValidationError


def _make_centroid_bytes(seed: int = 1, dim: int = 384) -> bytes:
    rng = np.random.default_rng(seed)
    vec = rng.normal(size=dim).astype("<f4")
    norm = np.linalg.norm(vec)
    if norm > 0:
        vec = vec / norm
    return vec.astype("<f4").tobytes()


# ---------------------------------------------------------------------------
# 1. Fail-Fast Settings Validation
# ---------------------------------------------------------------------------


def test_settings_rejects_missing_or_invalid_webhook_keys() -> None:
    from core.config import Settings

    with pytest.raises(ValidationError):
        Settings(WEBHOOK_ENCRYPTION_KEYS="", _env_file=None)

    with pytest.raises(ValidationError):
        Settings(WEBHOOK_ENCRYPTION_KEYS="not-a-valid-fernet-key", _env_file=None)

    valid_key = Fernet.generate_key().decode("ascii")
    with pytest.raises(ValidationError):
        Settings(WEBHOOK_ENCRYPTION_KEYS=f"{valid_key},bad-key", _env_file=None)


def test_settings_accepts_multifernet_rotation_keys() -> None:
    from core.config import Settings

    k1 = Fernet.generate_key().decode("ascii")
    k2 = Fernet.generate_key().decode("ascii")
    settings = Settings(WEBHOOK_ENCRYPTION_KEYS=f" {k1} , {k2} ", _env_file=None)

    mf = settings.build_multifernet()
    token_from_old_key = Fernet(k2.encode("ascii")).encrypt(b"super-secret")
    assert mf.decrypt(token_from_old_key) == b"super-secret"

    rotated = mf.rotate(token_from_old_key)
    assert Fernet(k1.encode("ascii")).decrypt(rotated) == b"super-secret"


def test_settings_gateway_auth_mode_requires_shared_secret() -> None:
    from core.config import Settings

    k1 = Fernet.generate_key().decode("ascii")

    with pytest.raises(ValidationError):
        Settings(
            WEBHOOK_ENCRYPTION_KEYS=k1,
            AUTH_MODE="gateway",
            GATEWAY_SHARED_SECRET="",
            _env_file=None,
        )

    ok = Settings(
        WEBHOOK_ENCRYPTION_KEYS=k1,
        AUTH_MODE="gateway",
        GATEWAY_SHARED_SECRET="shared-hmac-secret",
        _env_file=None,
    )
    assert ok.AUTH_MODE == "gateway"
    assert ok.GATEWAY_SHARED_SECRET == "shared-hmac-secret"

    standalone = Settings(
        WEBHOOK_ENCRYPTION_KEYS=k1,
        AUTH_MODE="standalone",
        GATEWAY_SHARED_SECRET="",
        _env_file=None,
    )
    assert standalone.AUTH_MODE == "standalone"


def test_settings_validates_urls_email_cors_and_defaults() -> None:
    from core.config import Settings

    k1 = Fernet.generate_key().decode("ascii")

    with pytest.raises(ValidationError):
        Settings(WEBHOOK_ENCRYPTION_KEYS=k1, INOFRA_CONTACT_EMAIL="", _env_file=None)

    with pytest.raises(ValidationError):
        Settings(WEBHOOK_ENCRYPTION_KEYS=k1, PUBLIC_BASE_URL="ftp://invalid.local", _env_file=None)

    s = Settings(
        WEBHOOK_ENCRYPTION_KEYS=k1,
        PUBLIC_BASE_URL="https://tracker.inofra.io",
        CORS_ORIGINS="http://localhost:5173, https://app.inofra.io",
        _env_file=None,
    )
    assert s.cors_origins_list == ["http://localhost:5173", "https://app.inofra.io"]
    assert s.TIER1_COSINE_THRESHOLD == 0.42
    assert s.TIER1_QUERY_LIMIT == 1000
    assert s.TIER1_HNSW_EF == 512
    assert s.TIER2_PASS_THRESHOLD == 0.65
    assert s.TIER2_AMBIGUOUS_LOW == 0.35
    assert s.STORY_CLUSTER_COSINE_THRESHOLD == 0.88
    assert s.STORY_CLUSTER_WINDOW_HOURS == 72
    assert s.SECTION_ROUTE_THRESHOLD == 0.38
    assert s.MAX_LASTMOD_DIFFS_PER_POLL == 25
    assert s.ONNX_EXECUTOR_WORKERS == 2
    assert s.CPU_EXECUTOR_WORKERS == 4


# ---------------------------------------------------------------------------
# 2. Section 5 Pydantic v2 Models Roundtrip & Validators
# ---------------------------------------------------------------------------


def test_domain_models_roundtrip_and_invariants() -> None:
    from core.models.domain import (
        ActivationState,
        AlertFeedback,
        AlertFeedbackType,
        ApiKey,
        AuthContext,
        CrawlFrontierPage,
        DetectionLayer,
        Domain,
        DomainSection,
        ScrapeTrigger,
        SeenItem,
        Source,
        SourcePack,
        SourcePackItem,
        SourceStatus,
        StoryCluster,
        StoryEventType,
        Tenant,
        TenantRole,
        Topic,
        TopicSourceLink,
        TrackingMode,
        VerifiedMatchEvent,
        WebhookSubscription,
        WebSubPendingIntent,
    )

    now = datetime.now(UTC)

    # Non-circular invariant: DomainSection MUST NOT have source_id
    assert "source_id" not in DomainSection.model_fields

    tenant = Tenant(id=uuid4(), name="Acme", role=TenantRole.TENANT, created_at=now)
    api_key = ApiKey(
        id=uuid4(),
        tenant_id=tenant.id,
        name="cli",
        key_hash="a" * 64,
        role=TenantRole.TENANT,
        created_at=now,
    )
    auth = AuthContext(
        tenant_id=tenant.id,
        role=TenantRole.TENANT,
        llm_daily_quota=100,
        auth_method="standalone_key",
    )
    topic = Topic(
        id=uuid4(),
        tenant_id=tenant.id,
        name="TSMC",
        prompt="TSMC wafer fab updates",
        keywords=["TSMC"],
        created_at=now,
    )
    domain = Domain(id=uuid4(), root_domain="tsmc.com", created_at=now)
    section = DomainSection(
        id=uuid4(),
        domain_id=domain.id,
        parent_url="https://pr.tsmc.com/english/news",
        url_prefix="/english/news",
        section_title="Press Releases",
        activation_state=ActivationState.ACTIVE,
        created_at=now,
    )
    source = Source(
        id=uuid4(),
        domain_id=domain.id,
        section_id=section.id,
        owner_tenant_id=tenant.id,
        name="TSMC PR",
        canonical_base_url="https://pr.tsmc.com/english/news",
        domain="pr.tsmc.com",
        tracking_mode=TrackingMode.PAGE_DIFF,
        active_method=DetectionLayer.L6_HTML_DIFF,
        last_text_snapshot=b"Hello world\nLine 2",
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    frontier_page = CrawlFrontierPage(
        id=uuid4(),
        domain_id=domain.id,
        canonical_url="https://pr.tsmc.com/english/news/123",
        last_text_snapshot=b"snapshot bytes",
        next_check_at=now,
        created_at=now,
    )
    pack = SourcePack(id=uuid4(), name="Semis", is_global=True, created_at=now)
    pack_item = SourcePackItem(id=uuid4(), pack_id=pack.id, domain_id=domain.id, created_at=now)
    link = TopicSourceLink(id=uuid4(), topic_id=topic.id, domain_id=domain.id, created_at=now)
    seen = SeenItem(
        source_id=source.id,
        canonical_url="https://pr.tsmc.com/english/news/123",
        content_hash="b" * 64,
        last_text_snapshot=b"seen bytes",
        first_seen_at=now,
    )
    centroid = _make_centroid_bytes()
    assert len(centroid) == 1536
    cluster = StoryCluster(
        id=uuid4(),
        topic_id=topic.id,
        primary_canonical_url="https://pr.tsmc.com/english/news/123",
        canonical_urls=["https://pr.tsmc.com/english/news/123"],
        representative_title="TSMC N2 Ramp",
        centroid_embedding=centroid,
        entities=["TSMC"],
        first_seen_at=now,
        last_seen_at=now,
    )
    intent = WebSubPendingIntent(
        id=uuid4(),
        source_id=source.id,
        hub_url="https://hub.example.com",
        topic_url="https://pr.tsmc.com/feed.xml",
        verify_token_hash="c" * 64,
        expires_at=now + timedelta(hours=1),
        created_at=now,
    )
    webhook = WebhookSubscription(
        id=uuid4(),
        tenant_id=tenant.id,
        target_url="https://hooks.example.com/inofra",
        secret_encrypted="encrypted-token",
        event_types=[StoryEventType.NEW_STORY],
        created_at=now,
    )
    trigger = ScrapeTrigger(
        id=uuid4(),
        dedup_key="d" * 64,
        canonical_url="https://pr.tsmc.com/english/news/123",
        trigger_reason="PAGE_CHANGED",
        source_id=None,
        domain_id=domain.id,
        created_at=now,
    )
    match_event = VerifiedMatchEvent(
        id=uuid4(),
        tenant_id=tenant.id,
        topic_id=topic.id,
        source_id=None,
        domain_id=domain.id,
        story_cluster_id=cluster.id,
        scrape_trigger_id=trigger.id,
        event_type=StoryEventType.PAGE_CHANGED,
        canonical_url="https://pr.tsmc.com/english/news/123",
        title="TSMC N2 Ramp",
        confidence=0.92,
        matched_tier=2,
        created_at=now,
    )
    feedback = AlertFeedback(
        id=uuid4(),
        event_id=match_event.id,
        tenant_id=tenant.id,
        topic_id=topic.id,
        feedback_type=AlertFeedbackType.USEFUL,
        created_at=now,
    )

    for model in [
        tenant,
        api_key,
        auth,
        topic,
        domain,
        section,
        source,
        frontier_page,
        pack,
        pack_item,
        link,
        seen,
        cluster,
        intent,
        webhook,
        trigger,
        match_event,
        feedback,
    ]:
        cls = type(model)
        dumped = model.model_dump_json()
        restored = cls.model_validate_json(dumped)
        assert restored == model

    # extra="forbid"
    with pytest.raises(ValidationError):
        Tenant(id=uuid4(), name="Extra", created_at=now, unknown_field=1)  # type: ignore[call-arg]


def test_model_validators_xor_links_and_centroid_size() -> None:
    from core.models.domain import (
        ScrapeTrigger,
        SourcePackItem,
        StoryCluster,
        StoryEventType,
        TopicSourceLink,
        TrackingMode,
        VerifiedMatchEvent,
    )
    from core.models.events import RawSighting, ScrapeTriggerEvent

    now = datetime.now(UTC)

    # SourcePackItem XOR validator
    with pytest.raises(ValidationError):
        SourcePackItem(id=uuid4(), pack_id=uuid4(), domain_id=None, source_id=None, created_at=now)
    with pytest.raises(ValidationError):
        SourcePackItem(
            id=uuid4(), pack_id=uuid4(), domain_id=uuid4(), source_id=uuid4(), created_at=now
        )

    # TopicSourceLink at-least-one validator
    with pytest.raises(ValidationError):
        TopicSourceLink(id=uuid4(), topic_id=uuid4(), created_at=now)

    # StoryCluster 1536-byte centroid validator
    with pytest.raises(ValidationError):
        StoryCluster(
            id=uuid4(),
            topic_id=uuid4(),
            primary_canonical_url="https://example.com/a",
            canonical_urls=["https://example.com/a"],
            representative_title="Title",
            centroid_embedding=b"too-short",
            first_seen_at=now,
            last_seen_at=now,
        )

    # ScrapeTrigger / VerifiedMatchEvent / RawSighting / ScrapeTriggerEvent source_id vs domain_id
    with pytest.raises(ValidationError):
        ScrapeTrigger(
            id=uuid4(),
            dedup_key="a" * 64,
            canonical_url="https://example.com/a",
            trigger_reason="NEW_URL",
            created_at=now,
        )
    with pytest.raises(ValidationError):
        VerifiedMatchEvent(
            id=uuid4(),
            tenant_id=uuid4(),
            topic_id=uuid4(),
            story_cluster_id=uuid4(),
            scrape_trigger_id=uuid4(),
            event_type=StoryEventType.NEW_STORY,
            canonical_url="https://example.com/a",
            title="Title",
            confidence=0.9,
            matched_tier=1,
            created_at=now,
        )
    with pytest.raises(ValidationError):
        RawSighting(
            sighting_id=uuid4(),
            tracking_mode=TrackingMode.PAGE_DIFF,
            canonical_url="https://example.com/a",
            raw_url="https://example.com/a",
            title="Title",
            content_hash="a" * 64,
            sighted_at=now,
        )
    with pytest.raises(ValidationError):
        ScrapeTriggerEvent(
            trigger_id=uuid4(),
            dedup_key="a" * 64,
            canonical_url="https://example.com/a",
            trigger_reason="NEW_URL",
            created_at=now,
        )


def test_probing_and_event_models_roundtrip() -> None:
    from core.models.domain import (
        DetectionLayer,
        SourceStatus,
        StoryEventType,
        TrackingMode,
        TrackingModeHint,
    )
    from core.models.events import MatchEventMessage, ProbeJobEvent, RawSighting, ScrapeTriggerEvent
    from core.models.probing import ProbeAttempt, ProbeResult, RawItem

    now = datetime.now(UTC)
    domain_id = uuid4()

    attempt = ProbeAttempt(
        layer=DetectionLayer.L3_FEED,
        succeeded=True,
        latency_ms=45,
        status_code=200,
        reason="RSS feed found",
        candidate_config={"feed_url": "https://example.com/rss.xml"},
    )
    probe_result = ProbeResult(
        canonical_base_url="https://example.com",
        selected_layer=DetectionLayer.L3_FEED,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        status=SourceStatus.HEALTHY,
        attempts=[attempt],
        sample_items_count=10,
    )
    raw_item = RawItem(
        canonical_url="https://example.com/post-1",
        raw_url="https://example.com/post-1?utm_source=x",
        title="Post 1",
        content_hash="e" * 64,
        text_snapshot=b"hello",
    )
    frontier_sighting = RawSighting(
        sighting_id=uuid4(),
        source_id=None,
        domain_id=domain_id,
        tracking_mode=TrackingMode.PAGE_DIFF,
        canonical_url="https://example.com/page",
        raw_url="https://example.com/page",
        title="Page Title",
        content_hash="f" * 64,
        is_frontier_page=True,
        sighted_at=now,
    )
    probe_job = ProbeJobEvent(
        job_id=uuid4(),
        job_type="MAP_DOMAIN",
        domain_id=domain_id,
        tracking_mode_hint=TrackingModeHint.AUTO,
        created_at=now,
    )
    trigger_event = ScrapeTriggerEvent(
        trigger_id=uuid4(),
        dedup_key="1" * 64,
        canonical_url="https://example.com/page",
        trigger_reason="PAGE_CHANGED",
        source_id=None,
        domain_id=domain_id,
        created_at=now,
    )
    match_msg = MatchEventMessage(
        id=uuid4(),
        tenant_id=uuid4(),
        topic_id=uuid4(),
        source_id=None,
        domain_id=domain_id,
        story_cluster_id=uuid4(),
        scrape_trigger_id=trigger_event.trigger_id,
        event_type=StoryEventType.PAGE_CHANGED,
        canonical_url="https://example.com/page",
        title="Page Title",
        confidence=0.88,
        matched_tier=2,
        created_at=now,
    )

    for model in [probe_result, raw_item, frontier_sighting, probe_job, trigger_event, match_msg]:
        cls = type(model)
        assert cls.model_validate_json(model.model_dump_json()) == model


# ---------------------------------------------------------------------------
# 3. URL Canonicalization & Offline Registrable Domain
# ---------------------------------------------------------------------------


def test_canonicalize_url_strips_tracking_normalizes_and_preserves_significant_params() -> None:
    from core.normalization.url import canonicalize_url

    assert (
        canonicalize_url(
            "HTTPS://News.Example.COM:443/articles/ai-chips/?utm_source=x&utm_medium=y&fbclid=123&gclid=abc&page=2&id=99#comments"
        )
        == "https://news.example.com/articles/ai-chips?id=99&page=2"
    )
    assert canonicalize_url("http://example.com:80/") == "http://example.com/"
    assert canonicalize_url("http://example.com:8080/feed/") == "http://example.com:8080/feed"
    assert (
        canonicalize_url("https://news.ycombinator.com/item?id=42000000&utm_campaign=launch")
        == "https://news.ycombinator.com/item?id=42000000"
    )


def test_registrable_domain_offline_psl(monkeypatch: pytest.MonkeyPatch) -> None:
    import urllib.request

    from core.normalization.url import registrable_domain

    def _fail_network(*args: object, **kwargs: object) -> object:
        raise AssertionError("registrable_domain must NOT perform runtime HTTP fetches")

    monkeypatch.setattr(urllib.request, "urlopen", _fail_network)

    assert registrable_domain("https://pr.tsmc.com/english/news") == "tsmc.com"
    assert registrable_domain("https://www.news.bbc.co.uk/world") == "bbc.co.uk"
    assert registrable_domain("sub.example.org") == "example.org"


# ---------------------------------------------------------------------------
# 4. AST Import-Audit for Strict Hexagonal Core Isolation
# ---------------------------------------------------------------------------


def test_core_has_zero_forbidden_imports() -> None:
    core_dir = Path(__file__).resolve().parents[2] / "core"
    forbidden = {
        "httpx",
        "websockets",
        "playwright",
        "redis",
        "qdrant_client",
        "sqlalchemy",
        "fastapi",
        "onnxruntime",
        "fastembed",
        "google",
        "integrations",
        "workers",
        "api",
        "tests",
    }

    py_files = list(core_dir.rglob("*.py"))
    assert len(py_files) > 0

    violations: list[str] = []
    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    if top in forbidden:
                        violations.append(f"{py_file}: import {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0]
                if top in forbidden:
                    violations.append(f"{py_file}: from {node.module} import ...")

    assert violations == [], f"Forbidden imports in core/: {violations}"


# ---------------------------------------------------------------------------
# 5. Test Fakes Smoke Tests
# ---------------------------------------------------------------------------


async def test_fakes_smoke_all_ports() -> None:
    from core.models.domain import (
        ActivationState,
        DomainSection,
        RobotsPolicy,
        SeenItem,
        Source,
        SourceStatus,
        StoryEventType,
        TenantRole,
        Topic,
        TopicSourceLink,
        TrackingMode,
    )
    from core.models.events import ScrapeTriggerEvent
    from tests.fakes.ml import FakeEmbeddingAdapter, FakeKeywordIndex, FakeRerankerAdapter
    from tests.fakes.politeness import FakePolitenessLimiter, FakePolitenessStore
    from tests.fakes.queue import FakeQueueAdapter
    from tests.fakes.storage import FakeStorageAdapter
    from tests.fakes.vector import FakeVectorStoreAdapter

    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    reranker = FakeRerankerAdapter()
    kw_index = FakeKeywordIndex()
    politeness_store = FakePolitenessStore()
    politeness_limiter = FakePolitenessLimiter(politeness_store)

    now = datetime.now(UTC)

    # Storage smoke: tenant, topic, domain, section activation/deactivation, clustering
    tenant, _key = await storage.create_tenant_with_key(
        name="Test Tenant", role=TenantRole.TENANT, key_hash="f" * 64
    )
    topic = await storage.create_topic(
        Topic(id=uuid4(), tenant_id=tenant.id, name="AI", prompt="AI chips", created_at=now)
    )
    domain, created = await storage.get_or_create_domain("tsmc.com")
    assert created is True
    sec = DomainSection(
        id=uuid4(),
        domain_id=domain.id,
        parent_url="https://pr.tsmc.com/news",
        url_prefix="/news",
        section_title="News",
        created_at=now,
    )
    await storage.upsert_domain_sections(domain.id, [sec])
    activated_sec, src, src_created = await storage.activate_section_and_ensure_source(sec.id)
    assert src_created is True
    assert activated_sec.activation_state == ActivationState.ACTIVE
    assert src.section_id == sec.id

    link = await storage.add_topic_source_link(
        TopicSourceLink(
            id=uuid4(),
            topic_id=topic.id,
            domain_id=domain.id,
            section_id=sec.id,
            created_at=now,
        )
    )
    assert await storage.count_active_links_for_source(src.id) == 1
    await storage.remove_topic_source_link(topic.id, link.id)
    assert await storage.deactivate_unused_surface(src.id) is True
    deactivated = await storage.get_source(src.id)
    assert deactivated is not None and deactivated.status == SourceStatus.DORMANT

    # Seen items
    inserted = await storage.bulk_insert_seen_items(
        src.id,
        [
            SeenItem(
                source_id=src.id,
                canonical_url="https://pr.tsmc.com/news/1",
                content_hash="1" * 64,
                first_seen_at=now,
            )
        ],
    )
    assert inserted == {"https://pr.tsmc.com/news/1"}

    # Secret encryption roundtrip
    cipher = storage.encrypt_secret("webhook-secret")
    assert storage.decrypt_secret(cipher) == "webhook-secret"

    # Story clustering
    emb = await embedder.embed_query("TSMC N2 yield milestone")
    assert len(emb) == 384
    c1, ev1, is_new1 = await storage.cluster_and_record_match(
        topic_id=topic.id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url="https://hn.example.com/1",
        title="TSMC N2 yield milestone",
        embedding=emb,
        entities=["TSMC"],
    )
    assert is_new1 is True and ev1 == StoryEventType.NEW_STORY
    c2, ev2, is_new2 = await storage.cluster_and_record_match(
        topic_id=topic.id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url="https://reuters.example.com/1",
        title="TSMC N2 yield milestone",
        embedding=emb,
        entities=["TSMC"],
    )
    assert is_new2 is False and ev2 == StoryEventType.STORY_CORROBORATED
    assert c2.id == c1.id

    # Queue smoke: atomic Lua trigger claim & stream pub/consume/dlq/lease
    trig_id = uuid4()
    trig_ev = ScrapeTriggerEvent(
        trigger_id=trig_id,
        dedup_key="dedup-1",
        canonical_url="https://hn.example.com/1",
        trigger_reason="NEW_URL",
        source_id=src.id,
        created_at=now,
    )
    claimed1, ret_id1 = await queue.claim_and_publish_scrape_trigger(
        dedup_key="dedup-1", candidate_trigger=trig_ev
    )
    claimed2, ret_id2 = await queue.claim_and_publish_scrape_trigger(
        dedup_key="dedup-1",
        candidate_trigger=trig_ev.model_copy(update={"trigger_id": uuid4()}),
    )
    assert claimed1 is True
    assert claimed2 is False
    assert ret_id1 == trig_id == ret_id2

    lease = queue.make_lease("lease:test", ttl_ms=5000)
    assert await lease.acquire() is True
    assert await lease.renew() is True
    assert await lease.release() is True

    # Vector & ML fakes
    await vector.ensure_collections(384)
    await vector.upsert_topic_vector(
        topic.id,
        emb,
        tenant_id=tenant.id,
        source_ids=[src.id],
        domain_ids=[domain.id],
        pack_ids=[],
    )
    vec_hits = await vector.query_matching_topics(
        emb, source_id=src.id, domain_id=None, pack_ids=[], score_threshold=0.1
    )
    assert len(vec_hits) == 1 and vec_hits[0].topic_id == topic.id

    scores = await reranker.rerank_pairs([("AI chips", "TSMC AI chip fab")])
    assert len(scores) == 1

    await kw_index.rebuild_scope(f"source:{src.id}", {topic.id: ["TSMC"]})
    kw_hits = await kw_index.match_scopes([f"source:{src.id}"], "TSMC announces new fab")
    assert len(kw_hits) == 1 and kw_hits[0].topic_id == topic.id

    # Politeness fake
    dec, tok = await politeness_limiter.check_and_acquire(
        "https://pr.tsmc.com/news", robots_policy=RobotsPolicy.RESPECT
    )
    assert dec.allowed is True and tok is not None
    await politeness_limiter.release("https://pr.tsmc.com/news", tok)

    # Ensure Source model import referenced cleanly
    assert isinstance(src, Source)
