"""Unit tests for M7: KeywordIndex, GeminiVerifier, SemanticRouter, and StoryClusterEngine."""

from __future__ import annotations

import asyncio
import hashlib
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from core.models.domain import (
    PeekStatus,
    ScrapeTrigger,
    Source,
    SourcePack,
    SourceStatus,
    StoryEventType,
    TenantRole,
    Topic,
    TrackingMode,
    VerifiedMatchEvent,
)
from core.models.events import RawSighting
from core.normalization.peek import SmartPeekService
from core.ports.http import HttpResponse
from core.ports.llm import LLMVerificationResult
from core.ports.ml import KeywordMatch
from tests.fakes.ml import FakeEmbeddingAdapter, FakeKeywordIndex
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter


class _FakeHttpClient:
    def __init__(self, responses: dict[str, HttpResponse]) -> None:
        self._responses = responses
        self.calls: list[str] = []

    async def request(self, method: str, url: str, **kwargs: object) -> HttpResponse:
        _ = (method, kwargs)
        self.calls.append(url)
        return self._responses[url]

    async def stream_bytes(self, url: str, **kwargs: object):  # pragma: no cover
        _ = (url, kwargs)
        yield b""


class _FakeLLMVerifier:
    def __init__(self, result: LLMVerificationResult) -> None:
        self.result = result
        self.calls: list[dict[str, object]] = []

    async def verify_complex_rule(
        self,
        *,
        tenant_id: UUID,
        daily_quota: int,
        topic_prompt: str,
        complex_rule: str,
        item_title: str,
        item_text: str,
    ) -> LLMVerificationResult:
        self.calls.append(
            {
                "tenant_id": tenant_id,
                "daily_quota": daily_quota,
                "topic_prompt": topic_prompt,
                "complex_rule": complex_rule,
                "item_title": item_title,
                "item_text": item_text,
            }
        )
        return self.result


class _FixedReranker:
    def __init__(self, score: float, model_id: str = "fixed/reranker-v1") -> None:
        self._score = score
        self._model_id = model_id
        self.calls: list[list[tuple[str, str]]] = []

    @property
    def model_id(self) -> str:
        return self._model_id

    async def rerank_pairs(self, pairs: list[tuple[str, str]]) -> list[float]:
        self.calls.append(list(pairs))
        return [self._score for _ in pairs]


# ---------------------------------------------------------------------------
# 1. ScopedKeywordEntityIndex (Aho-Corasick + Word Boundaries + Redis Sync)
# ---------------------------------------------------------------------------


async def test_scoped_keyword_index_word_boundaries_and_redis_sync() -> None:
    from integrations.ml.keyword_index import ScopedKeywordEntityIndex

    queue = FakeQueueAdapter()
    t1, t2 = uuid4(), uuid4()
    src_id, dom_id, pack_id = uuid4(), uuid4(), uuid4()

    scope_data: dict[str, dict[UUID, list[str]]] = {
        f"source:{src_id}": {t1: ["TSM", "AI"]},
        f"domain:{dom_id}": {t2: ["TSM", "CoWoS"]},
        f"pack:{pack_id}": {t1: ["HBM3e"]},
    }

    async def _loader(scope_key: str) -> dict[UUID, list[str]]:
        return scope_data.get(scope_key, {})

    index = ScopedKeywordEntityIndex(queue=queue, scope_loader=_loader)
    await index.rebuild_scope(f"source:{src_id}", scope_data[f"source:{src_id}"])
    await index.rebuild_scope(f"domain:{dom_id}", scope_data[f"domain:{dom_id}"])
    await index.rebuild_scope(f"pack:{pack_id}", scope_data[f"pack:{pack_id}"])

    # "TSM" MUST NOT match "sportsman" or "TSMC"; "AI" MUST NOT match "fair"
    noise_hits = await index.match_scopes(
        [f"source:{src_id}", f"domain:{dom_id}", f"pack:{pack_id}"],
        "The sportsman visited the TSMC fair in Taipei",
    )
    assert noise_hits == []

    # Exact token matches work across partitioned scopes
    real_hits = await index.match_scopes(
        [f"source:{src_id}", f"domain:{dom_id}", f"pack:{pack_id}"],
        "$TSM ramps CoWoS and HBM3e packaging for AI accelerators",
    )
    by_topic = {m.topic_id: set(m.matched_terms) for m in real_hits}
    assert by_topic[t1] == {"TSM", "AI", "HBM3e"}
    assert by_topic[t2] == {"TSM", "CoWoS"}

    # Redis kw_ver invalidation triggers automatic reload on next match_scopes
    scope_data[f"source:{src_id}"] = {t1: ["N2"]}
    new_ver = await index.invalidate_scope(f"source:{src_id}")
    assert new_ver == 1
    assert await queue.get_kw_version(f"source:{src_id}") == 1

    reloaded_hits = await index.match_scopes([f"source:{src_id}"], "N2 trial yield hits 70%")
    assert len(reloaded_hits) == 1
    assert reloaded_hits[0] == KeywordMatch(topic_id=t1, matched_terms=["N2"])

    # Old keyword "TSM" in source scope is gone after rebuild
    old_hits = await index.match_scopes([f"source:{src_id}"], "TSM update")
    assert old_hits == []


# ---------------------------------------------------------------------------
# 2. GeminiVerifierAdapter (Structured JSON, Quota, Fail-Closed)
# ---------------------------------------------------------------------------


async def test_gemini_verifier_structured_json_quota_and_fail_closed() -> None:
    from integrations.llm.gemini import GeminiVerifierAdapter

    queue = FakeQueueAdapter()
    tenant_id = uuid4()

    # Missing API key -> fail closed without calling client
    no_key_adapter = GeminiVerifierAdapter(api_key="", queue=queue)
    res_missing = await no_key_adapter.verify_complex_rule(
        tenant_id=tenant_id,
        daily_quota=5,
        topic_prompt="TSMC wafer expansion",
        complex_rule="Must involve capex > $1B",
        item_title="TSMC news",
        item_text="TSMC spends $2B on new fab",
    )
    assert res_missing.matched is False
    assert res_missing.failed_closed is True

    # Mock google-genai client returning structured JSON
    class _MockModels:
        def __init__(self, payload: str | Exception) -> None:
            self._payload = payload
            self.calls = 0

        async def generate_content(self, **kwargs: object) -> object:
            _ = kwargs
            self.calls += 1
            if isinstance(self._payload, Exception):
                raise self._payload
            return SimpleNamespace(text=self._payload)

    mock_models = _MockModels('{"matched": true, "confidence": 0.91, "reason": "Capex is $2B"}')
    mock_client = SimpleNamespace(aio=SimpleNamespace(models=mock_models))
    adapter = GeminiVerifierAdapter(
        api_key="test-key",
        model_id="gemini-2.5-flash",
        queue=queue,
        client=mock_client,
        max_retries=1,
    )

    ok_res = await adapter.verify_complex_rule(
        tenant_id=tenant_id,
        daily_quota=1,
        topic_prompt="TSMC wafer expansion",
        complex_rule="Must involve capex > $1B",
        item_title="TSMC invests $2B",
        item_text="TSMC announces $2B fab expansion",
    )
    assert ok_res.matched is True
    assert ok_res.confidence == pytest.approx(0.91)
    assert ok_res.failed_closed is False
    assert ok_res.quota_exceeded is False
    assert mock_models.calls == 1

    # Second call exceeds daily_quota=1 -> blocked before calling Gemini
    quota_res = await adapter.verify_complex_rule(
        tenant_id=tenant_id,
        daily_quota=1,
        topic_prompt="TSMC wafer expansion",
        complex_rule="Must involve capex > $1B",
        item_title="Another story",
        item_text="Another $3B fab",
    )
    assert quota_res.matched is False
    assert quota_res.quota_exceeded is True
    assert quota_res.failed_closed is True
    assert mock_models.calls == 1

    # Upstream SDK exception -> fail closed
    err_models = _MockModels(RuntimeError("upstream 503"))
    err_client = SimpleNamespace(aio=SimpleNamespace(models=err_models))
    err_adapter = GeminiVerifierAdapter(
        api_key="test-key",
        queue=queue,
        client=err_client,
        max_retries=1,
    )
    err_res = await err_adapter.verify_complex_rule(
        tenant_id=uuid4(),
        daily_quota=10,
        topic_prompt="TSMC",
        complex_rule="capex > $1B",
        item_title="TSMC",
        item_text="TSMC news",
    )
    assert err_res.matched is False
    assert err_res.failed_closed is True


# ---------------------------------------------------------------------------
# 3. SemanticRouter (Smart Peek, Prompt Cache, Gating, Pack Rev, Tier 1->2->3)
# ---------------------------------------------------------------------------


async def test_semantic_router_cryptic_peek_cache_isolation_and_gating() -> None:
    from core.matching.router import SemanticRouter

    now = datetime.now(UTC)
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    kw_index = FakeKeywordIndex()
    reranker = _FixedReranker(score=0.82)

    tenant, _ = await storage.create_tenant_with_key(
        name="t1", role=TenantRole.TENANT, key_hash="a" * 64
    )
    src = Source(
        id=uuid4(),
        name="HN",
        canonical_base_url="https://news.ycombinator.com/rss",
        domain="ycombinator.com",
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    await storage.create_or_get_source(src)

    # Global pack containing src (tests reverse pack lookup via inofra:pack_rev:*)
    pack, _ = await storage.create_pack(
        SourcePack(id=uuid4(), name="Tech", is_global=True, created_at=now),
        source_ids=[src.id],
    )

    topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Semis",
            prompt="TSMC 2nm semiconductor fab yield expansion",
            keywords=["TSMC"],
            must_contain=["2nm"],
            negative_keywords=["rumor"],
            created_at=now,
        )
    )
    topic_vec = await embedder.embed_query(topic.prompt)
    await vector.upsert_topic_vector(
        topic.id,
        topic_vec,
        tenant_id=tenant.id,
        source_ids=[],
        domain_ids=[],
        pack_ids=[pack.id],
    )

    article_url = "https://blog.example.com/post-1"
    article_html = (
        b"<html><body><article><p>"
        b"TSMC announces breakthrough 2nm semiconductor wafer yield at Fab 20 expansion."
        b"</p></article></body></html>"
    )
    http = _FakeHttpClient(
        {
            article_url: HttpResponse(
                status_code=200,
                url=article_url,
                headers={"content-type": "text/html; charset=utf-8"},
                body=article_html,
            )
        }
    )
    smart_peek = SmartPeekService(http_client=http, queue=queue)

    router = SemanticRouter(
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=embedder,
        reranker=reranker,
        keyword_index=kw_index,
        smart_peek=smart_peek,
        tier1_cosine_threshold=0.10,
    )

    # First: pre-peek FAILED_FALLBACK sighting on cryptic title -> dropped & does NOT loop SmartPeek
    failed_sighting = RawSighting(
        sighting_id=uuid4(),
        source_id=src.id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url=article_url,
        raw_url=article_url,
        title="Show HN: Huge news",
        snippet="",
        content_hash="1" * 64,
        peek_status=PeekStatus.FAILED_FALLBACK,
        sighted_at=now,
    )
    res_failed = await router.route_sighting(failed_sighting)
    assert res_failed.matches == []
    assert http.calls == []  # did NOT loop SmartPeek

    # Verify reverse pack lookup cached in Redis
    rev_cached = await queue.cache_get(f"inofra:pack_rev:source:{src.id}")
    assert rev_cached is not None and str(pack.id) in rev_cached

    # Second: fresh sighting triggers SmartPeek, re-embeds, and avoids pre-peek cache poison
    fresh_sighting = failed_sighting.model_copy(
        update={"sighting_id": uuid4(), "peek_status": PeekStatus.NOT_NEEDED}
    )
    res_peeked = await router.route_sighting(fresh_sighting)
    assert len(http.calls) == 1
    assert res_peeked.sighting.peek_status == PeekStatus.PEEKED
    assert len(res_peeked.matches) == 1
    assert res_peeked.matches[0].topic.id == topic.id
    assert res_peeked.matches[0].matched_tier == 2

    # Third: repeat with same peeked_text hits Prompt Cache without invoking reranker again
    prev_rerank_calls = len(reranker.calls)
    res_cached = await router.route_sighting(res_peeked.sighting)
    assert len(res_cached.matches) == 1
    assert res_cached.matches[0].used_cache is True
    assert len(reranker.calls) == prev_rerank_calls

    # Fourth: negative_keywords blocks match ("rumor"), must_contain blocks missing "2nm"
    neg_sighting = res_peeked.sighting.model_copy(
        update={
            "sighting_id": uuid4(),
            "canonical_url": "https://blog.example.com/post-2",
            "raw_url": "https://blog.example.com/post-2",
            "peeked_text": "Unconfirmed rumor: TSMC 2nm wafer yield update.",
        }
    )
    assert (await router.route_sighting(neg_sighting)).matches == []

    missing_must_sighting = res_peeked.sighting.model_copy(
        update={
            "sighting_id": uuid4(),
            "canonical_url": "https://blog.example.com/post-3",
            "raw_url": "https://blog.example.com/post-3",
            "peeked_text": "TSMC semiconductor fab yield expansion update.",
        }
    )
    assert (await router.route_sighting(missing_must_sighting)).matches == []


async def test_semantic_router_tier3_escalation_and_fail_closed() -> None:
    from core.matching.router import SemanticRouter

    now = datetime.now(UTC)
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    kw_index = FakeKeywordIndex()

    tenant, _ = await storage.create_tenant_with_key(
        name="t-llm", role=TenantRole.TENANT, key_hash="b" * 64, llm_daily_quota=50
    )
    src = Source(
        id=uuid4(),
        name="Feed",
        canonical_base_url="https://example.com/rss",
        domain="example.com",
        status=SourceStatus.HEALTHY,
        created_at=now,
    )
    await storage.create_or_get_source(src)

    topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="Capex",
            prompt="TSMC wafer fab expansion",
            complex_rule="Only match if capex exceeds $1B",
            created_at=now,
        )
    )
    await vector.upsert_topic_vector(
        topic.id,
        await embedder.embed_query(topic.prompt),
        tenant_id=tenant.id,
        source_ids=[src.id],
        domain_ids=[],
        pack_ids=[],
    )

    sighting = RawSighting(
        sighting_id=uuid4(),
        source_id=src.id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url="https://example.com/news/1",
        raw_url="https://example.com/news/1",
        title="TSMC wafer fab expansion",
        snippet="TSMC plans $2B fab expansion in Kumamoto",
        content_hash="c" * 64,
        sighted_at=now,
    )

    # Ambiguous Tier 2 score (0.50) + LLM verifier pass -> Tier 3 match
    llm_ok = _FakeLLMVerifier(
        LLMVerificationResult(matched=True, confidence=0.93, reason="Capex is $2B")
    )
    router_ok = SemanticRouter(
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=embedder,
        reranker=_FixedReranker(score=0.50),
        keyword_index=kw_index,
        llm_verifier=llm_ok,
        tier1_cosine_threshold=0.10,
    )
    res_ok = await router_ok.route_sighting(sighting)
    assert len(res_ok.matches) == 1
    assert res_ok.matches[0].matched_tier == 3
    assert res_ok.matches[0].confidence == pytest.approx(0.93)
    assert len(llm_ok.calls) == 1

    # Quota exceeded / fail-closed LLM -> rejected (0 matches) and NOT cached
    llm_quota = _FakeLLMVerifier(
        LLMVerificationResult(
            matched=False,
            confidence=0.0,
            reason="quota exceeded",
            quota_exceeded=True,
            failed_closed=True,
        )
    )
    router_quota = SemanticRouter(
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=embedder,
        reranker=_FixedReranker(score=0.50),
        keyword_index=kw_index,
        llm_verifier=llm_quota,
        tier1_cosine_threshold=0.10,
    )
    res_quota = await router_quota.route_sighting(
        sighting.model_copy(
            update={
                "sighting_id": uuid4(),
                "canonical_url": "https://example.com/news/2",
                "raw_url": "https://example.com/news/2",
            }
        )
    )
    assert res_quota.matches == []
    assert len(llm_quota.calls) == 1


# ---------------------------------------------------------------------------
# 4. StoryClusterEngine (Ordering, PAGE_DIFF -> PAGE_CHANGED, Cross-Source Dedup)
# ---------------------------------------------------------------------------


class _RecordingStorageProxy:
    def __init__(self, inner: FakeStorageAdapter) -> None:
        self._inner = inner
        self.call_log: list[tuple[str, UUID]] = []

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)

    async def cluster_and_record_match(self, **kwargs: object):
        return await self._inner.cluster_and_record_match(**kwargs)

    async def record_scrape_trigger(self, trigger: ScrapeTrigger) -> ScrapeTrigger:
        self.call_log.append(("record_scrape_trigger", trigger.id))
        return await self._inner.record_scrape_trigger(trigger)

    async def record_verified_match_event(
        self, event: VerifiedMatchEvent
    ) -> VerifiedMatchEvent:
        self.call_log.append(("record_verified_match_event", event.scrape_trigger_id))
        return await self._inner.record_verified_match_event(event)


async def test_story_cluster_engine_ordering_cross_source_and_page_diff() -> None:
    from core.clustering.engine import StoryClusterEngine
    from core.matching.router import SemanticRouteResult, TopicMatchDecision

    now = datetime.now(UTC)
    raw_storage = FakeStorageAdapter()
    storage = _RecordingStorageProxy(raw_storage)
    queue = FakeQueueAdapter()
    embedder = FakeEmbeddingAdapter()

    tenant, _ = await raw_storage.create_tenant_with_key(
        name="t1", role=TenantRole.TENANT, key_hash="d" * 64
    )
    topic = await raw_storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant.id,
            name="TSMC",
            prompt="TSMC N2 fab milestone",
            created_at=now,
        )
    )
    hn_id, reuters_id = uuid4(), uuid4()
    emb = await embedder.embed_query("TSMC N2 milestone achieved in Hsinchu")

    engine = StoryClusterEngine(storage=storage, queue=queue)

    # Cross-source HN + Reuters reporting the SAME canonical URL:
    # BOTH is_new=True and is_new=False MUST call record_scrape_trigger before match event
    shared_url = "https://pr.tsmc.com/news/n2-milestone"
    s_hn = RawSighting(
        sighting_id=uuid4(),
        source_id=hn_id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url=shared_url,
        raw_url=shared_url,
        title="TSMC N2 milestone achieved in Hsinchu",
        snippet="70% yield",
        content_hash="h" * 64,
        entities=["TSMC"],
        sighted_at=now,
    )
    s_reuters = s_hn.model_copy(update={"sighting_id": uuid4(), "source_id": reuters_id})

    ev_hn, ev_reuters = await asyncio.gather(
        engine.process_matches(
            SemanticRouteResult(
                sighting=s_hn,
                evaluated_text=s_hn.title,
                embedding=emb,
                matches=[TopicMatchDecision(topic=topic, confidence=0.9, matched_tier=2)],
            )
        ),
        engine.process_matches(
            SemanticRouteResult(
                sighting=s_reuters,
                evaluated_text=s_reuters.title,
                embedding=emb,
                matches=[TopicMatchDecision(topic=topic, confidence=0.88, matched_tier=2)],
            )
        ),
    )

    assert len(ev_hn) == 1 and len(ev_reuters) == 1
    all_events = ev_hn + ev_reuters
    # Strictly 1 ScrapeTriggerEvent published & 1 canonical scrape_trigger_id shared!
    assert len(queue.streams["inofra:scrape_triggers"]) == 1
    assert all_events[0].scrape_trigger_id == all_events[1].scrape_trigger_id
    assert {e.event_type for e in all_events} == {
        StoryEventType.NEW_STORY,
        StoryEventType.STORY_CORROBORATED,
    }

    # Verify BOTH callers called record_scrape_trigger BEFORE record_verified_match_event
    trig_positions = [
        i for i, (name, _) in enumerate(storage.call_log) if name == "record_scrape_trigger"
    ]
    evt_positions = [
        i for i, (name, _) in enumerate(storage.call_log) if name == "record_verified_match_event"
    ]
    assert len(trig_positions) == 2
    assert len(evt_positions) == 2
    assert trig_positions[0] < evt_positions[0]
    assert trig_positions[1] < evt_positions[1]

    # PAGE_DIFF -> StoryEventType.PAGE_CHANGED + trigger_reason="PAGE_CHANGED"
    page_sighting = RawSighting(
        sighting_id=uuid4(),
        source_id=hn_id,
        tracking_mode=TrackingMode.PAGE_DIFF,
        canonical_url="https://pr.tsmc.com/pricing",
        raw_url="https://pr.tsmc.com/pricing",
        title="TSMC Pricing Page Updated",
        snippet="Wafer pricing updated",
        diff_summary="- $18000\n+ $20000",
        content_hash=hashlib.sha256(b"v2").hexdigest(),
        sighted_at=now,
    )
    page_events = await engine.process_matches(
        SemanticRouteResult(
            sighting=page_sighting,
            evaluated_text=page_sighting.title,
            embedding=emb,
            matches=[TopicMatchDecision(topic=topic, confidence=0.95, matched_tier=2)],
        )
    )
    assert len(page_events) == 1
    assert page_events[0].event_type == StoryEventType.PAGE_CHANGED
    assert queue.streams["inofra:scrape_triggers"][-1].payload["trigger_reason"] == "PAGE_CHANGED"
