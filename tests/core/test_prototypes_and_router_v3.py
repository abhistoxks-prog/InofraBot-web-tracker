"""Task 4 TDD: Rocchio topic prototype learner and SemanticRouter v3 wiring."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from core.learning.prototypes import compute_prototype_margin, update_prototype_centroid
from core.matching.router import SemanticRouter
from core.models.domain import (
    CENTROID_DIM,
    PeekStatus,
    Source,
    SourceStatus,
    Topic,
    TopicSensitivity,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
)
from core.models.events import RawSighting
from core.ports.ml import NliVerdict
from integrations.ml.keyword_index import ScopedKeywordEntityIndex
from tests.fakes.ml import FakeEmbeddingAdapter, FakeRerankerAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter
from workers.matcher_worker import build_scope_loader


class _StubNliGate:
    def __init__(self, entailment: float) -> None:
        self._entailment = entailment

    async def verify_entailment(self, premise: str, hypothesis: str) -> NliVerdict:
        _ = (premise, hypothesis)
        return NliVerdict(
            entailment=self._entailment,
            contradiction=1.0 - self._entailment,
            available=True,
        )


def test_prototype_centroid_update_and_bounded_margin() -> None:
    vec_pos = [1.0] + [0.0] * (CENTROID_DIM - 1)
    vec_neg = [0.0, 1.0] + [0.0] * (CENTROID_DIM - 2)

    assert compute_prototype_margin(vec_pos, None, None) == 0.0

    pos_bytes, pos_cnt = update_prototype_centroid(None, 0, vec_pos)
    neg_bytes, neg_cnt = update_prototype_centroid(None, 0, vec_neg)
    assert pos_cnt == 1 and neg_cnt == 1

    boost = compute_prototype_margin(vec_pos, pos_bytes, neg_bytes)
    penalty = compute_prototype_margin(vec_neg, pos_bytes, neg_bytes)
    assert 0.0 < boost <= 0.12
    assert -0.12 <= penalty < 0.0


async def test_semantic_router_enforces_nli_intent_gate() -> None:
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    reranker = FakeRerankerAdapter()
    now = datetime.now(UTC)

    tenant_id = uuid4()
    source, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            name="Tech News",
            canonical_base_url="https://news.example.com/rss",
            domain="news.example.com",
            status=SourceStatus.HEALTHY,
            created_at=now,
        )
    )
    topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=tenant_id,
            name="AI Launches",
            prompt="New AI model releases",
            sensitivity=TopicSensitivity.BALANCED,
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
    )
    await storage.ensure_topic_source_link(
        TopicSourceLink(id=uuid4(), topic_id=topic.id, source_id=source.id, created_at=now)
    )
    tvec = await embedder.embed_query(topic.prompt)
    await vector.upsert_topic_vector(
        topic.id, tvec, tenant_id=tenant_id, source_ids=[source.id], domain_ids=[], pack_ids=[]
    )

    sighting = RawSighting(
        sighting_id=uuid4(),
        source_id=source.id,
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        canonical_url="https://news.example.com/opinion-ai",
        raw_url="https://news.example.com/opinion-ai",
        title="New AI model releases — opinion piece",
        snippet="New AI model releases commentary and speculation.",
        content_hash="a" * 64,
        peek_status=PeekStatus.NOT_NEEDED,
        sighted_at=now,
    )
    kw_idx = ScopedKeywordEntityIndex(queue=queue, scope_loader=build_scope_loader(storage))

    # Low NLI entailment -> rejected despite 0.90 reranker score
    router_reject = SemanticRouter(
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=embedder,
        reranker=reranker,
        keyword_index=kw_idx,
        nli_gate=_StubNliGate(entailment=0.10),
    )
    res_reject = await router_reject.route_sighting(sighting)
    assert res_reject.matches == []

    # High NLI entailment -> accepted (fresh cache so previous reject isn't replayed)
    queue_pass = FakeQueueAdapter()
    kw_idx_pass = ScopedKeywordEntityIndex(
        queue=queue_pass, scope_loader=build_scope_loader(storage)
    )
    router_pass = SemanticRouter(
        storage=storage,
        queue=queue_pass,
        vector_store=vector,
        embedder=embedder,
        reranker=reranker,
        keyword_index=kw_idx_pass,
        nli_gate=_StubNliGate(entailment=0.92),
    )
    res_pass = await router_pass.route_sighting(sighting)
    assert len(res_pass.matches) == 1
