"""3-Tier Reverse Semantic Router (Smart Peek, Qdrant + Aho-Corasick, ONNX Reranker, Gemini)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from uuid import UUID

from pydantic import Field, ValidationError

from core.config import Settings, get_settings
from core.learning.prototypes import compute_prototype_margin
from core.matching.intent_gate import derive_intent_hypothesis, evaluate_intent_gate
from core.models.domain import (
    InofraModel,
    PeekStatus,
    SiteDnaType,
    Topic,
    TopicSensitivity,
    TopicStatus,
)
from core.models.events import RawSighting
from core.normalization.peek import SmartPeekService, should_auto_peek
from core.ports.llm import LLMVerifierPort
from core.ports.ml import EmbeddingPort, KeywordIndexPort, NliIntentPort, RerankerPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.ports.vector import TopicVectorMatch, VectorStorePort
from core.telemetry import MATCH_TIER_TOTAL

PROMPT_CACHE_PREFIX = "inofra:prompt_cache:"
PROMPT_CACHE_TTL_SEC = 86_400
PACK_REV_SOURCE_PREFIX = "inofra:pack_rev:source:"
PACK_REV_DOMAIN_PREFIX = "inofra:pack_rev:domain:"
PACK_REV_TTL_SEC = 300


class TopicMatchDecision(InofraModel):
    topic: Topic
    confidence: float
    matched_tier: int
    matched_keywords: list[str] = Field(default_factory=list)
    used_cache: bool = False
    reason: str = ""


class SemanticRouteResult(InofraModel):
    sighting: RawSighting
    evaluated_text: str
    embedding: list[float]
    matches: list[TopicMatchDecision] = Field(default_factory=list)


def compute_evaluated_text(sighting: RawSighting) -> str:
    """Build canonical evaluated text from title and peeked_text or snippet."""
    return f"{sighting.title}\n{sighting.peeked_text or sighting.snippet}"


def compute_prompt_cache_key(
    *,
    canonical_url: str,
    evaluated_text: str,
    topic_prompt: str,
    complex_rule: str | None,
    reranker_model_id: str,
) -> str:
    """Compute text-hashed Prompt Cache key so pre-peek and post-peek never collide."""
    text_hash = hashlib.sha256(evaluated_text.encode("utf-8")).hexdigest()
    normalized_prompt = " ".join(topic_prompt.strip().lower().split())
    normalized_rule = " ".join((complex_rule or "").strip().split())
    raw = (
        f"{canonical_url}|{text_hash}|{normalized_prompt}|"
        f"{normalized_rule}|{reranker_model_id}"
    )
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    return f"{PROMPT_CACHE_PREFIX}{digest}"


def _contains_word_boundary_term(text: str, term: str) -> bool:
    cleaned = term.strip()
    if not cleaned:
        return False
    left = r"(?<![A-Za-z0-9_])" if (cleaned[0].isalnum() or cleaned[0] == "_") else ""
    right = r"(?![A-Za-z0-9_])" if (cleaned[-1].isalnum() or cleaned[-1] == "_") else ""
    pattern = re.compile(f"{left}{re.escape(cleaned)}{right}", re.IGNORECASE)
    return pattern.search(text) is not None


class SemanticRouter:
    """Routes a normalized RawSighting to all matching active Topics across 3 tiers."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        vector_store: VectorStorePort,
        embedder: EmbeddingPort,
        reranker: RerankerPort,
        keyword_index: KeywordIndexPort,
        llm_verifier: LLMVerifierPort | None = None,
        nli_gate: NliIntentPort | None = None,
        smart_peek: SmartPeekService | None = None,
        tier1_cosine_threshold: float | None = None,
        tier1_query_limit: int | None = None,
        tier1_hnsw_ef: int | None = None,
        tier2_pass_threshold: float | None = None,
        tier2_ambiguous_low: float | None = None,
        tier1_semantic_fast_pass: float = 0.62,
    ) -> None:
        need_settings = any(
            v is None
            for v in (
                tier1_cosine_threshold,
                tier1_query_limit,
                tier1_hnsw_ef,
                tier2_pass_threshold,
                tier2_ambiguous_low,
            )
        )
        try:
            settings: Settings | None = get_settings() if need_settings else None
        except ValidationError:
            settings = None

        self._storage = storage
        self._queue = queue
        self._vector_store = vector_store
        self._embedder = embedder
        self._reranker = reranker
        self._keyword_index = keyword_index
        self._llm_verifier = llm_verifier
        self._nli_gate = nli_gate
        self._smart_peek = smart_peek

        self._tier1_cosine = (
            tier1_cosine_threshold
            if tier1_cosine_threshold is not None
            else (settings.TIER1_COSINE_THRESHOLD if settings is not None else 0.42)
        )
        self._tier1_limit = (
            tier1_query_limit
            if tier1_query_limit is not None
            else (settings.TIER1_QUERY_LIMIT if settings is not None else 1000)
        )
        self._tier1_hnsw_ef = (
            tier1_hnsw_ef
            if tier1_hnsw_ef is not None
            else (settings.TIER1_HNSW_EF if settings is not None else 512)
        )
        self._tier2_pass = (
            tier2_pass_threshold
            if tier2_pass_threshold is not None
            else (settings.TIER2_PASS_THRESHOLD if settings is not None else 0.65)
        )
        self._tier2_ambiguous_low = (
            tier2_ambiguous_low
            if tier2_ambiguous_low is not None
            else (settings.TIER2_AMBIGUOUS_LOW if settings is not None else 0.35)
        )
        self._tier1_semantic_fast_pass = tier1_semantic_fast_pass

    async def _maybe_peek(self, sighting: RawSighting) -> tuple[RawSighting, bool]:
        if (
            self._smart_peek is None
            or sighting.peek_status != PeekStatus.NOT_NEEDED
            or sighting.peeked_text is not None
        ):
            return sighting, False

        peek_res = await self._smart_peek.peek(sighting.canonical_url)
        if peek_res.status in {PeekStatus.PEEKED, PeekStatus.SKIPPED_CACHE} and peek_res.text:
            updated = sighting.model_copy(
                update={"peeked_text": peek_res.text, "peek_status": peek_res.status}
            )
            return updated, True

        updated = sighting.model_copy(update={"peek_status": PeekStatus.FAILED_FALLBACK})
        return updated, False

    async def _resolve_pack_ids(
        self, source_id: UUID | None, domain_id: UUID | None
    ) -> list[UUID]:
        pack_ids: list[UUID] = []

        if source_id is not None:
            key = f"{PACK_REV_SOURCE_PREFIX}{source_id}"
            cached = await self._queue.cache_get(key)
            if cached is not None:
                try:
                    pack_ids.extend(UUID(p) for p in json.loads(cached))
                except (ValueError, TypeError, json.JSONDecodeError):
                    cached = None
            if cached is None:
                found = await self._storage.list_pack_ids_for_target(
                    source_id=source_id, domain_id=None
                )
                await self._queue.cache_set(
                    key,
                    json.dumps([str(p) for p in found]),
                    ttl_sec=PACK_REV_TTL_SEC,
                )
                pack_ids.extend(found)

        if domain_id is not None:
            key = f"{PACK_REV_DOMAIN_PREFIX}{domain_id}"
            cached = await self._queue.cache_get(key)
            if cached is not None:
                try:
                    pack_ids.extend(UUID(p) for p in json.loads(cached))
                except (ValueError, TypeError, json.JSONDecodeError):
                    cached = None
            if cached is None:
                found = await self._storage.list_pack_ids_for_target(
                    source_id=None, domain_id=domain_id
                )
                await self._queue.cache_set(
                    key,
                    json.dumps([str(p) for p in found]),
                    ttl_sec=PACK_REV_TTL_SEC,
                )
                pack_ids.extend(found)

        return list(dict.fromkeys(pack_ids))

    @staticmethod
    def _build_scope_keys(
        source_id: UUID | None, domain_id: UUID | None, pack_ids: list[UUID]
    ) -> list[str]:
        keys: list[str] = []
        if source_id is not None:
            keys.append(f"source:{source_id}")
        if domain_id is not None:
            keys.append(f"domain:{domain_id}")
        for pid in pack_ids:
            keys.append(f"pack:{pid}")
        return keys

    def _sensitivity_thresholds(self, sensitivity: TopicSensitivity) -> tuple[float, float, float]:
        if sensitivity == TopicSensitivity.BROAD:
            return (
                max(0.50, self._tier2_pass - 0.10),
                max(0.25, self._tier2_ambiguous_low - 0.05),
                max(0.54, self._tier1_semantic_fast_pass - 0.04),
            )
        if sensitivity == TopicSensitivity.STRICT:
            return (
                min(0.85, self._tier2_pass + 0.10),
                self._tier2_ambiguous_low,
                min(0.82, self._tier1_semantic_fast_pass + 0.13),
            )
        return (self._tier2_pass, self._tier2_ambiguous_low, self._tier1_semantic_fast_pass)

    async def _query_tier1(
        self,
        embedding: list[float],
        evaluated_text: str,
        *,
        source_id: UUID | None,
        domain_id: UUID | None,
        pack_ids: list[UUID],
        scope_keys: list[str],
    ) -> tuple[dict[UUID, float], dict[UUID, list[str]]]:
        vec_matches: list[TopicVectorMatch] = await self._vector_store.query_matching_topics(
            embedding,
            source_id=source_id,
            domain_id=domain_id,
            pack_ids=pack_ids,
            score_threshold=self._tier1_cosine,
            limit=self._tier1_limit,
            hnsw_ef=self._tier1_hnsw_ef,
        )
        kw_matches = await self._keyword_index.match_scopes(scope_keys, evaluated_text)

        vec_scores = {m.topic_id: m.score for m in vec_matches}
        kw_terms = {k.topic_id: list(k.matched_terms) for k in kw_matches}
        return vec_scores, kw_terms

    async def route_sighting(self, sighting: RawSighting) -> SemanticRouteResult:
        """Execute Smart Peek (if cryptic/borderline) and 3-tier semantic matching."""
        # Stage 3: Pre-peek cryptic headlines OR opaque professional surfaces (Site DNA)
        if sighting.peek_status == PeekStatus.NOT_NEEDED and sighting.peeked_text is None:
            site_dna = SiteDnaType.UNKNOWN
            if sighting.source_id is not None:
                src = await self._storage.get_source(sighting.source_id)
                if src is not None:
                    site_dna = src.site_dna
            if should_auto_peek(sighting.title, sighting.snippet, site_dna=site_dna):
                sighting, _ = await self._maybe_peek(sighting)

        evaluated_text = compute_evaluated_text(sighting)
        embedding = await self._embedder.embed_query(evaluated_text)

        pack_ids = await self._resolve_pack_ids(sighting.source_id, sighting.domain_id)
        scope_keys = self._build_scope_keys(sighting.source_id, sighting.domain_id, pack_ids)

        vec_scores, kw_terms = await self._query_tier1(
            embedding,
            evaluated_text,
            source_id=sighting.source_id,
            domain_id=sighting.domain_id,
            pack_ids=pack_ids,
            scope_keys=scope_keys,
        )

        # Stage 4 borderline Smart Peek + re-embed if not yet peeked and Tier 1 is borderline
        max_vec_score = max(vec_scores.values(), default=0.0)
        if (
            self._smart_peek is not None
            and sighting.peek_status == PeekStatus.NOT_NEEDED
            and sighting.peeked_text is None
            and (
                (vec_scores and max_vec_score < self._tier1_semantic_fast_pass)
                or (not vec_scores and bool(kw_terms))
            )
        ):
            sighting, peek_succeeded = await self._maybe_peek(sighting)
            if peek_succeeded:
                evaluated_text = compute_evaluated_text(sighting)
                embedding = await self._embedder.embed_query(evaluated_text)
                vec_scores, kw_terms = await self._query_tier1(
                    embedding,
                    evaluated_text,
                    source_id=sighting.source_id,
                    domain_id=sighting.domain_id,
                    pack_ids=pack_ids,
                    scope_keys=scope_keys,
                )

        candidate_ids = list(dict.fromkeys([*vec_scores.keys(), *kw_terms.keys()]))
        if not candidate_ids:
            MATCH_TIER_TOTAL.labels(tier="tier1", status="rejected").inc()
            return SemanticRouteResult(
                sighting=sighting,
                evaluated_text=evaluated_text,
                embedding=embedding,
                matches=[],
            )

        active_topics = {
            t.id: t
            for t in await self._storage.get_topics_by_ids(candidate_ids)
            if t.status == TopicStatus.ACTIVE
        }

        # Deterministic gating: negative_keywords[] and must_contain[]
        gated_topics: list[Topic] = []
        for tid in candidate_ids:
            topic = active_topics.get(tid)
            if topic is None:
                continue
            if any(
                _contains_word_boundary_term(evaluated_text, neg)
                for neg in topic.negative_keywords
            ):
                MATCH_TIER_TOTAL.labels(tier="tier1", status="rejected").inc()
                continue
            if topic.must_contain and not all(
                _contains_word_boundary_term(evaluated_text, req) for req in topic.must_contain
            ):
                MATCH_TIER_TOTAL.labels(tier="tier1", status="rejected").inc()
                continue
            gated_topics.append(topic)

        if not gated_topics:
            return SemanticRouteResult(
                sighting=sighting,
                evaluated_text=evaluated_text,
                embedding=embedding,
                matches=[],
            )

        decisions: list[TopicMatchDecision] = []
        uncached: list[tuple[Topic, str]] = []

        # Text-hashed Prompt Cache check (batched concurrently)
        cache_keys = [
            compute_prompt_cache_key(
                canonical_url=sighting.canonical_url,
                evaluated_text=evaluated_text,
                topic_prompt=topic.prompt,
                complex_rule=topic.complex_rule,
                reranker_model_id=self._reranker.model_id,
            )
            for topic in gated_topics
        ]
        cached_values = await asyncio.gather(
            *(self._queue.cache_get(k) for k in cache_keys)
        )
        for topic, cache_key, cached_raw in zip(
            gated_topics, cache_keys, cached_values, strict=True
        ):
            if cached_raw is not None:
                try:
                    cached_obj = json.loads(cached_raw)
                    if bool(cached_obj.get("matched")):
                        decisions.append(
                            TopicMatchDecision(
                                topic=topic,
                                confidence=float(cached_obj["confidence"]),
                                matched_tier=int(cached_obj["matched_tier"]),
                                matched_keywords=kw_terms.get(topic.id, []),
                                used_cache=True,
                                reason=str(cached_obj.get("reason", "")),
                            )
                        )
                    continue
                except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                    pass
            uncached.append((topic, cache_key))

        if uncached:
            rerank_scores = await self._reranker.rerank_pairs(
                [(topic.prompt, evaluated_text) for topic, _ in uncached]
            )
            tenant_quota_cache: dict[UUID, int] = {}

            for (topic, cache_key), rerank_score in zip(uncached, rerank_scores, strict=True):
                tier1_score = vec_scores.get(topic.id, 0.0)
                matched_kw = kw_terms.get(topic.id, [])
                pass_thresh, ambig_low, semantic_fast_thresh = self._sensitivity_thresholds(
                    topic.sensitivity
                )

                t2_passed = False
                t2_ambig = False
                proto_margin = compute_prototype_margin(
                    embedding, topic.positive_centroid, topic.negative_centroid
                )
                adjusted_score = max(0.0, min(1.0, float(rerank_score) + proto_margin))
                confidence = adjusted_score

                if adjusted_score >= pass_thresh:
                    t2_passed = True
                elif tier1_score >= semantic_fast_thresh and (
                    adjusted_score >= 0.05 or tier1_score >= 0.80
                ):
                    # High bi-encoder cosine catches strong semantic matches even when
                    # MS-MARCO cross-encoder falls in the ambiguous band (e.g. short titles).
                    t2_passed = True
                    confidence = max(adjusted_score, float(tier1_score))
                elif adjusted_score >= ambig_low:
                    t2_ambig = True
                elif matched_kw and tier1_score >= 0.25:
                    t2_ambig = True
                    confidence = max(adjusted_score, float(tier1_score))

                matched = False
                matched_tier = 2
                reason = ""
                should_cache = True

                has_complex_rule = bool(topic.complex_rule and topic.complex_rule.strip())
                if has_complex_rule:
                    if t2_passed or t2_ambig:
                        if self._llm_verifier is None:
                            matched = False
                            matched_tier = 3
                            reason = "LLM verifier unavailable for complex_rule"
                            should_cache = False
                            MATCH_TIER_TOTAL.labels(tier="tier3", status="failed_closed").inc()
                        else:
                            if topic.tenant_id not in tenant_quota_cache:
                                tenant = await self._storage.get_tenant(topic.tenant_id)
                                tenant_quota_cache[topic.tenant_id] = (
                                    tenant.llm_daily_quota if tenant is not None else 100
                                )
                            llm_res = await self._llm_verifier.verify_complex_rule(
                                tenant_id=topic.tenant_id,
                                daily_quota=tenant_quota_cache[topic.tenant_id],
                                topic_prompt=topic.prompt,
                                complex_rule=topic.complex_rule or "",
                                item_title=sighting.title,
                                item_text=evaluated_text,
                            )
                            matched = llm_res.matched
                            confidence = llm_res.confidence
                            matched_tier = 3
                            reason = llm_res.reason
                            should_cache = not (llm_res.failed_closed or llm_res.quota_exceeded)
                            if llm_res.quota_exceeded:
                                MATCH_TIER_TOTAL.labels(
                                    tier="tier3", status="quota_exceeded"
                                ).inc()
                            elif llm_res.failed_closed:
                                MATCH_TIER_TOTAL.labels(tier="tier3", status="failed_closed").inc()
                            else:
                                MATCH_TIER_TOTAL.labels(
                                    tier="tier3",
                                    status="matched" if matched else "rejected",
                                ).inc()
                    else:
                        MATCH_TIER_TOTAL.labels(tier="tier2", status="rejected").inc()
                else:
                    if t2_passed:
                        if self._nli_gate is not None:
                            hyp = derive_intent_hypothesis(topic.prompt, topic.intent_hypothesis)
                            nli_verdict = await self._nli_gate.verify_entailment(
                                evaluated_text, hyp
                            )
                            nli_ok, nli_score, nli_reason = evaluate_intent_gate(
                                nli_verdict, sensitivity=topic.sensitivity
                            )
                            if nli_ok:
                                matched = True
                                matched_tier = 2
                                if nli_score is not None:
                                    confidence = round((confidence + nli_score) / 2.0, 4)
                                reason = nli_reason
                                MATCH_TIER_TOTAL.labels(tier="tier2", status="matched").inc()
                            else:
                                matched = False
                                matched_tier = 2
                                reason = nli_reason
                                MATCH_TIER_TOTAL.labels(tier="tier2", status="rejected").inc()
                        else:
                            matched = True
                            matched_tier = 2
                            MATCH_TIER_TOTAL.labels(tier="tier2", status="matched").inc()
                    elif t2_ambig:
                        if self._llm_verifier is not None:
                            if topic.tenant_id not in tenant_quota_cache:
                                tenant = await self._storage.get_tenant(topic.tenant_id)
                                tenant_quota_cache[topic.tenant_id] = (
                                    tenant.llm_daily_quota if tenant is not None else 100
                                )
                            llm_res = await self._llm_verifier.verify_complex_rule(
                                tenant_id=topic.tenant_id,
                                daily_quota=tenant_quota_cache[topic.tenant_id],
                                topic_prompt=topic.prompt,
                                complex_rule=(
                                    "Verify whether this news item genuinely matches "
                                    "the topic intent."
                                ),
                                item_title=sighting.title,
                                item_text=evaluated_text,
                            )
                            matched = llm_res.matched
                            confidence = llm_res.confidence
                            matched_tier = 3
                            reason = llm_res.reason
                            should_cache = not (llm_res.failed_closed or llm_res.quota_exceeded)
                            MATCH_TIER_TOTAL.labels(
                                tier="tier3",
                                status="matched" if matched else "rejected",
                            ).inc()
                        else:
                            matched = False
                            matched_tier = 2
                            reason = "Ambiguous score without Tier-3 verifier"
                            should_cache = False
                            MATCH_TIER_TOTAL.labels(tier="tier2", status="rejected").inc()
                    else:
                        matched = False
                        matched_tier = 2
                        MATCH_TIER_TOTAL.labels(tier="tier2", status="rejected").inc()

                if should_cache:
                    await self._queue.cache_set(
                        cache_key,
                        json.dumps(
                            {
                                "matched": matched,
                                "confidence": confidence,
                                "matched_tier": matched_tier,
                                "reason": reason,
                            }
                        ),
                        ttl_sec=PROMPT_CACHE_TTL_SEC,
                    )

                if matched:
                    decisions.append(
                        TopicMatchDecision(
                            topic=topic,
                            confidence=confidence,
                            matched_tier=matched_tier,
                            matched_keywords=matched_kw,
                            used_cache=False,
                            reason=reason,
                        )
                    )

        return SemanticRouteResult(
            sighting=sighting,
            evaluated_text=evaluated_text,
            embedding=embedding,
            matches=decisions,
        )
