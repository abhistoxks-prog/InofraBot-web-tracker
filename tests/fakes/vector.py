"""In-memory FakeVectorStoreAdapter for pure unit tests."""

from __future__ import annotations

from typing import Any
from uuid import UUID

import numpy as np

from core.ports.vector import DomainSectionVectorMatch, TopicVectorMatch


def _cosine(a: list[float], b: list[float]) -> float:
    va = np.asarray(a, dtype=np.float32)
    vb = np.asarray(b, dtype=np.float32)
    na = float(np.linalg.norm(va))
    nb = float(np.linalg.norm(vb))
    if na == 0.0 or nb == 0.0:
        return 0.0
    return float(np.dot(va, vb) / (na * nb))


class FakeVectorStoreAdapter:
    """Pure in-memory implementation of VectorStorePort for unit tests."""

    def __init__(self) -> None:
        self.vector_dim = 384
        self.topic_vectors: dict[UUID, tuple[list[float], dict[str, Any]]] = {}
        self.section_vectors: dict[UUID, tuple[UUID, list[float], dict[str, Any]]] = {}

    async def ping(self) -> None:
        return None

    async def ensure_collections(self, vector_dim: int = 384) -> None:
        self.vector_dim = vector_dim

    async def upsert_topic_vector(
        self,
        topic_id: UUID,
        embedding: list[float],
        *,
        tenant_id: UUID,
        source_ids: list[UUID],
        domain_ids: list[UUID],
        pack_ids: list[UUID],
    ) -> None:
        payload = {
            "tenant_id": str(tenant_id),
            "source_ids": [str(x) for x in source_ids],
            "domain_ids": [str(x) for x in domain_ids],
            "pack_ids": [str(x) for x in pack_ids],
        }
        self.topic_vectors[topic_id] = (list(embedding), payload)

    async def delete_topic_vector(self, topic_id: UUID) -> None:
        self.topic_vectors.pop(topic_id, None)

    async def query_matching_topics(
        self,
        embedding: list[float],
        *,
        source_id: UUID | None,
        domain_id: UUID | None,
        pack_ids: list[UUID],
        score_threshold: float,
        limit: int = 1000,
        hnsw_ef: int = 512,
    ) -> list[TopicVectorMatch]:
        _ = hnsw_ef
        pack_strs = {str(p) for p in pack_ids}
        matches: list[TopicVectorMatch] = []
        for topic_id, (vec, payload) in self.topic_vectors.items():
            src_match = source_id is not None and str(source_id) in payload.get("source_ids", [])
            dom_match = domain_id is not None and str(domain_id) in payload.get("domain_ids", [])
            pack_match = bool(pack_strs & set(payload.get("pack_ids", [])))
            if not (src_match or dom_match or pack_match):
                continue
            score = _cosine(embedding, vec)
            if score >= score_threshold:
                matches.append(TopicVectorMatch(topic_id=topic_id, score=score, payload=payload))
        matches.sort(key=lambda m: m.score, reverse=True)
        return matches[:limit]

    async def upsert_domain_section_vectors(
        self, items: list[tuple[UUID, UUID, list[float], dict[str, Any]]]
    ) -> None:
        for section_id, domain_id, vec, payload in items:
            self.section_vectors[section_id] = (domain_id, list(vec), dict(payload))

    async def query_domain_sections(
        self,
        domain_id: UUID,
        embedding: list[float],
        *,
        score_threshold: float = 0.35,
        limit: int = 100,
    ) -> list[DomainSectionVectorMatch]:
        matches: list[DomainSectionVectorMatch] = []
        for section_id, (dom_id, vec, payload) in self.section_vectors.items():
            if dom_id != domain_id:
                continue
            score = _cosine(embedding, vec)
            if score >= score_threshold:
                matches.append(
                    DomainSectionVectorMatch(
                        section_id=section_id,
                        domain_id=dom_id,
                        score=score,
                        payload=payload,
                    )
                )
        matches.sort(key=lambda m: m.score, reverse=True)
        return matches[:limit]
