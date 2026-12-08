"""In-memory FakeEmbeddingAdapter, FakeRerankerAdapter, and FakeKeywordIndex."""

from __future__ import annotations

import hashlib
import re
from uuid import UUID

import numpy as np

from core.models.domain import CENTROID_DIM
from core.ports.ml import KeywordMatch

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def _hash_text_embedding(text: str, dim: int = CENTROID_DIM) -> list[float]:
    vec = np.zeros(dim, dtype=np.float32)
    tokens = _TOKEN_RE.findall(text.lower())
    if not tokens:
        vec[0] = 1.0
        return vec.tolist()
    for tok in tokens:
        digest = hashlib.sha256(tok.encode("utf-8")).digest()
        idx = int.from_bytes(digest[:4], "little") % dim
        sign = 1.0 if (digest[4] & 1) == 0 else -1.0
        vec[idx] += sign
    norm = float(np.linalg.norm(vec))
    if norm > 0:
        vec /= norm
    return vec.tolist()


class FakeEmbeddingAdapter:
    """Deterministic bag-of-tokens hash embedder (384-dim) for unit tests only."""

    def __init__(
        self, model_id: str = "fake/bge-small-en-v1.5", dimension: int = CENTROID_DIM
    ) -> None:
        self._model_id = model_id
        self._dimension = dimension

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def dimension(self) -> int:
        return self._dimension

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        return [_hash_text_embedding(t, self._dimension) for t in texts]

    async def embed_query(self, text: str) -> list[float]:
        return _hash_text_embedding(text, self._dimension)


class FakeRerankerAdapter:
    """Deterministic lexical-overlap reranker for unit tests only."""

    def __init__(self, model_id: str = "fake/ms-marco-MiniLM-L-6-v2") -> None:
        self._model_id = model_id

    @property
    def model_id(self) -> str:
        return self._model_id

    async def rerank_pairs(self, pairs: list[tuple[str, str]]) -> list[float]:
        scores: list[float] = []
        for query, doc in pairs:
            q_tokens = set(_TOKEN_RE.findall(query.lower()))
            d_tokens = set(_TOKEN_RE.findall(doc.lower()))
            if not q_tokens:
                scores.append(0.0)
                continue
            overlap = len(q_tokens & d_tokens) / len(q_tokens)
            scores.append(min(1.0, max(0.0, overlap)))
        return scores


class FakeKeywordIndex:
    """Word-boundary-safe keyword index fake."""

    def __init__(self) -> None:
        self._scopes: dict[str, dict[UUID, list[tuple[str, re.Pattern[str]]]]] = {}

    async def rebuild_scope(
        self, scope_key: str, topic_keywords: dict[UUID, list[str]]
    ) -> None:
        compiled: dict[UUID, list[tuple[str, re.Pattern[str]]]] = {}
        for topic_id, terms in topic_keywords.items():
            patterns: list[tuple[str, re.Pattern[str]]] = []
            for term in terms:
                cleaned = term.strip()
                if not cleaned:
                    continue
                pat = re.compile(
                    rf"(?<![A-Za-z0-9_]){re.escape(cleaned)}(?![A-Za-z0-9_])",
                    re.IGNORECASE,
                )
                patterns.append((cleaned, pat))
            if patterns:
                compiled[topic_id] = patterns
        self._scopes[scope_key] = compiled

    async def match_scopes(self, scope_keys: list[str], text: str) -> list[KeywordMatch]:
        matched_by_topic: dict[UUID, list[str]] = {}
        for scope_key in scope_keys:
            for topic_id, patterns in self._scopes.get(scope_key, {}).items():
                for term, pat in patterns:
                    if pat.search(text):
                        bucket = matched_by_topic.setdefault(topic_id, [])
                        if term not in bucket:
                            bucket.append(term)
        return [
            KeywordMatch(topic_id=tid, matched_terms=terms)
            for tid, terms in matched_by_topic.items()
        ]
