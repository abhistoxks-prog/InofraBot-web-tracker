"""Local ML embedding, cross-encoder reranker, and keyword index ports."""

from __future__ import annotations

from typing import Protocol
from uuid import UUID

from core.models.domain import InofraModel


class EmbeddingPort(Protocol):
    @property
    def model_id(self) -> str: ...

    @property
    def dimension(self) -> int: ...

    async def embed_texts(self, texts: list[str]) -> list[list[float]]: ...

    async def embed_query(self, text: str) -> list[float]: ...


class RerankerPort(Protocol):
    @property
    def model_id(self) -> str: ...

    async def rerank_pairs(self, pairs: list[tuple[str, str]]) -> list[float]: ...


class KeywordMatch(InofraModel):
    topic_id: UUID
    matched_terms: list[str]


class KeywordIndexPort(Protocol):
    async def rebuild_scope(
        self, scope_key: str, topic_keywords: dict[UUID, list[str]]
    ) -> None: ...

    async def match_scopes(self, scope_keys: list[str], text: str) -> list[KeywordMatch]: ...


class NliVerdict(InofraModel):
    entailment: float | None = None
    contradiction: float | None = None
    available: bool = True


class NliIntentPort(Protocol):
    async def verify_entailment(self, premise: str, hypothesis: str) -> NliVerdict: ...
