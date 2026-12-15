"""Vector store port protocol."""

from __future__ import annotations

from typing import Any, Protocol
from uuid import UUID

from pydantic import Field

from core.models.domain import InofraModel


class TopicVectorMatch(InofraModel):
    topic_id: UUID
    score: float
    payload: dict[str, Any] = Field(default_factory=dict)


class DomainSectionVectorMatch(InofraModel):
    section_id: UUID
    domain_id: UUID
    score: float
    payload: dict[str, Any] = Field(default_factory=dict)


class VectorStorePort(Protocol):
    async def ping(self) -> None:
        """Raise if the vector store is unreachable (used by ``/ready``)."""
        ...

    async def ensure_collections(self, vector_dim: int = 384) -> None: ...

    async def upsert_topic_vector(
        self,
        topic_id: UUID,
        embedding: list[float],
        *,
        tenant_id: UUID,
        source_ids: list[UUID],
        domain_ids: list[UUID],
        pack_ids: list[UUID],
    ) -> None: ...

    async def delete_topic_vector(self, topic_id: UUID) -> None: ...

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
    ) -> list[TopicVectorMatch]: ...

    async def upsert_domain_section_vectors(
        self, items: list[tuple[UUID, UUID, list[float], dict[str, Any]]]
    ) -> None: ...

    async def query_domain_sections(
        self,
        domain_id: UUID,
        embedding: list[float],
        *,
        score_threshold: float = 0.35,
        limit: int = 100,
    ) -> list[DomainSectionVectorMatch]: ...
