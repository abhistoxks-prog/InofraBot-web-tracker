"""Production Qdrant vector store adapter implementing VectorStorePort."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    Distance,
    FieldCondition,
    Filter,
    MatchAny,
    MatchValue,
    PayloadSchemaType,
    PointIdsList,
    PointStruct,
    SearchParams,
    VectorParams,
)

from core.config import get_settings
from core.ports.vector import DomainSectionVectorMatch, TopicVectorMatch

TOPICS_COLLECTION = "inofra_topics"
DOMAIN_SECTIONS_COLLECTION = "inofra_domain_sections"


class QdrantVectorAdapter:
    """Async Qdrant implementation of VectorStorePort using query_points()."""

    def __init__(self, client_or_url: AsyncQdrantClient | str | None = None) -> None:
        if isinstance(client_or_url, AsyncQdrantClient):
            self._client = client_or_url
            self._owns_client = False
        else:
            url = client_or_url or get_settings().QDRANT_URL
            self._client = AsyncQdrantClient(url=url, timeout=15, trust_env=False)
            self._owns_client = True

    @property
    def client(self) -> AsyncQdrantClient:
        return self._client

    async def close(self) -> None:
        if self._owns_client:
            await self._client.close()

    async def ping(self) -> None:
        await self._client.get_collections()

    async def ensure_collections(self, vector_dim: int = 384) -> None:
        if not await self._client.collection_exists(TOPICS_COLLECTION):
            await self._client.create_collection(
                collection_name=TOPICS_COLLECTION,
                vectors_config=VectorParams(size=vector_dim, distance=Distance.COSINE),
            )
        for field_name in ("tenant_id", "source_ids", "domain_ids", "pack_ids"):
            await self._client.create_payload_index(
                collection_name=TOPICS_COLLECTION,
                field_name=field_name,
                field_schema=PayloadSchemaType.KEYWORD,
            )

        if not await self._client.collection_exists(DOMAIN_SECTIONS_COLLECTION):
            await self._client.create_collection(
                collection_name=DOMAIN_SECTIONS_COLLECTION,
                vectors_config=VectorParams(size=vector_dim, distance=Distance.COSINE),
            )
        await self._client.create_payload_index(
            collection_name=DOMAIN_SECTIONS_COLLECTION,
            field_name="domain_id",
            field_schema=PayloadSchemaType.KEYWORD,
        )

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
            "source_ids": [str(sid) for sid in source_ids],
            "domain_ids": [str(did) for did in domain_ids],
            "pack_ids": [str(pid) for pid in pack_ids],
        }
        await self._client.upsert(
            collection_name=TOPICS_COLLECTION,
            points=[
                PointStruct(
                    id=str(topic_id),
                    vector=list(embedding),
                    payload=payload,
                )
            ],
            wait=True,
        )

    async def delete_topic_vector(self, topic_id: UUID) -> None:
        await self._client.delete(
            collection_name=TOPICS_COLLECTION,
            points_selector=PointIdsList(points=[str(topic_id)]),
            wait=True,
        )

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
        should_conditions: list[FieldCondition] = []
        if source_id is not None:
            should_conditions.append(
                FieldCondition(key="source_ids", match=MatchValue(value=str(source_id)))
            )
        if domain_id is not None:
            should_conditions.append(
                FieldCondition(key="domain_ids", match=MatchValue(value=str(domain_id)))
            )
        if pack_ids:
            should_conditions.append(
                FieldCondition(
                    key="pack_ids",
                    match=MatchAny(any=[str(pid) for pid in pack_ids]),
                )
            )
        if not should_conditions:
            return []

        response = await self._client.query_points(
            collection_name=TOPICS_COLLECTION,
            query=list(embedding),
            query_filter=Filter(should=should_conditions),
            score_threshold=score_threshold,
            limit=limit,
            search_params=SearchParams(hnsw_ef=hnsw_ef),
            with_payload=True,
        )
        return [
            TopicVectorMatch(
                topic_id=UUID(str(point.id)),
                score=float(point.score),
                payload=dict(point.payload or {}),
            )
            for point in response.points
        ]

    async def upsert_domain_section_vectors(
        self, items: list[tuple[UUID, UUID, list[float], dict[str, Any]]]
    ) -> None:
        if not items:
            return
        points = [
            PointStruct(
                id=str(section_id),
                vector=list(embedding),
                payload={
                    **dict(payload),
                    "section_id": str(section_id),
                    "domain_id": str(domain_id),
                },
            )
            for section_id, domain_id, embedding, payload in items
        ]
        await self._client.upsert(
            collection_name=DOMAIN_SECTIONS_COLLECTION,
            points=points,
            wait=True,
        )

    async def query_domain_sections(
        self,
        domain_id: UUID,
        embedding: list[float],
        *,
        score_threshold: float = 0.35,
        limit: int = 100,
    ) -> list[DomainSectionVectorMatch]:
        response = await self._client.query_points(
            collection_name=DOMAIN_SECTIONS_COLLECTION,
            query=list(embedding),
            query_filter=Filter(
                must=[FieldCondition(key="domain_id", match=MatchValue(value=str(domain_id)))]
            ),
            score_threshold=score_threshold,
            limit=limit,
            with_payload=True,
        )
        return [
            DomainSectionVectorMatch(
                section_id=UUID(str(point.id)),
                domain_id=domain_id,
                score=float(point.score),
                payload=dict(point.payload or {}),
            )
            for point in response.points
        ]
