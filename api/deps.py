"""Dependency container and shared Qdrant / Redis keyword-scope sync helpers."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

from fastapi import Depends, HTTPException, Request, status

from core.config import Settings
from core.domain_mapping.section_router import DomainSectionRouter
from core.models.domain import SourcePackItem, Topic, TopicSourceLink, TopicStatus
from core.ports.ml import EmbeddingPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.ports.vector import VectorStorePort

PROBE_JOBS_STREAM = "inofra:probe_jobs"
RAW_SIGHTINGS_STREAM = "inofra:raw_sightings"
PACK_REV_SOURCE_PREFIX = "inofra:pack_rev:source:"
PACK_REV_DOMAIN_PREFIX = "inofra:pack_rev:domain:"


@dataclass(slots=True)
class ControlPlaneServices:
    """Shared runtime services attached to ``app.state.services``."""

    settings: Settings
    storage: StoragePort
    queue: QueuePort
    vector_store: VectorStorePort
    embedder: EmbeddingPort
    section_router: DomainSectionRouter


def get_services(request: Request) -> ControlPlaneServices:
    services: ControlPlaneServices | None = getattr(request.app.state, "services", None)
    if services is None:
        raise RuntimeError("Control plane services are not initialized on app.state.services")
    return services


ServicesDep = Annotated[ControlPlaneServices, Depends(get_services)]


def get_app_settings(services: ServicesDep) -> Settings:
    return services.settings


def get_storage(services: ServicesDep) -> StoragePort:
    return services.storage


def get_queue(services: ServicesDep) -> QueuePort:
    return services.queue


def get_vector_store(services: ServicesDep) -> VectorStorePort:
    return services.vector_store


def get_embedder(services: ServicesDep) -> EmbeddingPort:
    return services.embedder


def get_section_router(services: ServicesDep) -> DomainSectionRouter:
    return services.section_router


SettingsDep = Annotated[Settings, Depends(get_app_settings)]
StorageDep = Annotated[StoragePort, Depends(get_storage)]
QueueDep = Annotated[QueuePort, Depends(get_queue)]
VectorStoreDep = Annotated[VectorStorePort, Depends(get_vector_store)]
EmbedderDep = Annotated[EmbeddingPort, Depends(get_embedder)]
SectionRouterDep = Annotated[DomainSectionRouter, Depends(get_section_router)]


async def enforce_rate_limit(
    queue: QueuePort,
    *,
    bucket: str,
    tenant_id: UUID,
    limit: int = 30,
    window_sec: int = 60,
) -> None:
    """Enforce per-tenant sliding fixed-window rate limit via Redis INCR+EXPIRE."""
    key = f"inofra:ratelimit:{bucket}:{tenant_id}"
    count = await queue.incr_with_ttl(key, ttl_sec=window_sec)
    if count > limit:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded; please retry shortly",
        )


def scope_keys_from_links(links: Iterable[TopicSourceLink]) -> list[str]:
    """Extract unique Redis keyword-index scope keys from TopicSourceLinks."""
    keys: list[str] = []
    for link in links:
        if link.source_id is not None:
            keys.append(f"source:{link.source_id}")
        if link.domain_id is not None:
            keys.append(f"domain:{link.domain_id}")
        if link.pack_id is not None:
            keys.append(f"pack:{link.pack_id}")
    return list(dict.fromkeys(keys))


async def invalidate_kw_scopes(queue: QueuePort, scope_keys: Iterable[str]) -> None:
    """Increment Redis kw_ver and publish kw_invalidations for each unique scope."""
    for scope_key in dict.fromkeys(scope_keys):
        await queue.incr_kw_version(scope_key)
        await queue.publish_kw_invalidation(scope_key)


async def invalidate_pack_rev_cache(queue: QueuePort, items: Iterable[SourcePackItem]) -> None:
    """Invalidate Redis reverse pack lookup cache for affected sources and domains."""
    for item in items:
        if item.source_id is not None:
            await queue.cache_delete(f"{PACK_REV_SOURCE_PREFIX}{item.source_id}")
        if item.domain_id is not None:
            await queue.cache_delete(f"{PACK_REV_DOMAIN_PREFIX}{item.domain_id}")


async def sync_topic_vector(
    topic: Topic,
    *,
    storage: StoragePort,
    vector_store: VectorStorePort,
    embedder: EmbeddingPort,
    links: list[TopicSourceLink] | None = None,
) -> list[TopicSourceLink]:
    """Upsert or delete topic vector in Qdrant ``inofra_topics`` based on TopicStatus."""
    resolved_links = links if links is not None else await storage.list_topic_links(topic.id)

    if topic.status != TopicStatus.ACTIVE:
        await vector_store.delete_topic_vector(topic.id)
        return resolved_links

    source_ids: list[UUID] = []
    domain_ids: list[UUID] = []
    pack_ids: list[UUID] = []

    for link in resolved_links:
        if link.source_id is not None:
            source_ids.append(link.source_id)
        if link.section_id is not None:
            sec_source = await storage.get_source_by_section_id(link.section_id)
            if sec_source is not None:
                source_ids.append(sec_source.id)
        if link.domain_id is not None:
            domain_ids.append(link.domain_id)
        if link.pack_id is not None:
            pack_ids.append(link.pack_id)

    embedding = await embedder.embed_query(topic.prompt)
    await vector_store.upsert_topic_vector(
        topic.id,
        embedding,
        tenant_id=topic.tenant_id,
        source_ids=list(dict.fromkeys(source_ids)),
        domain_ids=list(dict.fromkeys(domain_ids)),
        pack_ids=list(dict.fromkeys(pack_ids)),
    )
    return resolved_links
