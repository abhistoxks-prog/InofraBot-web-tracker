"""Demand-driven zero-waste DomainSection router (DORMANT <-> ACTIVE)."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from core.models.domain import Domain, DomainSection, SourceStatus, Topic, TopicSourceLink
from core.models.events import ProbeJobEvent
from core.ports.ml import EmbeddingPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.ports.vector import VectorStorePort

PROBE_JOBS_STREAM = "inofra:probe_jobs"


class DomainSectionRouter:
    """Routes Topics to relevant DomainSections and activates/deactivates WatchSurfaces."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        embedder: EmbeddingPort,
        vector_store: VectorStorePort,
        score_threshold: float = 0.38,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._embedder = embedder
        self._vector_store = vector_store
        self._score_threshold = score_threshold

    async def route_and_activate_topic(
        self, topic: Topic, domain: Domain
    ) -> list[DomainSection]:
        """Match topic against embedded DomainSections and activate matching surfaces only."""
        query_parts = [topic.name, topic.prompt, *topic.keywords]
        query_text = " ".join(part.strip() for part in query_parts if part and part.strip())
        if not query_text:
            return []

        query_vec = await self._embedder.embed_query(query_text)
        matches = await self._vector_store.query_domain_sections(
            domain.id,
            query_vec,
            score_threshold=self._score_threshold,
            limit=100,
        )
        if not matches:
            return []

        existing_links = await self._storage.list_topic_links(topic.id)
        existing_section_ids = {
            link.section_id for link in existing_links if link.section_id is not None
        }

        now = datetime.now(UTC)
        activated_sections: list[DomainSection] = []

        for match in matches:
            if match.section_id not in existing_section_ids:
                await self._storage.ensure_topic_source_link(
                    TopicSourceLink(
                        id=uuid4(),
                        topic_id=topic.id,
                        domain_id=domain.id,
                        section_id=match.section_id,
                        created_at=now,
                    )
                )
                existing_section_ids.add(match.section_id)

            (
                active_sec,
                source,
                src_created,
            ) = await self._storage.activate_section_and_ensure_source(match.section_id)
            activated_sections.append(active_sec)

            if src_created or source.status == SourceStatus.PROBING:
                probe_job = ProbeJobEvent(
                    job_id=uuid4(),
                    job_type="PROBE_SOURCE",
                    source_id=source.id,
                    domain_id=domain.id,
                    target_url=source.canonical_base_url,
                    tracking_mode_hint=source.tracking_mode_hint,
                    requested_by_tenant_id=topic.tenant_id,
                    created_at=now,
                )
                await self._queue.publish(PROBE_JOBS_STREAM, probe_job.model_dump(mode="json"))

        return activated_sections

    async def deactivate_unused_surfaces(
        self,
        source_ids: list[UUID] | None = None,
        *,
        domain_id: UUID | None = None,
    ) -> list[UUID]:
        """Flip Sources and DomainSections back to DORMANT iff remaining active links == 0."""
        targets: list[UUID] = list(source_ids or [])
        if not targets and domain_id is not None:
            sections = await self._storage.list_domain_sections(
                domain_id, tenant_id=None, is_admin=True
            )
            for sec, _count in sections:
                src = await self._storage.get_source_by_section_id(sec.id)
                if src is not None:
                    targets.append(src.id)

        deactivated: list[UUID] = []
        for source_id in dict.fromkeys(targets):
            if await self._storage.deactivate_unused_surface(source_id):
                deactivated.append(source_id)
        return deactivated
