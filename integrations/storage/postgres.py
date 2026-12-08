"""Production Postgres 16 adapter implementing StoragePort."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import numpy as np
import sqlalchemy as sa
from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy import delete, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from core.config import get_settings
from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    AlertFeedback,
    AlertFeedbackType,
    ApiKey,
    CrawlFrontierPage,
    DetectionLayer,
    Domain,
    DomainScope,
    DomainSection,
    FrontierPageStatus,
    MappingStatus,
    RobotsPolicy,
    ScrapeTrigger,
    SeenItem,
    Source,
    SourcePack,
    SourcePackItem,
    SourceStatus,
    StoryCluster,
    StoryEventType,
    Tenant,
    TenantRole,
    Topic,
    TopicSensitivity,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
    TrackingModeHint,
    VerifiedMatchEvent,
    WebhookStatus,
    WebhookSubscription,
    WebSubPendingIntent,
)
from core.normalization.url import canonicalize_url, registrable_domain
from integrations.storage.models import (
    AlertFeedbackRow,
    ApiKeyRow,
    CrawlFrontierPageRow,
    DomainRow,
    DomainSectionRow,
    ScrapeTriggerRow,
    SeenItemRow,
    SourcePackItemRow,
    SourcePackRow,
    SourceRow,
    StoryClusterRow,
    TenantRow,
    TopicRow,
    TopicSourceLinkRow,
    VerifiedMatchEventRow,
    WebhookSubscriptionRow,
    WebSubPendingIntentRow,
)


def _strip_bpchar(value: str | None) -> str | None:
    return value.rstrip() if value is not None else None


def _normalize_embedding(embedding: list[float]) -> np.ndarray:
    vec = np.asarray(embedding, dtype=np.float32)
    if vec.shape != (CENTROID_DIM,):
        padded = np.zeros(CENTROID_DIM, dtype=np.float32)
        n = min(len(embedding), CENTROID_DIM)
        padded[:n] = vec[:n]
        vec = padded
    norm = float(np.linalg.norm(vec))
    if norm > 0.0:
        vec = vec / norm
    return vec


def _row_to_tenant(row: TenantRow) -> Tenant:
    return Tenant(
        id=row.id,
        name=row.name,
        role=TenantRole(row.role),
        llm_daily_quota=row.llm_daily_quota,
        created_at=row.created_at,
    )


def _row_to_api_key(row: ApiKeyRow) -> ApiKey:
    return ApiKey(
        id=row.id,
        tenant_id=row.tenant_id,
        name=row.name,
        key_hash=row.key_hash.rstrip(),
        role=TenantRole(row.role),
        created_at=row.created_at,
        revoked_at=row.revoked_at,
    )


def _row_to_topic(row: TopicRow) -> Topic:
    return Topic(
        id=row.id,
        tenant_id=row.tenant_id,
        name=row.name,
        prompt=row.prompt,
        keywords=list(row.keywords),
        must_contain=list(row.must_contain),
        negative_keywords=list(row.negative_keywords),
        complex_rule=row.complex_rule,
        sensitivity=TopicSensitivity(row.sensitivity),
        status=TopicStatus(row.status),
        created_at=row.created_at,
    )


def _row_to_domain(row: DomainRow) -> Domain:
    return Domain(
        id=row.id,
        root_domain=row.root_domain,
        scope=DomainScope(row.scope),
        mapping_status=MappingStatus(row.mapping_status),
        max_depth=row.max_depth,
        max_pages=row.max_pages,
        allow_patterns=list(row.allow_patterns),
        deny_patterns=list(row.deny_patterns),
        discovered_subdomains=list(row.discovered_subdomains),
        robots_policy=RobotsPolicy(row.robots_policy),
        politeness_rpm=row.politeness_rpm,
        reliability_score=row.reliability_score,
        last_mapped_at=row.last_mapped_at,
        remap_interval_hours=row.remap_interval_hours,
        created_at=row.created_at,
    )


def _row_to_domain_section(row: DomainSectionRow) -> DomainSection:
    return DomainSection(
        id=row.id,
        domain_id=row.domain_id,
        parent_url=row.parent_url,
        url_prefix=row.url_prefix,
        section_title=row.section_title,
        category=row.category,
        discovery_origin=row.discovery_origin,
        sample_child_titles=list(row.sample_child_titles),
        semantic_summary=row.semantic_summary,
        activation_state=ActivationState(row.activation_state),
        created_at=row.created_at,
    )


def _row_to_source(row: SourceRow) -> Source:
    return Source(
        id=row.id,
        domain_id=row.domain_id,
        section_id=row.section_id,
        owner_tenant_id=row.owner_tenant_id,
        name=row.name,
        canonical_base_url=row.canonical_base_url,
        domain=row.domain,
        surface_type=row.surface_type,
        tracking_mode=TrackingMode(row.tracking_mode),
        tracking_mode_hint=TrackingModeHint(row.tracking_mode_hint),
        active_method=DetectionLayer(row.active_method),
        method_config=dict(row.method_config or {}),
        discovered_methods_history=list(row.discovered_methods_history or []),
        etag=row.etag,
        last_modified=row.last_modified,
        last_content_hash=_strip_bpchar(row.last_content_hash),
        last_text_snapshot=bytes(row.last_text_snapshot)
        if row.last_text_snapshot is not None
        else None,
        emit_recent_hours=row.emit_recent_hours,
        websub_hub_url=row.websub_hub_url,
        websub_lease_expires_at=row.websub_lease_expires_at,
        ingest_secret_encrypted=row.ingest_secret_encrypted,
        stream_cursor=row.stream_cursor,
        avg_update_cadence_sec=row.avg_update_cadence_sec,
        cache_304_ratio=row.cache_304_ratio,
        heat_score=row.heat_score,
        poll_interval_sec=row.poll_interval_sec,
        min_interval_sec=row.min_interval_sec,
        max_interval_sec=row.max_interval_sec,
        next_poll_at=row.next_poll_at,
        status=SourceStatus(row.status),
        consecutive_failures=row.consecutive_failures,
        baselined_at=row.baselined_at,
        created_at=row.created_at,
    )


def _row_to_frontier_page(row: CrawlFrontierPageRow) -> CrawlFrontierPage:
    return CrawlFrontierPage(
        id=row.id,
        domain_id=row.domain_id,
        canonical_url=row.canonical_url,
        depth=row.depth,
        discovered_from_url=row.discovered_from_url,
        etag=row.etag,
        last_modified=row.last_modified,
        content_hash=_strip_bpchar(row.content_hash),
        last_text_snapshot=bytes(row.last_text_snapshot)
        if row.last_text_snapshot is not None
        else None,
        heat_score=row.heat_score,
        change_count=row.change_count,
        leased_until=row.leased_until,
        next_check_at=row.next_check_at,
        status=FrontierPageStatus(row.status),
        created_at=row.created_at,
    )


def _row_to_pack(row: SourcePackRow) -> SourcePack:
    return SourcePack(
        id=row.id,
        name=row.name,
        description=row.description,
        is_global=row.is_global,
        tenant_id=row.tenant_id,
        created_at=row.created_at,
    )


def _row_to_pack_item(row: SourcePackItemRow) -> SourcePackItem:
    return SourcePackItem(
        id=row.id,
        pack_id=row.pack_id,
        domain_id=row.domain_id,
        source_id=row.source_id,
        created_at=row.created_at,
    )


def _row_to_link(row: TopicSourceLinkRow) -> TopicSourceLink:
    return TopicSourceLink(
        id=row.id,
        topic_id=row.topic_id,
        source_id=row.source_id,
        domain_id=row.domain_id,
        section_id=row.section_id,
        pack_id=row.pack_id,
        created_at=row.created_at,
    )


def _row_to_seen_item(row: SeenItemRow) -> SeenItem:
    return SeenItem(
        source_id=row.source_id,
        canonical_url=row.canonical_url,
        content_hash=row.content_hash.rstrip(),
        last_lastmod_at=row.last_lastmod_at,
        last_text_snapshot=bytes(row.last_text_snapshot)
        if row.last_text_snapshot is not None
        else None,
        first_seen_at=row.first_seen_at,
    )


def _row_to_cluster(row: StoryClusterRow) -> StoryCluster:
    return StoryCluster(
        id=row.id,
        topic_id=row.topic_id,
        primary_canonical_url=row.primary_canonical_url,
        canonical_urls=list(row.canonical_urls),
        representative_title=row.representative_title,
        centroid_embedding=bytes(row.centroid_embedding),
        entities=list(row.entities),
        source_count=row.source_count,
        first_seen_at=row.first_seen_at,
        last_seen_at=row.last_seen_at,
    )


def _row_to_websub_intent(row: WebSubPendingIntentRow) -> WebSubPendingIntent:
    return WebSubPendingIntent(
        id=row.id,
        source_id=row.source_id,
        hub_url=row.hub_url,
        topic_url=row.topic_url,
        verify_token_hash=row.verify_token_hash.rstrip(),
        secret_encrypted=row.secret_encrypted,
        lease_seconds=row.lease_seconds,
        expires_at=row.expires_at,
        verified_at=row.verified_at,
        created_at=row.created_at,
    )


def _row_to_webhook(row: WebhookSubscriptionRow) -> WebhookSubscription:
    return WebhookSubscription(
        id=row.id,
        tenant_id=row.tenant_id,
        target_url=row.target_url,
        secret_encrypted=row.secret_encrypted,
        event_types=[StoryEventType(et) for et in row.event_types],
        topic_ids=list(row.topic_ids),
        status=WebhookStatus(row.status),
        consecutive_failures=row.consecutive_failures,
        circuit_opened_at=row.circuit_opened_at,
        created_at=row.created_at,
    )


def _row_to_scrape_trigger(row: ScrapeTriggerRow) -> ScrapeTrigger:
    return ScrapeTrigger(
        id=row.id,
        dedup_key=row.dedup_key.rstrip(),
        canonical_url=row.canonical_url,
        trigger_reason=row.trigger_reason,  # type: ignore[arg-type]
        content_hash=_strip_bpchar(row.content_hash),
        diff_summary=row.diff_summary,
        source_id=row.source_id,
        domain_id=row.domain_id,
        created_at=row.created_at,
    )


def _row_to_event(row: VerifiedMatchEventRow) -> VerifiedMatchEvent:
    return VerifiedMatchEvent(
        id=row.id,
        tenant_id=row.tenant_id,
        topic_id=row.topic_id,
        source_id=row.source_id,
        domain_id=row.domain_id,
        section_id=row.section_id,
        story_cluster_id=row.story_cluster_id,
        scrape_trigger_id=row.scrape_trigger_id,
        event_type=StoryEventType(row.event_type),
        canonical_url=row.canonical_url,
        title=row.title,
        snippet=row.snippet,
        diff_summary=row.diff_summary,
        confidence=row.confidence,
        matched_tier=row.matched_tier,
        matched_keywords=list(row.matched_keywords),
        created_at=row.created_at,
    )


def _row_to_feedback(row: AlertFeedbackRow) -> AlertFeedback:
    return AlertFeedback(
        id=row.id,
        event_id=row.event_id,
        tenant_id=row.tenant_id,
        topic_id=row.topic_id,
        feedback_type=AlertFeedbackType(row.feedback_type),
        added_negative_keyword=row.added_negative_keyword,
        created_at=row.created_at,
    )


class PostgresStorageAdapter:
    """Async SQLAlchemy 2.0 + asyncpg implementation of StoragePort."""

    def __init__(
        self,
        database_url_or_engine: str | AsyncEngine | None = None,
        *,
        fernet: MultiFernet | None = None,
        encryption_keys: str | None = None,
        pool_size: int = 10,
        max_overflow: int = 10,
    ) -> None:
        if isinstance(database_url_or_engine, AsyncEngine):
            self._engine = database_url_or_engine
            self._owns_engine = False
        else:
            url = database_url_or_engine or get_settings().DATABASE_URL
            if url.startswith("postgresql://"):
                url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
            self._engine = create_async_engine(
                url,
                pool_size=pool_size,
                max_overflow=max_overflow,
                pool_pre_ping=True,
            )
            self._owns_engine = True

        self._session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
            self._engine, expire_on_commit=False
        )

        if fernet is not None:
            self._fernet = fernet
        elif encryption_keys is not None:
            fernets = [
                Fernet(part.strip().encode("ascii"))
                for part in encryption_keys.split(",")
                if part.strip()
            ]
            if not fernets:
                raise ValueError("encryption_keys must contain at least one valid Fernet key")
            self._fernet = MultiFernet(fernets)
        else:
            self._fernet = get_settings().build_multifernet()

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    async def close(self) -> None:
        if self._owns_engine:
            await self._engine.dispose()

    # -----------------------------------------------------------------------
    # Tenants & Auth
    # -----------------------------------------------------------------------

    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None:
        async with self._session_factory() as session:
            row = await session.scalar(select(ApiKeyRow).where(ApiKeyRow.key_hash == key_hash))
            return _row_to_api_key(row) if row is not None else None

    async def get_tenant(self, tenant_id: UUID) -> Tenant | None:
        async with self._session_factory() as session:
            row = await session.get(TenantRow, tenant_id)
            return _row_to_tenant(row) if row is not None else None

    async def create_tenant_with_key(
        self,
        *,
        name: str,
        role: TenantRole,
        key_hash: str,
        llm_daily_quota: int = 100,
        key_name: str = "default",
    ) -> tuple[Tenant, ApiKey]:
        now = datetime.now(UTC)
        tenant_row = TenantRow(
            id=uuid4(),
            name=name,
            role=role.value,
            llm_daily_quota=llm_daily_quota,
            created_at=now,
        )
        key_row = ApiKeyRow(
            id=uuid4(),
            tenant_id=tenant_row.id,
            name=key_name,
            key_hash=key_hash,
            role=role.value,
            created_at=now,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(tenant_row)
                await session.flush()
                session.add(key_row)
        return _row_to_tenant(tenant_row), _row_to_api_key(key_row)

    # -----------------------------------------------------------------------
    # Topics & Links
    # -----------------------------------------------------------------------

    async def create_topic(self, topic: Topic) -> Topic:
        row = TopicRow(
            id=topic.id,
            tenant_id=topic.tenant_id,
            name=topic.name,
            prompt=topic.prompt,
            keywords=list(topic.keywords),
            must_contain=list(topic.must_contain),
            negative_keywords=list(topic.negative_keywords),
            complex_rule=topic.complex_rule,
            sensitivity=topic.sensitivity.value,
            status=topic.status.value,
            created_at=topic.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_topic(row)

    async def get_topic(self, topic_id: UUID) -> Topic | None:
        async with self._session_factory() as session:
            row = await session.get(TopicRow, topic_id)
            return _row_to_topic(row) if row is not None else None

    async def list_topics(self, tenant_id: UUID) -> list[Topic]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(TopicRow)
                    .where(TopicRow.tenant_id == tenant_id)
                    .order_by(TopicRow.created_at.desc())
                )
            ).all()
            return [_row_to_topic(r) for r in rows]

    async def update_topic(self, topic: Topic) -> Topic:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(TopicRow, topic.id)
                if row is None:
                    raise KeyError(f"Topic not found: {topic.id}")
                row.name = topic.name
                row.prompt = topic.prompt
                row.keywords = list(topic.keywords)
                row.must_contain = list(topic.must_contain)
                row.negative_keywords = list(topic.negative_keywords)
                row.complex_rule = topic.complex_rule
                row.sensitivity = topic.sensitivity.value
                row.status = topic.status.value
            return _row_to_topic(row)

    async def delete_topic(self, topic_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(delete(TopicRow).where(TopicRow.id == topic_id))
                return (res.rowcount or 0) > 0

    async def list_active_topics_for_matching(self) -> list[Topic]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(TopicRow).where(TopicRow.status == TopicStatus.ACTIVE.value)
                )
            ).all()
            return [_row_to_topic(r) for r in rows]

    async def list_topics_subscribed_to_domain(self, domain_id: UUID) -> list[Topic]:
        async with self._session_factory() as session:
            pack_subq = select(SourcePackItemRow.pack_id).where(
                SourcePackItemRow.domain_id == domain_id
            )
            stmt = (
                select(TopicRow)
                .join(TopicSourceLinkRow, TopicSourceLinkRow.topic_id == TopicRow.id)
                .where(
                    TopicRow.status == TopicStatus.ACTIVE.value,
                    or_(
                        TopicSourceLinkRow.domain_id == domain_id,
                        TopicSourceLinkRow.pack_id.in_(pack_subq),
                    ),
                )
                .distinct()
            )
            rows = (await session.scalars(stmt)).all()
            return [_row_to_topic(r) for r in rows]

    # -----------------------------------------------------------------------
    # TopicSourceLinks & Reference Counts
    # -----------------------------------------------------------------------

    async def add_topic_source_link(self, link: TopicSourceLink) -> TopicSourceLink:
        row = TopicSourceLinkRow(
            id=link.id,
            topic_id=link.topic_id,
            source_id=link.source_id,
            domain_id=link.domain_id,
            section_id=link.section_id,
            pack_id=link.pack_id,
            created_at=link.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_link(row)

    async def remove_topic_source_link(
        self, topic_id: UUID, link_id: UUID
    ) -> TopicSourceLink | None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.scalar(
                    select(TopicSourceLinkRow)
                    .where(
                        TopicSourceLinkRow.id == link_id,
                        TopicSourceLinkRow.topic_id == topic_id,
                    )
                    .with_for_update()
                )
                if row is None:
                    return None
                model = _row_to_link(row)
                await session.delete(row)
                return model

    async def list_topic_links(self, topic_id: UUID) -> list[TopicSourceLink]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(TopicSourceLinkRow).where(TopicSourceLinkRow.topic_id == topic_id)
                )
            ).all()
            return [_row_to_link(r) for r in rows]

    async def _count_links_for_source_in_session(
        self, session: AsyncSession, source_id: UUID, section_id: UUID | None
    ) -> int:
        pack_ids = (
            await session.scalars(
                select(SourcePackItemRow.pack_id)
                .where(SourcePackItemRow.source_id == source_id)
                .distinct()
            )
        ).all()
        conditions = [TopicSourceLinkRow.source_id == source_id]
        if section_id is not None:
            conditions.append(TopicSourceLinkRow.section_id == section_id)
        if pack_ids:
            conditions.append(TopicSourceLinkRow.pack_id.in_(list(pack_ids)))
        count = await session.scalar(
            select(func.count(func.distinct(TopicSourceLinkRow.id))).where(or_(*conditions))
        )
        return int(count or 0)

    async def count_active_links_for_source(self, source_id: UUID) -> int:
        async with self._session_factory() as session:
            src_section_id = await session.scalar(
                select(SourceRow.section_id).where(SourceRow.id == source_id)
            )
            return await self._count_links_for_source_in_session(
                session, source_id, src_section_id
            )

    async def count_active_links_for_section(self, section_id: UUID) -> int:
        async with self._session_factory() as session:
            src_id = await session.scalar(
                select(SourceRow.id).where(SourceRow.section_id == section_id)
            )
            if src_id is not None:
                return await self._count_links_for_source_in_session(session, src_id, section_id)
            count = await session.scalar(
                select(func.count(TopicSourceLinkRow.id)).where(
                    TopicSourceLinkRow.section_id == section_id
                )
            )
            return int(count or 0)

    async def list_pack_ids_for_target(
        self, *, source_id: UUID | None, domain_id: UUID | None
    ) -> list[UUID]:
        if source_id is None and domain_id is None:
            return []
        conditions = []
        if source_id is not None:
            conditions.append(SourcePackItemRow.source_id == source_id)
        if domain_id is not None:
            conditions.append(SourcePackItemRow.domain_id == domain_id)
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(SourcePackItemRow.pack_id).where(or_(*conditions)).distinct()
                )
            ).all()
            return list(rows)

    # -----------------------------------------------------------------------
    # Domains & Sections
    # -----------------------------------------------------------------------

    async def get_or_create_domain(self, root_domain: str) -> tuple[Domain, bool]:
        normalized = registrable_domain(root_domain)
        now = datetime.now(UTC)
        new_id = uuid4()
        async with self._session_factory() as session:
            async with session.begin():
                inserted_id = await session.scalar(
                    pg_insert(DomainRow)
                    .values(id=new_id, root_domain=normalized, created_at=now)
                    .on_conflict_do_nothing(index_elements=["root_domain"])
                    .returning(DomainRow.id)
                )
                row = await session.scalar(
                    select(DomainRow).where(DomainRow.root_domain == normalized)
                )
                assert row is not None
                return _row_to_domain(row), inserted_id is not None

    async def get_domain(self, domain_id: UUID) -> Domain | None:
        async with self._session_factory() as session:
            row = await session.get(DomainRow, domain_id)
            return _row_to_domain(row) if row is not None else None

    async def get_domain_by_root(self, root_domain: str) -> Domain | None:
        normalized = registrable_domain(root_domain)
        async with self._session_factory() as session:
            row = await session.scalar(
                select(DomainRow).where(DomainRow.root_domain == normalized)
            )
            return _row_to_domain(row) if row is not None else None

    async def list_domains_for_tenant(self, tenant_id: UUID, is_admin: bool) -> list[Domain]:
        async with self._session_factory() as session:
            if is_admin:
                rows = (
                    await session.scalars(
                        select(DomainRow).order_by(DomainRow.created_at.desc())
                    )
                ).all()
                return [_row_to_domain(r) for r in rows]

            direct_dom_ids = (
                select(TopicSourceLinkRow.domain_id)
                .join(TopicRow, TopicRow.id == TopicSourceLinkRow.topic_id)
                .where(
                    TopicRow.tenant_id == tenant_id,
                    TopicSourceLinkRow.domain_id.is_not(None),
                )
            )
            pack_dom_ids = (
                select(SourcePackItemRow.domain_id)
                .join(TopicSourceLinkRow, TopicSourceLinkRow.pack_id == SourcePackItemRow.pack_id)
                .join(TopicRow, TopicRow.id == TopicSourceLinkRow.topic_id)
                .where(
                    TopicRow.tenant_id == tenant_id,
                    SourcePackItemRow.domain_id.is_not(None),
                )
            )
            rows = (
                await session.scalars(
                    select(DomainRow)
                    .where(
                        or_(
                            DomainRow.id.in_(direct_dom_ids),
                            DomainRow.id.in_(pack_dom_ids),
                        )
                    )
                    .order_by(DomainRow.created_at.desc())
                )
            ).all()
            return [_row_to_domain(r) for r in rows]

    async def update_domain(self, domain: Domain) -> Domain:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(DomainRow, domain.id)
                if row is None:
                    raise KeyError(f"Domain not found: {domain.id}")
                row.root_domain = domain.root_domain
                row.scope = domain.scope.value
                row.mapping_status = domain.mapping_status.value
                row.max_depth = domain.max_depth
                row.max_pages = domain.max_pages
                row.allow_patterns = list(domain.allow_patterns)
                row.deny_patterns = list(domain.deny_patterns)
                row.discovered_subdomains = list(domain.discovered_subdomains)
                row.robots_policy = domain.robots_policy.value
                row.politeness_rpm = domain.politeness_rpm
                row.reliability_score = domain.reliability_score
                row.last_mapped_at = domain.last_mapped_at
                row.remap_interval_hours = domain.remap_interval_hours
            return _row_to_domain(row)

    async def upsert_domain_sections(
        self, domain_id: UUID, sections: list[DomainSection]
    ) -> list[DomainSection]:
        if not sections:
            return []
        saved: list[DomainSection] = []
        async with self._session_factory() as session:
            async with session.begin():
                for sec in sections:
                    stmt = (
                        pg_insert(DomainSectionRow)
                        .values(
                            id=sec.id,
                            domain_id=domain_id,
                            parent_url=sec.parent_url,
                            url_prefix=sec.url_prefix,
                            section_title=sec.section_title,
                            category=sec.category,
                            discovery_origin=sec.discovery_origin,
                            sample_child_titles=list(sec.sample_child_titles),
                            semantic_summary=sec.semantic_summary,
                            activation_state=sec.activation_state.value,
                            created_at=sec.created_at,
                        )
                        .on_conflict_do_update(
                            constraint="uq_domain_sections_domain_parent_url",
                            set_={
                                "url_prefix": sec.url_prefix,
                                "section_title": sec.section_title,
                                "category": sec.category,
                                "discovery_origin": sec.discovery_origin,
                                "sample_child_titles": list(sec.sample_child_titles),
                                "semantic_summary": sec.semantic_summary,
                            },
                        )
                        .returning(DomainSectionRow)
                    )
                    row = (await session.scalars(stmt)).one()
                    saved.append(_row_to_domain_section(row))
        return saved

    async def list_domain_sections(
        self, domain_id: UUID, *, tenant_id: UUID | None, is_admin: bool
    ) -> list[tuple[DomainSection, int]]:
        async with self._session_factory() as session:
            sections = (
                await session.scalars(
                    select(DomainSectionRow)
                    .where(DomainSectionRow.domain_id == domain_id)
                    .order_by(DomainSectionRow.created_at.asc())
                )
            ).all()
            if not sections:
                return []

            sec_ids = [s.id for s in sections]
            count_stmt = (
                select(
                    TopicSourceLinkRow.section_id,
                    func.count(func.distinct(TopicSourceLinkRow.topic_id)),
                )
                .join(TopicRow, TopicRow.id == TopicSourceLinkRow.topic_id)
                .where(TopicSourceLinkRow.section_id.in_(sec_ids))
                .group_by(TopicSourceLinkRow.section_id)
            )
            if not is_admin and tenant_id is not None:
                count_stmt = count_stmt.where(TopicRow.tenant_id == tenant_id)

            counts = dict((await session.execute(count_stmt)).all())
            return [(_row_to_domain_section(s), int(counts.get(s.id, 0))) for s in sections]

    async def activate_section_and_ensure_source(
        self, section_id: UUID
    ) -> tuple[DomainSection, Source, bool]:
        now = datetime.now(UTC)
        async with self._session_factory() as session:
            async with session.begin():
                sec_row = await session.scalar(
                    select(DomainSectionRow)
                    .where(DomainSectionRow.id == section_id)
                    .with_for_update()
                )
                if sec_row is None:
                    raise KeyError(f"DomainSection not found: {section_id}")
                sec_row.activation_state = ActivationState.ACTIVE.value

                src_row = await session.scalar(
                    select(SourceRow)
                    .where(SourceRow.section_id == section_id)
                    .with_for_update()
                )
                if src_row is not None:
                    if src_row.status == SourceStatus.DORMANT.value:
                        src_row.status = SourceStatus.PROBING.value
                    return _row_to_domain_section(sec_row), _row_to_source(src_row), False

                canon = canonicalize_url(sec_row.parent_url)
                existing_by_url = await session.scalar(
                    select(SourceRow)
                    .where(SourceRow.canonical_base_url == canon)
                    .with_for_update()
                )
                if existing_by_url is not None:
                    if existing_by_url.section_id is None:
                        existing_by_url.section_id = sec_row.id
                        existing_by_url.domain_id = existing_by_url.domain_id or sec_row.domain_id
                    if existing_by_url.status == SourceStatus.DORMANT.value:
                        existing_by_url.status = SourceStatus.PROBING.value
                    return (
                        _row_to_domain_section(sec_row),
                        _row_to_source(existing_by_url),
                        False,
                    )

                new_src = SourceRow(
                    id=uuid4(),
                    domain_id=sec_row.domain_id,
                    section_id=sec_row.id,
                    name=sec_row.section_title,
                    canonical_base_url=canon,
                    domain=registrable_domain(canon),
                    status=SourceStatus.PROBING.value,
                    created_at=now,
                )
                session.add(new_src)
                await session.flush()
                return _row_to_domain_section(sec_row), _row_to_source(new_src), True

    async def deactivate_unused_surface(self, source_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                # Lock domain_sections before sources (same order as activate_section).
                sec_id = await session.scalar(
                    select(SourceRow.section_id).where(SourceRow.id == source_id)
                )
                sec_row: DomainSectionRow | None = None
                if sec_id is not None:
                    sec_row = await session.scalar(
                        select(DomainSectionRow)
                        .where(DomainSectionRow.id == sec_id)
                        .with_for_update()
                    )

                src_row = await session.scalar(
                    select(SourceRow).where(SourceRow.id == source_id).with_for_update()
                )
                if src_row is None:
                    return False

                link_count = await self._count_links_for_source_in_session(
                    session, source_id, src_row.section_id
                )
                if link_count > 0:
                    return False

                src_row.status = SourceStatus.DORMANT.value
                if src_row.section_id is not None:
                    if sec_row is None or sec_row.id != src_row.section_id:
                        sec_row = await session.scalar(
                            select(DomainSectionRow)
                            .where(DomainSectionRow.id == src_row.section_id)
                            .with_for_update()
                        )
                    if sec_row is not None:
                        sec_row.activation_state = ActivationState.DORMANT.value
                return True

    async def list_domains_due_for_remap(self, now: datetime, limit: int = 20) -> list[Domain]:
        async with self._session_factory() as session:
            stmt = (
                select(DomainRow)
                .where(
                    DomainRow.last_mapped_at.is_not(None),
                    DomainRow.last_mapped_at
                    + sa.func.make_interval(0, 0, 0, 0, DomainRow.remap_interval_hours)
                    <= now,
                )
                .order_by(DomainRow.last_mapped_at.asc())
                .limit(limit)
            )
            rows = (await session.scalars(stmt)).all()
            return [_row_to_domain(r) for r in rows]

    # -----------------------------------------------------------------------
    # Sources & Baselining
    # -----------------------------------------------------------------------

    async def create_or_get_source(self, source: Source) -> tuple[Source, bool]:
        async with self._session_factory() as session:
            async with session.begin():
                inserted_id = await session.scalar(
                    pg_insert(SourceRow)
                    .values(
                        id=source.id,
                        domain_id=source.domain_id,
                        section_id=source.section_id,
                        owner_tenant_id=source.owner_tenant_id,
                        name=source.name,
                        canonical_base_url=source.canonical_base_url,
                        domain=source.domain,
                        surface_type=source.surface_type,
                        tracking_mode=source.tracking_mode.value,
                        tracking_mode_hint=source.tracking_mode_hint.value,
                        active_method=source.active_method.value,
                        method_config=dict(source.method_config),
                        discovered_methods_history=list(source.discovered_methods_history),
                        etag=source.etag,
                        last_modified=source.last_modified,
                        last_content_hash=source.last_content_hash,
                        last_text_snapshot=source.last_text_snapshot,
                        emit_recent_hours=source.emit_recent_hours,
                        websub_hub_url=source.websub_hub_url,
                        websub_lease_expires_at=source.websub_lease_expires_at,
                        ingest_secret_encrypted=source.ingest_secret_encrypted,
                        stream_cursor=source.stream_cursor,
                        avg_update_cadence_sec=source.avg_update_cadence_sec,
                        cache_304_ratio=source.cache_304_ratio,
                        heat_score=source.heat_score,
                        poll_interval_sec=source.poll_interval_sec,
                        min_interval_sec=source.min_interval_sec,
                        max_interval_sec=source.max_interval_sec,
                        next_poll_at=source.next_poll_at,
                        status=source.status.value,
                        consecutive_failures=source.consecutive_failures,
                        baselined_at=source.baselined_at,
                        created_at=source.created_at,
                    )
                    .on_conflict_do_nothing(index_elements=["canonical_base_url"])
                    .returning(SourceRow.id)
                )
                row = await session.scalar(
                    select(SourceRow).where(
                        SourceRow.canonical_base_url == source.canonical_base_url
                    )
                )
                assert row is not None
                return _row_to_source(row), inserted_id is not None

    async def get_source(self, source_id: UUID) -> Source | None:
        async with self._session_factory() as session:
            row = await session.get(SourceRow, source_id)
            return _row_to_source(row) if row is not None else None

    async def get_source_by_section_id(self, section_id: UUID) -> Source | None:
        async with self._session_factory() as session:
            row = await session.scalar(
                select(SourceRow).where(SourceRow.section_id == section_id)
            )
            return _row_to_source(row) if row is not None else None

    async def list_sources_for_tenant(self, tenant_id: UUID, is_admin: bool) -> list[Source]:
        async with self._session_factory() as session:
            if is_admin:
                rows = (
                    await session.scalars(
                        select(SourceRow).order_by(SourceRow.created_at.desc())
                    )
                ).all()
                return [_row_to_source(r) for r in rows]

            direct_source_ids = (
                select(TopicSourceLinkRow.source_id)
                .join(TopicRow, TopicRow.id == TopicSourceLinkRow.topic_id)
                .where(
                    TopicRow.tenant_id == tenant_id,
                    TopicSourceLinkRow.source_id.is_not(None),
                )
            )
            linked_section_ids = (
                select(TopicSourceLinkRow.section_id)
                .join(TopicRow, TopicRow.id == TopicSourceLinkRow.topic_id)
                .where(
                    TopicRow.tenant_id == tenant_id,
                    TopicSourceLinkRow.section_id.is_not(None),
                )
            )
            pack_source_ids = (
                select(SourcePackItemRow.source_id)
                .join(TopicSourceLinkRow, TopicSourceLinkRow.pack_id == SourcePackItemRow.pack_id)
                .join(TopicRow, TopicRow.id == TopicSourceLinkRow.topic_id)
                .where(
                    TopicRow.tenant_id == tenant_id,
                    SourcePackItemRow.source_id.is_not(None),
                )
            )
            rows = (
                await session.scalars(
                    select(SourceRow)
                    .where(
                        or_(
                            SourceRow.owner_tenant_id == tenant_id,
                            SourceRow.id.in_(direct_source_ids),
                            SourceRow.section_id.in_(linked_section_ids),
                            SourceRow.id.in_(pack_source_ids),
                        )
                    )
                    .order_by(SourceRow.created_at.desc())
                )
            ).all()
            return [_row_to_source(r) for r in rows]

    async def update_source(self, source: Source) -> Source:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(SourceRow, source.id)
                if row is None:
                    raise KeyError(f"Source not found: {source.id}")
                row.domain_id = source.domain_id
                row.section_id = source.section_id
                row.owner_tenant_id = source.owner_tenant_id
                row.name = source.name
                row.canonical_base_url = source.canonical_base_url
                row.domain = source.domain
                row.surface_type = source.surface_type
                row.tracking_mode = source.tracking_mode.value
                row.tracking_mode_hint = source.tracking_mode_hint.value
                row.active_method = source.active_method.value
                row.method_config = dict(source.method_config)
                row.discovered_methods_history = list(source.discovered_methods_history)
                row.etag = source.etag
                row.last_modified = source.last_modified
                row.last_content_hash = source.last_content_hash
                row.last_text_snapshot = source.last_text_snapshot
                row.emit_recent_hours = source.emit_recent_hours
                row.websub_hub_url = source.websub_hub_url
                row.websub_lease_expires_at = source.websub_lease_expires_at
                row.ingest_secret_encrypted = source.ingest_secret_encrypted
                row.stream_cursor = source.stream_cursor
                row.avg_update_cadence_sec = source.avg_update_cadence_sec
                row.cache_304_ratio = source.cache_304_ratio
                row.heat_score = source.heat_score
                row.poll_interval_sec = source.poll_interval_sec
                row.min_interval_sec = source.min_interval_sec
                row.max_interval_sec = source.max_interval_sec
                row.next_poll_at = source.next_poll_at
                row.status = source.status.value
                row.consecutive_failures = source.consecutive_failures
                row.baselined_at = source.baselined_at
            return _row_to_source(row)

    async def list_sources_due_for_poll(self, now: datetime, limit: int = 100) -> list[Source]:
        async with self._session_factory() as session:
            stmt = (
                select(SourceRow)
                .where(
                    SourceRow.status.in_(
                        [SourceStatus.HEALTHY.value, SourceStatus.DEGRADED.value]
                    ),
                    or_(SourceRow.next_poll_at.is_(None), SourceRow.next_poll_at <= now),
                )
                .order_by(SourceRow.next_poll_at.asc().nullsfirst())
                .limit(limit)
            )
            rows = (await session.scalars(stmt)).all()
            return [_row_to_source(r) for r in rows]

    async def list_stream_sources(self) -> list[Source]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(SourceRow).where(
                        SourceRow.active_method == DetectionLayer.L1_STREAM.value,
                        SourceRow.status.in_(
                            [SourceStatus.HEALTHY.value, SourceStatus.DEGRADED.value]
                        ),
                    )
                )
            ).all()
            return [_row_to_source(r) for r in rows]

    async def list_websub_sources_due_for_renewal(
        self, before: datetime, limit: int = 50
    ) -> list[Source]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(SourceRow)
                    .where(
                        SourceRow.active_method == DetectionLayer.L1_WEBSUB.value,
                        SourceRow.websub_lease_expires_at.is_not(None),
                        SourceRow.websub_lease_expires_at <= before,
                    )
                    .order_by(SourceRow.websub_lease_expires_at.asc())
                    .limit(limit)
                )
            ).all()
            return [_row_to_source(r) for r in rows]

    async def bulk_insert_seen_items(
        self, source_id: UUID, items: list[SeenItem]
    ) -> set[str]:
        if not items:
            return set()
        inserted: set[str] = set()
        chunk_size = 2000
        async with self._session_factory() as session:
            async with session.begin():
                for start in range(0, len(items), chunk_size):
                    chunk = items[start : start + chunk_size]
                    values = [
                        {
                            "source_id": source_id,
                            "canonical_url": item.canonical_url,
                            "content_hash": item.content_hash,
                            "last_lastmod_at": item.last_lastmod_at,
                            "last_text_snapshot": item.last_text_snapshot,
                            "first_seen_at": item.first_seen_at,
                        }
                        for item in chunk
                    ]
                    stmt = (
                        pg_insert(SeenItemRow)
                        .values(values)
                        .on_conflict_do_nothing(
                            index_elements=["source_id", "canonical_url"]
                        )
                        .returning(SeenItemRow.canonical_url)
                    )
                    urls = (await session.scalars(stmt)).all()
                    inserted.update(urls)
        return inserted

    async def get_seen_item(self, source_id: UUID, canonical_url: str) -> SeenItem | None:
        async with self._session_factory() as session:
            row = await session.scalar(
                select(SeenItemRow).where(
                    SeenItemRow.source_id == source_id,
                    SeenItemRow.canonical_url == canonical_url,
                )
            )
            return _row_to_seen_item(row) if row is not None else None

    async def mark_source_baselined(
        self,
        source_id: UUID,
        *,
        baselined_at: datetime,
        content_hash: str | None = None,
        text_snapshot: bytes | None = None,
    ) -> None:
        values: dict[str, Any] = {"baselined_at": baselined_at}
        if content_hash is not None:
            values["last_content_hash"] = content_hash
        if text_snapshot is not None:
            values["last_text_snapshot"] = text_snapshot
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    update(SourceRow).where(SourceRow.id == source_id).values(**values)
                )

    # -----------------------------------------------------------------------
    # Crawl Frontier (Short Transaction Lease Discipline)
    # -----------------------------------------------------------------------

    async def enqueue_frontier_pages(self, pages: list[CrawlFrontierPage]) -> int:
        if not pages:
            return 0
        added = 0
        chunk_size = 1000
        async with self._session_factory() as session:
            async with session.begin():
                for start in range(0, len(pages), chunk_size):
                    chunk = pages[start : start + chunk_size]
                    values = [
                        {
                            "id": page.id,
                            "domain_id": page.domain_id,
                            "canonical_url": page.canonical_url,
                            "depth": page.depth,
                            "discovered_from_url": page.discovered_from_url,
                            "etag": page.etag,
                            "last_modified": page.last_modified,
                            "content_hash": page.content_hash,
                            "last_text_snapshot": page.last_text_snapshot,
                            "heat_score": page.heat_score,
                            "change_count": page.change_count,
                            "leased_until": page.leased_until,
                            "next_check_at": page.next_check_at,
                            "status": page.status.value,
                            "created_at": page.created_at,
                        }
                        for page in chunk
                    ]
                    stmt = (
                        pg_insert(CrawlFrontierPageRow)
                        .values(values)
                        .on_conflict_do_nothing(
                            index_elements=["domain_id", "canonical_url"]
                        )
                        .returning(CrawlFrontierPageRow.id)
                    )
                    inserted = (await session.scalars(stmt)).all()
                    added += len(inserted)
        return added

    async def claim_frontier_batch(
        self, limit: int = 25, lease_seconds: int = 60
    ) -> list[CrawlFrontierPage]:
        now = datetime.now(UTC)
        lease_until = now + timedelta(seconds=lease_seconds)

        direct_linked_domains = select(TopicSourceLinkRow.domain_id).where(
            TopicSourceLinkRow.domain_id.is_not(None)
        )
        pack_linked_domains = (
            select(SourcePackItemRow.domain_id)
            .join(TopicSourceLinkRow, TopicSourceLinkRow.pack_id == SourcePackItemRow.pack_id)
            .where(SourcePackItemRow.domain_id.is_not(None))
        )

        # Short transaction: lock eligible rows with SKIP LOCKED, stamp leased_until, commit.
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(CrawlFrontierPageRow)
                    .where(
                        or_(
                            CrawlFrontierPageRow.domain_id.in_(direct_linked_domains),
                            CrawlFrontierPageRow.domain_id.in_(pack_linked_domains),
                        ),
                        CrawlFrontierPageRow.status != FrontierPageStatus.RESTRICTED.value,
                        CrawlFrontierPageRow.next_check_at <= now,
                        or_(
                            CrawlFrontierPageRow.leased_until.is_(None),
                            CrawlFrontierPageRow.leased_until <= now,
                        ),
                    )
                    .order_by(
                        CrawlFrontierPageRow.heat_score.desc(),
                        CrawlFrontierPageRow.next_check_at.asc(),
                    )
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
                rows = (await session.scalars(stmt)).all()
                for row in rows:
                    row.leased_until = lease_until
                return [_row_to_frontier_page(row) for row in rows]

    async def update_frontier_page_after_fetch(self, page: CrawlFrontierPage) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    update(CrawlFrontierPageRow)
                    .where(CrawlFrontierPageRow.id == page.id)
                    .values(
                        etag=page.etag,
                        last_modified=page.last_modified,
                        content_hash=page.content_hash,
                        last_text_snapshot=page.last_text_snapshot,
                        heat_score=page.heat_score,
                        change_count=page.change_count,
                        next_check_at=page.next_check_at,
                        status=page.status.value,
                        leased_until=None,
                    )
                )

    # -----------------------------------------------------------------------
    # Packs, Webhooks & WebSub
    # -----------------------------------------------------------------------

    async def create_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]:
        now = datetime.now(UTC)
        pack_row = SourcePackRow(
            id=pack.id,
            name=pack.name,
            description=pack.description,
            is_global=pack.is_global,
            tenant_id=pack.tenant_id,
            created_at=pack.created_at,
        )
        item_rows = [
            SourcePackItemRow(id=uuid4(), pack_id=pack.id, source_id=sid, created_at=now)
            for sid in (source_ids or [])
        ] + [
            SourcePackItemRow(id=uuid4(), pack_id=pack.id, domain_id=did, created_at=now)
            for did in (domain_ids or [])
        ]
        async with self._session_factory() as session:
            async with session.begin():
                session.add(pack_row)
                await session.flush()
                for item in item_rows:
                    session.add(item)
        return _row_to_pack(pack_row), [_row_to_pack_item(it) for it in item_rows]

    async def get_pack(self, pack_id: UUID) -> SourcePack | None:
        async with self._session_factory() as session:
            row = await session.get(SourcePackRow, pack_id)
            return _row_to_pack(row) if row is not None else None

    async def list_packs(
        self, *, tenant_id: UUID | None, is_admin: bool = False
    ) -> list[SourcePack]:
        async with self._session_factory() as session:
            stmt = select(SourcePackRow)
            if not is_admin:
                if tenant_id is None:
                    stmt = stmt.where(SourcePackRow.is_global.is_(True))
                else:
                    stmt = stmt.where(
                        or_(SourcePackRow.is_global.is_(True), SourcePackRow.tenant_id == tenant_id)
                    )
            rows = (await session.scalars(stmt.order_by(SourcePackRow.created_at.desc()))).all()
            return [_row_to_pack(r) for r in rows]

    async def update_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]:
        now = datetime.now(UTC)
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(SourcePackRow, pack.id)
                if row is None:
                    raise KeyError(f"SourcePack not found: {pack.id}")
                row.name = pack.name
                row.description = pack.description
                row.is_global = pack.is_global
                row.tenant_id = pack.tenant_id

                if source_ids is not None or domain_ids is not None:
                    await session.execute(
                        delete(SourcePackItemRow).where(SourcePackItemRow.pack_id == pack.id)
                    )
                    for sid in source_ids or []:
                        session.add(
                            SourcePackItemRow(
                                id=uuid4(), pack_id=pack.id, source_id=sid, created_at=now
                            )
                        )
                    for did in domain_ids or []:
                        session.add(
                            SourcePackItemRow(
                                id=uuid4(), pack_id=pack.id, domain_id=did, created_at=now
                            )
                        )

            items = (
                await session.scalars(
                    select(SourcePackItemRow).where(SourcePackItemRow.pack_id == pack.id)
                )
            ).all()
            return _row_to_pack(row), [_row_to_pack_item(it) for it in items]

    async def delete_pack(self, pack_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    delete(SourcePackRow).where(SourcePackRow.id == pack_id)
                )
                return (res.rowcount or 0) > 0

    async def list_pack_items(self, pack_id: UUID) -> list[SourcePackItem]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(SourcePackItemRow).where(SourcePackItemRow.pack_id == pack_id)
                )
            ).all()
            return [_row_to_pack_item(r) for r in rows]

    async def create_webhook(self, sub: WebhookSubscription) -> WebhookSubscription:
        row = WebhookSubscriptionRow(
            id=sub.id,
            tenant_id=sub.tenant_id,
            target_url=sub.target_url,
            secret_encrypted=sub.secret_encrypted,
            event_types=[et.value for et in sub.event_types],
            topic_ids=list(sub.topic_ids),
            status=sub.status.value,
            consecutive_failures=sub.consecutive_failures,
            circuit_opened_at=sub.circuit_opened_at,
            created_at=sub.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_webhook(row)

    async def list_webhooks(self, tenant_id: UUID) -> list[WebhookSubscription]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(WebhookSubscriptionRow)
                    .where(WebhookSubscriptionRow.tenant_id == tenant_id)
                    .order_by(WebhookSubscriptionRow.created_at.desc())
                )
            ).all()
            return [_row_to_webhook(r) for r in rows]

    async def get_webhook(self, webhook_id: UUID) -> WebhookSubscription | None:
        async with self._session_factory() as session:
            row = await session.get(WebhookSubscriptionRow, webhook_id)
            return _row_to_webhook(row) if row is not None else None

    async def delete_webhook(self, webhook_id: UUID, tenant_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    delete(WebhookSubscriptionRow).where(
                        WebhookSubscriptionRow.id == webhook_id,
                        WebhookSubscriptionRow.tenant_id == tenant_id,
                    )
                )
                return (res.rowcount or 0) > 0

    async def list_matching_webhooks(
        self, tenant_id: UUID, topic_id: UUID, event_type: StoryEventType
    ) -> list[WebhookSubscription]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(WebhookSubscriptionRow).where(
                        WebhookSubscriptionRow.tenant_id == tenant_id,
                        WebhookSubscriptionRow.status == WebhookStatus.ACTIVE.value,
                    )
                )
            ).all()
            return [
                _row_to_webhook(r)
                for r in rows
                if event_type.value in r.event_types
                and (not r.topic_ids or topic_id in r.topic_ids)
            ]

    async def update_webhook_circuit(
        self,
        webhook_id: UUID,
        *,
        status: WebhookStatus,
        consecutive_failures: int,
        circuit_opened_at: datetime | None = None,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    update(WebhookSubscriptionRow)
                    .where(WebhookSubscriptionRow.id == webhook_id)
                    .values(
                        status=status.value,
                        consecutive_failures=consecutive_failures,
                        circuit_opened_at=circuit_opened_at,
                    )
                )

    async def create_websub_intent(self, intent: WebSubPendingIntent) -> WebSubPendingIntent:
        row = WebSubPendingIntentRow(
            id=intent.id,
            source_id=intent.source_id,
            hub_url=intent.hub_url,
            topic_url=intent.topic_url,
            verify_token_hash=intent.verify_token_hash,
            secret_encrypted=intent.secret_encrypted,
            lease_seconds=intent.lease_seconds,
            expires_at=intent.expires_at,
            verified_at=intent.verified_at,
            created_at=intent.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_websub_intent(row)

    async def verify_and_consume_websub_intent(
        self, source_id: UUID, verify_token_hash: str
    ) -> WebSubPendingIntent | None:
        now = datetime.now(UTC)
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.scalar(
                    select(WebSubPendingIntentRow)
                    .where(
                        WebSubPendingIntentRow.source_id == source_id,
                        WebSubPendingIntentRow.verify_token_hash == verify_token_hash,
                        WebSubPendingIntentRow.verified_at.is_(None),
                        WebSubPendingIntentRow.expires_at > now,
                    )
                    .with_for_update()
                )
                if row is None:
                    return None
                row.verified_at = now
                return _row_to_websub_intent(row)

    # -----------------------------------------------------------------------
    # Story Clustering, Triggers, Events & Feedback
    # -----------------------------------------------------------------------

    async def cluster_and_record_match(
        self,
        *,
        topic_id: UUID,
        tracking_mode: TrackingMode,
        canonical_url: str,
        title: str,
        embedding: list[float],
        entities: list[str],
        window_hours: int = 72,
        cosine_threshold: float = 0.88,
    ) -> tuple[StoryCluster, StoryEventType, bool]:
        vec = _normalize_embedding(embedding)
        now = datetime.now(UTC)

        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    text("SELECT pg_advisory_xact_lock(hashtext(:tid))"),
                    {"tid": str(topic_id)},
                )

                if tracking_mode == TrackingMode.PAGE_DIFF:
                    existing = await session.scalar(
                        select(StoryClusterRow).where(
                            StoryClusterRow.topic_id == topic_id,
                            StoryClusterRow.primary_canonical_url == canonical_url,
                        )
                    )
                    if existing is not None:
                        existing.representative_title = title
                        existing.centroid_embedding = vec.astype("<f4").tobytes()
                        existing.last_seen_at = now
                        return _row_to_cluster(existing), StoryEventType.PAGE_CHANGED, False

                    new_row = StoryClusterRow(
                        id=uuid4(),
                        topic_id=topic_id,
                        primary_canonical_url=canonical_url,
                        canonical_urls=[canonical_url],
                        representative_title=title,
                        centroid_embedding=vec.astype("<f4").tobytes(),
                        entities=list(entities),
                        source_count=1,
                        first_seen_at=now,
                        last_seen_at=now,
                    )
                    session.add(new_row)
                    await session.flush()
                    return _row_to_cluster(new_row), StoryEventType.PAGE_CHANGED, True

                cutoff = now - timedelta(hours=window_hours)
                active_rows = (
                    await session.scalars(
                        select(StoryClusterRow).where(
                            StoryClusterRow.topic_id == topic_id,
                            StoryClusterRow.last_seen_at >= cutoff,
                        )
                    )
                ).all()

                ent_set = {e.lower() for e in entities if e}
                matched_row: StoryClusterRow | None = None
                best_sim = -1.0

                for row in active_rows:
                    if canonical_url in row.canonical_urls:
                        matched_row = row
                        break
                    c_vec = np.frombuffer(row.centroid_embedding, dtype="<f4")
                    sim = float(np.dot(vec, c_vec))
                    c_ents = {e.lower() for e in row.entities if e}
                    entity_overlap = len(ent_set & c_ents) >= 2
                    if (sim >= cosine_threshold or (entity_overlap and sim >= 0.72)) and (
                        sim > best_sim
                    ):
                        best_sim = sim
                        matched_row = row

                if matched_row is not None:
                    urls = list(dict.fromkeys([*matched_row.canonical_urls, canonical_url]))
                    merged_ents = list(dict.fromkeys([*matched_row.entities, *entities]))
                    c_vec = np.frombuffer(matched_row.centroid_embedding, dtype="<f4")
                    new_centroid = (c_vec * matched_row.source_count + vec) / (
                        matched_row.source_count + 1
                    )
                    c_norm = float(np.linalg.norm(new_centroid))
                    if c_norm > 0.0:
                        new_centroid = new_centroid / c_norm

                    matched_row.canonical_urls = urls
                    matched_row.entities = merged_ents
                    matched_row.source_count = len(urls)
                    matched_row.centroid_embedding = new_centroid.astype("<f4").tobytes()
                    matched_row.last_seen_at = now
                    return _row_to_cluster(matched_row), StoryEventType.STORY_CORROBORATED, False

                # Guard against same primary_canonical_url outside window via ON CONFLICT.
                stmt = (
                    pg_insert(StoryClusterRow)
                    .values(
                        id=uuid4(),
                        topic_id=topic_id,
                        primary_canonical_url=canonical_url,
                        canonical_urls=[canonical_url],
                        representative_title=title,
                        centroid_embedding=vec.astype("<f4").tobytes(),
                        entities=list(entities),
                        source_count=1,
                        first_seen_at=now,
                        last_seen_at=now,
                    )
                    .on_conflict_do_nothing(
                        constraint="uq_story_clusters_topic_primary_url"
                    )
                    .returning(StoryClusterRow.id)
                )
                inserted_id = await session.scalar(stmt)
                if inserted_id is not None:
                    row = await session.get(StoryClusterRow, inserted_id)
                    assert row is not None
                    return _row_to_cluster(row), StoryEventType.NEW_STORY, True

                # Existing row outside 72h window had same primary_canonical_url.
                existing_old = await session.scalar(
                    select(StoryClusterRow).where(
                        StoryClusterRow.topic_id == topic_id,
                        StoryClusterRow.primary_canonical_url == canonical_url,
                    )
                )
                assert existing_old is not None
                existing_old.representative_title = title
                existing_old.centroid_embedding = vec.astype("<f4").tobytes()
                existing_old.last_seen_at = now
                return _row_to_cluster(existing_old), StoryEventType.STORY_CORROBORATED, False

    async def record_scrape_trigger(self, trigger: ScrapeTrigger) -> ScrapeTrigger:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    pg_insert(ScrapeTriggerRow)
                    .values(
                        id=trigger.id,
                        dedup_key=trigger.dedup_key,
                        canonical_url=trigger.canonical_url,
                        trigger_reason=trigger.trigger_reason,
                        content_hash=trigger.content_hash,
                        diff_summary=trigger.diff_summary,
                        source_id=trigger.source_id,
                        domain_id=trigger.domain_id,
                        created_at=trigger.created_at,
                    )
                    .on_conflict_do_nothing(index_elements=["dedup_key"])
                )
                row = await session.scalar(
                    select(ScrapeTriggerRow).where(
                        ScrapeTriggerRow.dedup_key == trigger.dedup_key
                    )
                )
                assert row is not None
                return _row_to_scrape_trigger(row)

    async def record_verified_match_event(
        self, event: VerifiedMatchEvent
    ) -> VerifiedMatchEvent:
        row = VerifiedMatchEventRow(
            id=event.id,
            tenant_id=event.tenant_id,
            topic_id=event.topic_id,
            source_id=event.source_id,
            domain_id=event.domain_id,
            section_id=event.section_id,
            story_cluster_id=event.story_cluster_id,
            scrape_trigger_id=event.scrape_trigger_id,
            event_type=event.event_type.value,
            canonical_url=event.canonical_url,
            title=event.title,
            snippet=event.snippet,
            diff_summary=event.diff_summary,
            confidence=event.confidence,
            matched_tier=event.matched_tier,
            matched_keywords=list(event.matched_keywords),
            created_at=event.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_event(row)

    async def list_events(
        self,
        tenant_id: UUID,
        *,
        topic_id: UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[VerifiedMatchEvent]:
        async with self._session_factory() as session:
            stmt = select(VerifiedMatchEventRow).where(
                VerifiedMatchEventRow.tenant_id == tenant_id
            )
            if topic_id is not None:
                stmt = stmt.where(VerifiedMatchEventRow.topic_id == topic_id)
            stmt = (
                stmt.order_by(VerifiedMatchEventRow.created_at.desc())
                .offset(offset)
                .limit(limit)
            )
            rows = (await session.scalars(stmt)).all()
            return [_row_to_event(r) for r in rows]

    async def get_event(self, event_id: UUID) -> VerifiedMatchEvent | None:
        async with self._session_factory() as session:
            row = await session.get(VerifiedMatchEventRow, event_id)
            return _row_to_event(row) if row is not None else None

    async def record_alert_feedback(self, feedback: AlertFeedback) -> AlertFeedback:
        row = AlertFeedbackRow(
            id=feedback.id,
            event_id=feedback.event_id,
            tenant_id=feedback.tenant_id,
            topic_id=feedback.topic_id,
            feedback_type=feedback.feedback_type.value,
            added_negative_keyword=feedback.added_negative_keyword,
            created_at=feedback.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_feedback(row)

    # -----------------------------------------------------------------------
    # Secret Encryption Helpers (MultiFernet)
    # -----------------------------------------------------------------------

    def encrypt_secret(self, plaintext: str) -> str:
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt_secret(self, ciphertext: str) -> str:
        return self._fernet.decrypt(ciphertext.encode("ascii")).decode("utf-8")
