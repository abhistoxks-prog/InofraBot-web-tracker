"""Sources, seen items, baselining, and crawl frontier repository mixin."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import (
    CrawlFrontierPage,
    DetectionLayer,
    FrontierPageStatus,
    SeenItem,
    Source,
    SourceStatus,
)
from integrations.storage.models import (
    CrawlFrontierPageRow,
    SeenItemRow,
    SourcePackItemRow,
    SourceRow,
    TopicRow,
    TopicSourceLinkRow,
)
from integrations.storage.repos.mappers import (
    _row_to_frontier_page,
    _row_to_seen_item,
    _row_to_source,
)


class SourceRepoMixin:
    """Repository methods for sources, seen items, and the crawl frontier."""

    _session_factory: async_sessionmaker[AsyncSession]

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
                        site_dna=source.site_dna.value,
                        bandit_alpha=source.bandit_alpha,
                        bandit_beta=source.bandit_beta,
                        useful_events_count=source.useful_events_count,
                        noise_events_count=source.noise_events_count,
                        publish_hour_histogram=dict(source.publish_hour_histogram),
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

    async def list_sources_for_tenant(
        self, tenant_id: UUID, is_admin: bool, limit: int = 500
    ) -> list[Source]:
        async with self._session_factory() as session:
            if is_admin:
                rows = (
                    await session.scalars(
                        select(SourceRow).order_by(SourceRow.created_at.desc()).limit(limit)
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
                    .limit(limit)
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
                row.site_dna = source.site_dna.value
                row.bandit_alpha = source.bandit_alpha
                row.bandit_beta = source.bandit_beta
                row.useful_events_count = source.useful_events_count
                row.noise_events_count = source.noise_events_count
                row.publish_hour_histogram = dict(source.publish_hour_histogram)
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
                row.leased_until = source.leased_until
                row.status = source.status.value
                row.consecutive_failures = source.consecutive_failures
                row.baselined_at = source.baselined_at
            return _row_to_source(row)

    async def delete_source(self, source_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(delete(SourceRow).where(SourceRow.id == source_id))
                return (res.rowcount or 0) > 0

    async def list_sources_due_for_poll(self, now: datetime, limit: int = 100) -> list[Source]:
        push_only = [
            DetectionLayer.L1_WEBHOOK.value,
            DetectionLayer.L1_WEBSUB.value,
            DetectionLayer.L1_STREAM.value,
        ]
        async with self._session_factory() as session:
            stmt = (
                select(SourceRow)
                .where(
                    SourceRow.status.in_(
                        [SourceStatus.HEALTHY.value, SourceStatus.DEGRADED.value]
                    ),
                    SourceRow.active_method.notin_(push_only),
                    or_(SourceRow.next_poll_at.is_(None), SourceRow.next_poll_at <= now),
                    or_(SourceRow.leased_until.is_(None), SourceRow.leased_until <= now),
                )
                .order_by(SourceRow.next_poll_at.asc().nullsfirst())
                .limit(limit)
            )
            rows = (await session.scalars(stmt)).all()
            return [_row_to_source(r) for r in rows]

    async def claim_due_sources_batch(
        self,
        now: datetime,
        *,
        limit: int = 100,
        lease_seconds: int = 120,
    ) -> list[Source]:
        push_only = [
            DetectionLayer.L1_WEBHOOK.value,
            DetectionLayer.L1_WEBSUB.value,
            DetectionLayer.L1_STREAM.value,
        ]
        lease_until = now + timedelta(seconds=max(10, lease_seconds))
        async with self._session_factory() as session:
            async with session.begin():
                stmt = (
                    select(SourceRow)
                    .where(
                        SourceRow.status.in_(
                            [SourceStatus.HEALTHY.value, SourceStatus.DEGRADED.value]
                        ),
                        SourceRow.active_method.notin_(push_only),
                        or_(SourceRow.next_poll_at.is_(None), SourceRow.next_poll_at <= now),
                        or_(SourceRow.leased_until.is_(None), SourceRow.leased_until <= now),
                    )
                    .order_by(SourceRow.next_poll_at.asc().nullsfirst())
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
                rows = (await session.scalars(stmt)).all()
                claimed: list[Source] = []
                for row in rows:
                    row.leased_until = lease_until
                    claimed.append(_row_to_source(row))
                return claimed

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

    async def enqueue_frontier_pages(
        self, pages: list[CrawlFrontierPage], *, requeue_existing: bool = False
    ) -> int:
        if not pages:
            return 0
        if requeue_existing:
            deduped: dict[tuple[UUID, str], CrawlFrontierPage] = {}
            for page in pages:
                key = (page.domain_id, page.canonical_url)
                prev = deduped.get(key)
                if prev is None:
                    deduped[key] = page
                else:
                    deduped[key] = prev.model_copy(
                        update={
                            "next_check_at": min(prev.next_check_at, page.next_check_at),
                            "heat_score": max(prev.heat_score, page.heat_score),
                        }
                    )
            pages_to_write = list(deduped.values())
        else:
            pages_to_write = pages

        added = 0
        chunk_size = 1000
        async with self._session_factory() as session:
            async with session.begin():
                for start in range(0, len(pages_to_write), chunk_size):
                    chunk = pages_to_write[start : start + chunk_size]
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
                    insert_stmt = pg_insert(CrawlFrontierPageRow).values(values)
                    if requeue_existing:
                        stmt = insert_stmt.on_conflict_do_update(
                            index_elements=["domain_id", "canonical_url"],
                            set_={
                                "next_check_at": func.least(
                                    CrawlFrontierPageRow.next_check_at,
                                    insert_stmt.excluded.next_check_at,
                                ),
                                "heat_score": func.greatest(
                                    CrawlFrontierPageRow.heat_score,
                                    insert_stmt.excluded.heat_score,
                                ),
                            },
                            where=CrawlFrontierPageRow.status
                            != FrontierPageStatus.RESTRICTED.value,
                        ).returning(CrawlFrontierPageRow.id)
                    else:
                        stmt = insert_stmt.on_conflict_do_nothing(
                            index_elements=["domain_id", "canonical_url"]
                        ).returning(CrawlFrontierPageRow.id)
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
