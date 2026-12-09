"""Domains and domain sections repository mixin."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

import sqlalchemy as sa
from sqlalchemy import func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import ActivationState, Domain, DomainSection, Source, SourceStatus
from core.normalization.url import canonicalize_url, registrable_domain
from integrations.storage.models import (
    DomainRow,
    DomainSectionRow,
    SourcePackItemRow,
    SourceRow,
    TopicRow,
    TopicSourceLinkRow,
)
from integrations.storage.repos.mappers import (
    _row_to_domain,
    _row_to_domain_section,
    _row_to_source,
)


class DomainRepoMixin:
    """Repository methods for domains and discovered sections."""

    _session_factory: async_sessionmaker[AsyncSession]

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

    async def list_domains_for_tenant(
        self, tenant_id: UUID, is_admin: bool, limit: int = 500
    ) -> list[Domain]:
        async with self._session_factory() as session:
            if is_admin:
                rows = (
                    await session.scalars(
                        select(DomainRow).order_by(DomainRow.created_at.desc()).limit(limit)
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
                    .limit(limit)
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
                row.emit_recent_hours = domain.emit_recent_hours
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

                dom_row = await session.get(DomainRow, sec_row.domain_id)
                default_lookback = dom_row.emit_recent_hours if dom_row is not None else 24

                new_src = SourceRow(
                    id=uuid4(),
                    domain_id=sec_row.domain_id,
                    section_id=sec_row.id,
                    name=sec_row.section_title,
                    canonical_base_url=canon,
                    domain=registrable_domain(canon),
                    emit_recent_hours=default_lookback,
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

                link_count = await self._count_links_for_source_in_session(  # type: ignore[attr-defined]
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
