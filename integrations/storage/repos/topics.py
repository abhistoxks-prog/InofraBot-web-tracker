"""Topics, topic-source links, and reference-count repository mixin."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import delete, func, or_, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import Topic, TopicSourceLink, TopicStatus
from integrations.storage.models import (
    SourcePackItemRow,
    SourceRow,
    TopicRow,
    TopicSourceLinkRow,
)
from integrations.storage.repos.mappers import _row_to_link, _row_to_topic


class TopicRepoMixin:
    """Repository methods for topics, topic-source links, and reference counts."""

    _session_factory: async_sessionmaker[AsyncSession]

    # -----------------------------------------------------------------------
    # Topics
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

    async def list_topics(self, tenant_id: UUID, limit: int = 500) -> list[Topic]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(TopicRow)
                    .where(TopicRow.tenant_id == tenant_id)
                    .order_by(TopicRow.created_at.desc())
                    .limit(limit)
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
                row.intent_hypothesis = topic.intent_hypothesis
                row.positive_centroid = topic.positive_centroid
                row.negative_centroid = topic.negative_centroid
                row.positive_feedback_count = topic.positive_feedback_count
                row.negative_feedback_count = topic.negative_feedback_count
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

    async def get_topics_by_ids(self, topic_ids: list[UUID]) -> list[Topic]:
        if not topic_ids:
            return []
        unique_ids = list(dict.fromkeys(topic_ids))
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(TopicRow).where(
                        TopicRow.id.in_(unique_ids),
                        TopicRow.status == TopicStatus.ACTIVE.value,
                    )
                )
            ).all()
            return [_row_to_topic(r) for r in rows]

    async def list_keyword_topics_for_scope(
        self,
        *,
        kind: str,
        target_id: UUID,
        section_id: UUID | None = None,
    ) -> dict[UUID, list[str]]:
        if kind == "source":
            if section_id is not None:
                scope_cond = or_(
                    TopicSourceLinkRow.source_id == target_id,
                    TopicSourceLinkRow.section_id == section_id,
                )
            else:
                scope_cond = TopicSourceLinkRow.source_id == target_id
        elif kind == "domain":
            scope_cond = TopicSourceLinkRow.domain_id == target_id
        elif kind == "pack":
            scope_cond = TopicSourceLinkRow.pack_id == target_id
        else:
            return {}

        async with self._session_factory() as session:
            stmt = (
                select(TopicRow.id, TopicRow.keywords)
                .join(TopicSourceLinkRow, TopicSourceLinkRow.topic_id == TopicRow.id)
                .where(
                    TopicRow.status == TopicStatus.ACTIVE.value,
                    scope_cond,
                )
                .distinct()
            )
            rows = (await session.execute(stmt)).all()
            return {
                tid: list(kws)
                for tid, kws in rows
                if kws
            }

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

    async def ensure_topic_source_link(
        self, link: TopicSourceLink
    ) -> tuple[TopicSourceLink, bool]:
        if link.source_id is not None:
            index_elements = ["topic_id", "source_id"]
            index_where = text("source_id IS NOT NULL")
            lookup_stmt = select(TopicSourceLinkRow).where(
                TopicSourceLinkRow.topic_id == link.topic_id,
                TopicSourceLinkRow.source_id == link.source_id,
            )
        elif link.domain_id is not None and link.section_id is not None:
            index_elements = ["topic_id", "domain_id", "section_id"]
            index_where = text("domain_id IS NOT NULL AND section_id IS NOT NULL")
            lookup_stmt = select(TopicSourceLinkRow).where(
                TopicSourceLinkRow.topic_id == link.topic_id,
                TopicSourceLinkRow.domain_id == link.domain_id,
                TopicSourceLinkRow.section_id == link.section_id,
            )
        elif link.domain_id is not None and link.section_id is None and link.pack_id is None:
            index_elements = ["topic_id", "domain_id"]
            index_where = text(
                "domain_id IS NOT NULL AND section_id IS NULL AND pack_id IS NULL"
            )
            lookup_stmt = select(TopicSourceLinkRow).where(
                TopicSourceLinkRow.topic_id == link.topic_id,
                TopicSourceLinkRow.domain_id == link.domain_id,
                TopicSourceLinkRow.section_id.is_(None),
                TopicSourceLinkRow.pack_id.is_(None),
            )
        elif (
            link.pack_id is not None
            and link.source_id is None
            and link.domain_id is None
            and link.section_id is None
        ):
            index_elements = ["topic_id", "pack_id"]
            index_where = text(
                "pack_id IS NOT NULL AND source_id IS NULL "
                "AND domain_id IS NULL AND section_id IS NULL"
            )
            lookup_stmt = select(TopicSourceLinkRow).where(
                TopicSourceLinkRow.topic_id == link.topic_id,
                TopicSourceLinkRow.pack_id == link.pack_id,
                TopicSourceLinkRow.source_id.is_(None),
                TopicSourceLinkRow.domain_id.is_(None),
                TopicSourceLinkRow.section_id.is_(None),
            )
        else:
            return await self.add_topic_source_link(link), True

        async with self._session_factory() as session:
            async with session.begin():
                inserted_id = await session.scalar(
                    pg_insert(TopicSourceLinkRow)
                    .values(
                        id=link.id,
                        topic_id=link.topic_id,
                        source_id=link.source_id,
                        domain_id=link.domain_id,
                        section_id=link.section_id,
                        pack_id=link.pack_id,
                        created_at=link.created_at,
                    )
                    .on_conflict_do_nothing(
                        index_elements=index_elements,
                        index_where=index_where,
                    )
                    .returning(TopicSourceLinkRow.id)
                )
                if inserted_id is not None:
                    row = await session.get(TopicSourceLinkRow, inserted_id)
                    assert row is not None
                    return _row_to_link(row), True

                row = await session.scalar(lookup_stmt)
                assert row is not None
                return _row_to_link(row), False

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
