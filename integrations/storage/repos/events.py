"""Story clustering, scrape triggers, verified match events, and alert feedback repository mixin."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import numpy as np
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import (
    AlertFeedback,
    ScrapeTrigger,
    StoryCluster,
    StoryEventType,
    TrackingMode,
    VerifiedMatchEvent,
)
from integrations.storage.models import (
    AlertFeedbackRow,
    ScrapeTriggerRow,
    StoryClusterRow,
    VerifiedMatchEventRow,
)
from integrations.storage.repos.mappers import (
    _normalize_embedding,
    _row_to_cluster,
    _row_to_event,
    _row_to_feedback,
    _row_to_scrape_trigger,
)


class EventsRepoMixin:
    """Repository methods for story clusters, scrape triggers, events, and feedback."""

    _session_factory: async_sessionmaker[AsyncSession]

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
        saved, _ = await self.record_alert_feedback_idempotent(feedback)
        return saved

    async def record_alert_feedback_idempotent(
        self, feedback: AlertFeedback
    ) -> tuple[AlertFeedback, bool]:
        async with self._session_factory() as session:
            async with session.begin():
                inserted_id = await session.scalar(
                    pg_insert(AlertFeedbackRow)
                    .values(
                        id=feedback.id,
                        event_id=feedback.event_id,
                        tenant_id=feedback.tenant_id,
                        topic_id=feedback.topic_id,
                        feedback_type=feedback.feedback_type.value,
                        origin=feedback.origin.value,
                        reason=feedback.reason,
                        added_negative_keyword=feedback.added_negative_keyword,
                        created_at=feedback.created_at,
                    )
                    .on_conflict_do_nothing(index_elements=["event_id", "origin"])
                    .returning(AlertFeedbackRow.id)
                )
                row = await session.scalar(
                    select(AlertFeedbackRow).where(
                        AlertFeedbackRow.event_id == feedback.event_id,
                        AlertFeedbackRow.origin == feedback.origin.value,
                    )
                )
                assert row is not None
                return _row_to_feedback(row), inserted_id is not None
