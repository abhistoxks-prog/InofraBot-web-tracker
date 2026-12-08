"""Race-free StoryClusterEngine with atomic 1x ScrapeTriggerEvent coordination."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from typing import Literal
from uuid import uuid4

from pydantic import ValidationError

from core.config import Settings, get_settings
from core.matching.router import SemanticRouteResult
from core.models.domain import ScrapeTrigger, TrackingMode, VerifiedMatchEvent
from core.models.events import MatchEventMessage, ScrapeTriggerEvent
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.telemetry import EVENTS_EMITTED_TOTAL

MATCH_EVENTS_STREAM = "inofra:match_events"
DEFAULT_TRIGGER_DEDUP_TTL_SEC = 259_200


def build_scrape_dedup_key(
    *,
    canonical_url: str,
    tracking_mode: TrackingMode,
    content_hash: str,
) -> tuple[str, Literal["NEW_URL", "PAGE_CHANGED"]]:
    """Build deterministic dedup key and trigger reason per Section 5.2."""
    if tracking_mode == TrackingMode.PAGE_DIFF:
        reason: Literal["NEW_URL", "PAGE_CHANGED"] = "PAGE_CHANGED"
        raw = f"{canonical_url}|PAGE_CHANGED|{content_hash}"
    else:
        reason = "NEW_URL"
        raw = f"{canonical_url}|NEW_URL"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest(), reason


class StoryClusterEngine:
    """Clusters matched stories per topic and coordinates strictly-once ScrapeTriggers."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        window_hours: int | None = None,
        cosine_threshold: float | None = None,
        trigger_dedup_ttl_sec: int = DEFAULT_TRIGGER_DEDUP_TTL_SEC,
    ) -> None:
        try:
            settings: Settings | None = (
                get_settings() if (window_hours is None or cosine_threshold is None) else None
            )
        except ValidationError:
            settings = None
        self._storage = storage
        self._queue = queue
        self._window_hours = (
            window_hours
            if window_hours is not None
            else (settings.STORY_CLUSTER_WINDOW_HOURS if settings is not None else 72)
        )
        self._cosine_threshold = (
            cosine_threshold
            if cosine_threshold is not None
            else (settings.STORY_CLUSTER_COSINE_THRESHOLD if settings is not None else 0.88)
        )
        self._trigger_dedup_ttl_sec = trigger_dedup_ttl_sec

    async def process_matches(
        self,
        route_result: SemanticRouteResult,
        *,
        now: datetime | None = None,
        publish_match_events: bool = False,
    ) -> list[VerifiedMatchEvent]:
        """Claim/record ScrapeTrigger, cluster per topic, and record VerifiedMatchEvents."""
        if not route_result.matches:
            return []

        ref_now = now or datetime.now(UTC)
        sighting = route_result.sighting

        dedup_key, trigger_reason = build_scrape_dedup_key(
            canonical_url=sighting.canonical_url,
            tracking_mode=sighting.tracking_mode,
            content_hash=sighting.content_hash,
        )
        content_hash = sighting.content_hash if trigger_reason == "PAGE_CHANGED" else None

        candidate_trigger = ScrapeTriggerEvent(
            trigger_id=uuid4(),
            dedup_key=dedup_key,
            canonical_url=sighting.canonical_url,
            trigger_reason=trigger_reason,
            content_hash=content_hash,
            diff_summary=sighting.diff_summary,
            source_id=sighting.source_id,
            domain_id=sighting.domain_id,
            created_at=ref_now,
        )
        _is_new_trigger, canonical_trigger_id = (
            await self._queue.claim_and_publish_scrape_trigger(
                dedup_key=dedup_key,
                candidate_trigger=candidate_trigger,
                ttl_sec=self._trigger_dedup_ttl_sec,
            )
        )

        # BOTH is_new=True and is_new=False callers MUST call record_scrape_trigger
        # BEFORE inserting any child VerifiedMatchEvent to prevent concurrent FK races.
        recorded_trigger = await self._storage.record_scrape_trigger(
            ScrapeTrigger(
                id=canonical_trigger_id,
                dedup_key=dedup_key,
                canonical_url=sighting.canonical_url,
                trigger_reason=trigger_reason,
                content_hash=content_hash,
                diff_summary=sighting.diff_summary,
                source_id=sighting.source_id,
                domain_id=sighting.domain_id,
                created_at=ref_now,
            )
        )

        emitted: list[VerifiedMatchEvent] = []
        for decision in route_result.matches:
            cluster, event_type, _is_new_cluster = await self._storage.cluster_and_record_match(
                topic_id=decision.topic.id,
                tracking_mode=sighting.tracking_mode,
                canonical_url=sighting.canonical_url,
                title=sighting.title,
                embedding=route_result.embedding,
                entities=list(sighting.entities),
                window_hours=self._window_hours,
                cosine_threshold=self._cosine_threshold,
            )

            event = VerifiedMatchEvent(
                id=uuid4(),
                tenant_id=decision.topic.tenant_id,
                topic_id=decision.topic.id,
                source_id=sighting.source_id,
                domain_id=sighting.domain_id,
                section_id=sighting.section_id,
                story_cluster_id=cluster.id,
                scrape_trigger_id=recorded_trigger.id,
                event_type=event_type,
                canonical_url=sighting.canonical_url,
                title=sighting.title,
                snippet=sighting.peeked_text or sighting.snippet,
                diff_summary=sighting.diff_summary,
                confidence=decision.confidence,
                matched_tier=decision.matched_tier,
                matched_keywords=list(decision.matched_keywords),
                created_at=ref_now,
            )
            persisted = await self._storage.record_verified_match_event(event)
            EVENTS_EMITTED_TOTAL.labels(event_type=event_type.value).inc()
            emitted.append(persisted)

            if publish_match_events:
                msg = MatchEventMessage.model_validate(persisted.model_dump())
                await self._queue.publish(MATCH_EVENTS_STREAM, msg.model_dump(mode="json"))
                await self._queue.publish_sse_event(persisted.tenant_id, msg)

        return emitted
