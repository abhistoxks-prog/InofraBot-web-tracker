"""Cold-start Poll #1 baselining and same-source deduplication with shared Smart Peek cache."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from core.models.domain import PeekStatus, SeenItem, Source, TrackingMode
from core.models.events import RawSighting
from core.models.probing import RawItem
from core.normalization.peek import peek_cache_key
from core.normalization.url import canonicalize_url
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort

SIGHTING_DEDUP_KEY_PREFIX = "inofra:sighting_dedup:"
DEFAULT_SIGHTING_DEDUP_TTL_SEC = 259_200  # 72 hours


def _ensure_utc(dt: datetime) -> datetime:
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def _deduplicate_raw_items(raw_items: list[RawItem]) -> list[RawItem]:
    seen_urls: set[str] = set()
    unique: list[RawItem] = []
    for item in raw_items:
        if item.canonical_url in seen_urls:
            continue
        seen_urls.add(item.canonical_url)
        unique.append(item)
    return unique


DEFAULT_MAX_DATELESS_INITIAL_ITEMS = 10


class PollerBaseliner:
    """Prevents Poll #1 historical alert floods while allowing immediate L1/recent delivery."""

    def __init__(
        self,
        storage: StoragePort,
        *,
        max_dateless_initial_items: int = DEFAULT_MAX_DATELESS_INITIAL_ITEMS,
    ) -> None:
        self._storage = storage
        self._max_dateless_initial_items = max(0, int(max_dateless_initial_items))

    def _to_sighting(self, source: Source, item: RawItem, now: datetime) -> RawSighting:
        return RawSighting(
            sighting_id=uuid4(),
            source_id=source.id,
            domain_id=source.domain_id,
            section_id=source.section_id,
            tracking_mode=source.tracking_mode,
            canonical_url=item.canonical_url,
            raw_url=item.raw_url,
            title=item.title,
            snippet=item.snippet,
            content_hash=item.content_hash,
            diff_summary=item.diff_summary,
            peeked_text=None,
            peek_status=PeekStatus.NOT_NEEDED,
            published_at=item.published_at,
            sighted_at=now,
            entities=list(item.entities),
            is_frontier_page=False,
        )

    async def apply_poll_batch(
        self,
        source: Source,
        raw_items: list[RawItem],
        *,
        now: datetime | None = None,
    ) -> list[RawSighting]:
        """Process a polled batch against source baseline state and ``seen_items``."""
        ref_now = _ensure_utc(now) if now is not None else datetime.now(UTC)
        unique_items = _deduplicate_raw_items(raw_items)

        seen_records = [
            SeenItem(
                source_id=source.id,
                canonical_url=item.canonical_url,
                content_hash=item.content_hash,
                last_lastmod_at=item.lastmod_at,
                last_text_snapshot=item.text_snapshot,
                first_seen_at=ref_now,
            )
            for item in unique_items
        ]

        # Poll #1 Cold-Start Baseline
        if source.baselined_at is None:
            if seen_records:
                await self._storage.bulk_insert_seen_items(source.id, seen_records)

            if source.tracking_mode == TrackingMode.PAGE_DIFF:
                first = unique_items[0] if unique_items else None
                await self._storage.mark_source_baselined(
                    source.id,
                    baselined_at=ref_now,
                    content_hash=first.content_hash if first is not None else None,
                    text_snapshot=first.text_snapshot if first is not None else None,
                )
                return []

            await self._storage.mark_source_baselined(source.id, baselined_at=ref_now)
            if source.emit_recent_hours > 0:
                cutoff = ref_now - timedelta(hours=source.emit_recent_hours)
                has_any_timestamp = any(
                    (item.published_at is not None or item.lastmod_at is not None)
                    for item in unique_items
                )
                if has_any_timestamp:
                    return [
                        self._to_sighting(source, item, ref_now).model_copy(
                            update={"bypass_dedup": True}
                        )
                        for item in unique_items
                        if (ts := (item.published_at or item.lastmod_at)) is not None
                        and _ensure_utc(ts) >= cutoff
                    ]
                # HTML card/link-density pages (L6/L7) often omit per-card timestamps.
                # Emit the top N items in page order so lookback_hours > 0 still surfaces
                # current top posts instead of silently dropping everything on Poll #1.
                if self._max_dateless_initial_items > 0:
                    return [
                        self._to_sighting(source, item, ref_now).model_copy(
                            update={"bypass_dedup": True}
                        )
                        for item in unique_items[: self._max_dateless_initial_items]
                    ]
            return []

        # Subsequent Polls / Pre-Baselined L1 Push Sources
        if source.tracking_mode == TrackingMode.PAGE_DIFF:
            sightings: list[RawSighting] = []
            for item in unique_items:
                if source.last_content_hash is not None:
                    if item.content_hash != source.last_content_hash:
                        sightings.append(self._to_sighting(source, item, ref_now))
                        await self._storage.mark_source_baselined(
                            source.id,
                            baselined_at=source.baselined_at,
                            content_hash=item.content_hash,
                            text_snapshot=item.text_snapshot,
                        )
                else:
                    existing = await self._storage.get_seen_item(source.id, item.canonical_url)
                    if existing is None:
                        await self._storage.bulk_insert_seen_items(
                            source.id,
                            [
                                SeenItem(
                                    source_id=source.id,
                                    canonical_url=item.canonical_url,
                                    content_hash=item.content_hash,
                                    last_lastmod_at=item.lastmod_at,
                                    last_text_snapshot=item.text_snapshot,
                                    first_seen_at=ref_now,
                                )
                            ],
                        )
                        sightings.append(self._to_sighting(source, item, ref_now))
                    elif existing.content_hash != item.content_hash:
                        sightings.append(self._to_sighting(source, item, ref_now))
                    await self._storage.mark_source_baselined(
                        source.id,
                        baselined_at=source.baselined_at,
                        content_hash=item.content_hash,
                        text_snapshot=item.text_snapshot,
                    )
            return sightings

        if not seen_records:
            return []

        inserted_urls = await self._storage.bulk_insert_seen_items(source.id, seen_records)
        return [
            self._to_sighting(source, item, ref_now)
            for item in unique_items
            if item.canonical_url in inserted_urls
        ]


class CrossSourceDedupChecker:
    """Deduplicates sightings within the same ``source_id`` and shares Smart Peek cache.

    Sightings from distinct ``source_id``s are NEVER suppressed so downstream
    ``StoryClusterEngine`` can emit ``StoryEventType.STORY_CORROBORATED``.
    """

    def __init__(
        self,
        queue: QueuePort,
        *,
        dedup_ttl_sec: int = DEFAULT_SIGHTING_DEDUP_TTL_SEC,
    ) -> None:
        self._queue = queue
        self._dedup_ttl_sec = dedup_ttl_sec

    @staticmethod
    def make_source_dedup_key(sighting: RawSighting) -> str:
        origin = (
            f"source:{sighting.source_id}"
            if sighting.source_id is not None
            else f"domain:{sighting.domain_id}"
        )
        try:
            canon = canonicalize_url(sighting.canonical_url)
        except ValueError:
            canon = sighting.canonical_url

        if sighting.tracking_mode == TrackingMode.PAGE_DIFF:
            raw = f"{origin}|{canon}|PAGE_DIFF|{sighting.content_hash}"
        else:
            raw = f"{origin}|{canon}|FEED_DISCOVERY"
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        return f"{SIGHTING_DEDUP_KEY_PREFIX}{digest}"

    async def is_duplicate(self, sighting: RawSighting) -> bool:
        """Return True iff an identical sighting was already seen for the same origin."""
        key = self.make_source_dedup_key(sighting)
        count = await self._queue.incr_with_ttl(key, ttl_sec=self._dedup_ttl_sec)
        return count > 1

    async def _attach_shared_peek(self, sighting: RawSighting) -> RawSighting:
        if sighting.peeked_text is not None:
            return sighting
        try:
            canon = canonicalize_url(sighting.canonical_url)
        except ValueError:
            canon = sighting.canonical_url
        raw = await self._queue.cache_get(peek_cache_key(canon))
        if raw is None:
            return sighting
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return sighting

        if payload.get("status") == PeekStatus.PEEKED.value and isinstance(
            payload.get("text"), str
        ) and payload["text"]:
            return sighting.model_copy(
                update={
                    "peeked_text": payload["text"],
                    "peek_status": PeekStatus.SKIPPED_CACHE,
                }
            )
        if payload.get("status") == PeekStatus.FAILED_FALLBACK.value:
            return sighting.model_copy(update={"peek_status": PeekStatus.FAILED_FALLBACK})
        return sighting

    async def check_sighting(self, sighting: RawSighting) -> tuple[bool, RawSighting]:
        """Check same-source uniqueness and enrich with shared Smart Peek cache if available.

        Returns ``(is_unique, enriched_sighting)``.
        """
        if not sighting.bypass_dedup and await self.is_duplicate(sighting):
            return False, sighting
        enriched = await self._attach_shared_peek(sighting)
        return True, enriched

    async def deduplicate_batch(self, sightings: list[RawSighting]) -> list[RawSighting]:
        """Filter out same-source duplicates while preserving cross-source sightings."""
        results: list[RawSighting] = []
        for sighting in sightings:
            is_unique, enriched = await self.check_sighting(sighting)
            if is_unique:
                results.append(enriched)
        return results
