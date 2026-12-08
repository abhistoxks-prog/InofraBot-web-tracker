"""Semantic matching, story clustering, and keyword invalidation worker."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from uuid import UUID, uuid4

from pydantic import ValidationError

from core.clustering.engine import StoryClusterEngine
from core.matching.router import SemanticRouter
from core.models.domain import TopicStatus
from core.models.events import RawSighting
from core.normalization.dedup import CrossSourceDedupChecker
from core.ports.queue import QueuePort, StreamMessage
from core.ports.storage import StoragePort
from core.telemetry import get_logger
from integrations.ml.keyword_index import ScopedKeywordEntityIndex, ScopeLoader

logger = get_logger(__name__)

RAW_SIGHTINGS_STREAM = "inofra:raw_sightings"
MATCHER_CONSUMER_GROUP = "matcher_workers"


def build_scope_loader(storage: StoragePort) -> ScopeLoader:
    """Create a StoragePort-backed scope loader for ScopedKeywordEntityIndex."""

    async def _load_scope(scope_key: str) -> dict[UUID, list[str]]:
        kind, _, raw_id = scope_key.partition(":")
        if not raw_id:
            return {}
        try:
            target_id = UUID(raw_id)
        except ValueError:
            return {}

        section_id: UUID | None = None
        if kind == "source":
            source = await storage.get_source(target_id)
            if source is not None:
                section_id = source.section_id

        topics = await storage.list_active_topics_for_matching()
        result: dict[UUID, list[str]] = {}
        for topic in topics:
            if topic.status != TopicStatus.ACTIVE or not topic.keywords:
                continue
            links = await storage.list_topic_links(topic.id)
            matched_scope = False
            for link in links:
                if kind == "source" and (
                    link.source_id == target_id
                    or (section_id is not None and link.section_id == section_id)
                ):
                    matched_scope = True
                    break
                if kind == "domain" and link.domain_id == target_id:
                    matched_scope = True
                    break
                if kind == "pack" and link.pack_id == target_id:
                    matched_scope = True
                    break
            if matched_scope:
                result[topic.id] = list(topic.keywords)
        return result

    return _load_scope


class MatcherWorker:
    """Consumes `inofra:raw_sightings`, runs dedup + 3-tier ONNX router + StoryClusterEngine."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        dedup_checker: CrossSourceDedupChecker,
        semantic_router: SemanticRouter,
        cluster_engine: StoryClusterEngine,
        keyword_index: ScopedKeywordEntityIndex | None = None,
        consumer_name: str | None = None,
        visibility_timeout_ms: int = 60_000,
        max_stream_retries: int = 5,
        batch_size: int = 20,
        block_ms: int = 500,
        reaper_interval_sec: float = 15.0,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._dedup_checker = dedup_checker
        self._semantic_router = semantic_router
        self._cluster_engine = cluster_engine
        self._keyword_index = keyword_index
        self._group = MATCHER_CONSUMER_GROUP
        self._consumer_name = consumer_name or f"matcher-{uuid4().hex[:8]}"
        self._visibility_timeout_ms = visibility_timeout_ms
        self._max_stream_retries = max_stream_retries
        self._batch_size = batch_size
        self._block_ms = block_ms
        self._reaper_interval_sec = reaper_interval_sec

    async def _handle_message(self, message: StreamMessage) -> None:
        try:
            sighting = RawSighting.model_validate(message.payload)
        except ValidationError as exc:
            await self._queue.move_to_dlq(
                RAW_SIGHTINGS_STREAM,
                self._group,
                message,
                error=f"invalid_raw_sighting_payload: {exc}",
            )
            return

        is_unique, enriched = await self._dedup_checker.check_sighting(sighting)
        if not is_unique:
            await self._queue.ack(RAW_SIGHTINGS_STREAM, self._group, message.message_id)
            return

        route_result = await self._semantic_router.route_sighting(enriched)
        if route_result.matches:
            await self._cluster_engine.process_matches(
                route_result,
                publish_match_events=True,
            )

        await self._queue.ack(RAW_SIGHTINGS_STREAM, self._group, message.message_id)

    async def process_once(self, *, block_ms: int | None = None) -> int:
        """Consume one batch from `inofra:raw_sightings`."""
        effective_block = self._block_ms if block_ms is None else block_ms
        messages = await self._queue.consume_group(
            RAW_SIGHTINGS_STREAM,
            self._group,
            self._consumer_name,
            count=self._batch_size,
            block_ms=effective_block,
        )
        processed = 0
        for msg in messages:
            try:
                await self._handle_message(msg)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "matcher_processing_error",
                    message_id=msg.message_id,
                    error=str(exc),
                )
            processed += 1
        return processed

    async def reap_stalled_once(self) -> int:
        """Run XAUTOCLAIM on `inofra:raw_sightings`; route poisoned entries to DLQ."""
        stalled = await self._queue.reclaim_stalled(
            RAW_SIGHTINGS_STREAM,
            self._group,
            self._consumer_name,
            min_idle_ms=self._visibility_timeout_ms,
            count=self._batch_size,
        )
        reclaimed = 0
        for msg in stalled:
            reclaimed += 1
            if msg.delivery_count > self._max_stream_retries:
                logger.warning(
                    "matcher_poisoned_message_dlq",
                    message_id=msg.message_id,
                    delivery_count=msg.delivery_count,
                )
                await self._queue.move_to_dlq(
                    RAW_SIGHTINGS_STREAM,
                    self._group,
                    msg,
                    error=(
                        f"max_stream_retries_exceeded: "
                        f"{msg.delivery_count} > {self._max_stream_retries}"
                    ),
                )
            else:
                try:
                    await self._handle_message(msg)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "matcher_reclaimed_message_error",
                        message_id=msg.message_id,
                        error=str(exc),
                    )
        return reclaimed

    async def _reaper_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.reap_stalled_once()
            except Exception as exc:  # noqa: BLE001
                logger.warning("matcher_reaper_error", error=str(exc))
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=self._reaper_interval_sec)

    async def _kw_invalidation_loop(self, stop_event: asyncio.Event) -> None:
        if self._keyword_index is None:
            return
        while not stop_event.is_set():
            try:
                await self._keyword_index.run_invalidation_listener()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("matcher_kw_invalidation_error", error=str(exc))
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=1.0)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run sighting matcher loop with XAUTOCLAIM reaper and kw invalidation listener."""
        stop = stop_event or asyncio.Event()
        reaper_task = asyncio.create_task(self._reaper_loop(stop))
        kw_task = (
            asyncio.create_task(self._kw_invalidation_loop(stop))
            if self._keyword_index is not None
            else None
        )
        try:
            while not stop.is_set():
                try:
                    processed = await self.process_once()
                    if processed == 0 and not stop.is_set():
                        with suppress(TimeoutError):
                            await asyncio.wait_for(stop.wait(), timeout=0.01)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("matcher_loop_error", error=str(exc))
                    with suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), timeout=0.5)
        finally:
            stop.set()
            reaper_task.cancel()
            if kw_task is not None:
                kw_task.cancel()
            with suppress(asyncio.CancelledError):
                await reaper_task
            if kw_task is not None:
                with suppress(asyncio.CancelledError):
                    await kw_task
