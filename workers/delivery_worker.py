"""Delivery worker consuming match_events & scrape_triggers with XAUTOCLAIM and DLQ."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from contextlib import suppress
from datetime import UTC, datetime
from uuid import uuid4

from pydantic import ValidationError

from core.models.domain import WebhookStatus, WebhookSubscription
from core.models.events import MatchEventMessage, ScrapeTriggerEvent
from core.ports.delivery import WebhookDispatcherPort
from core.ports.queue import QueuePort, StreamMessage
from core.ports.storage import StoragePort
from core.telemetry import get_logger

logger = get_logger(__name__)

SCRAPE_TRIGGERS_STREAM = "inofra:scrape_triggers"
MATCH_EVENTS_STREAM = "inofra:match_events"
DELIVERY_CONSUMER_GROUP = "delivery_workers"
SUPPORTED_DELIVERY_STREAMS: tuple[str, str] = (
    MATCH_EVENTS_STREAM,
    SCRAPE_TRIGGERS_STREAM,
)


class DeliveryWorker:
    """Consumes Stream 2A & 2B, dispatches signed webhooks, reaps stalled PELs, and replays DLQs."""

    def __init__(
        self,
        *,
        queue: QueuePort,
        storage: StoragePort,
        dispatcher: WebhookDispatcherPort,
        consumer_name: str | None = None,
        scrape_trigger_webhooks: Sequence[WebhookSubscription] | None = None,
        visibility_timeout_ms: int = 60_000,
        max_stream_retries: int = 5,
        batch_size: int = 20,
        block_ms: int = 500,
        reaper_interval_sec: float = 15.0,
        max_concurrency: int = 8,
        circuit_cooldown_sec: float = 300.0,
    ) -> None:
        self._queue = queue
        self._storage = storage
        self._dispatcher = dispatcher
        self._group = DELIVERY_CONSUMER_GROUP
        self._consumer_name = consumer_name or f"delivery-{uuid4().hex[:8]}"
        self._scrape_trigger_webhooks = list(scrape_trigger_webhooks or [])
        self._visibility_timeout_ms = visibility_timeout_ms
        self._max_stream_retries = max_stream_retries
        self._batch_size = batch_size
        self._block_ms = block_ms
        self._reaper_interval_sec = reaper_interval_sec
        self._max_concurrency = max(1, max_concurrency)
        self._circuit_cooldown_sec = max(0.0, float(circuit_cooldown_sec))

    def _is_dispatchable(self, sub: WebhookSubscription, now: datetime) -> bool:
        if sub.status == WebhookStatus.ACTIVE:
            return True
        if (
            sub.status == WebhookStatus.CIRCUIT_OPEN
            and sub.circuit_opened_at is not None
            and self._circuit_cooldown_sec > 0
        ):
            opened = sub.circuit_opened_at
            if opened.tzinfo is None:
                opened = opened.replace(tzinfo=UTC)
            return (now - opened).total_seconds() >= self._circuit_cooldown_sec
        return False

    async def _dispatch_idempotent(
        self,
        sub: WebhookSubscription,
        *,
        event_id,
        event_type: str,
        payload: dict,
        sem: asyncio.Semaphore,
    ) -> str | None:
        """Dispatch once per (event_id, sub.id); returns error string or None on success."""
        sent_key = f"inofra:wh_sent:{event_id}:{sub.id}"
        if await self._queue.cache_get(sent_key) is not None:
            return None
        async with sem:
            result = await self._dispatcher.dispatch(
                sub,
                event_id=event_id,
                event_type=event_type,
                payload=payload,
            )
        if result.succeeded:
            await self._queue.cache_set(sent_key, "1", ttl_sec=86_400)
            return None
        return f"{sub.id}:{result.error}"

    async def _handle_match_event(self, message: StreamMessage) -> None:
        try:
            event = MatchEventMessage.model_validate(message.payload)
        except ValidationError as exc:
            await self._queue.move_to_dlq(
                MATCH_EVENTS_STREAM,
                self._group,
                message,
                error=f"invalid_match_event_payload: {exc}",
            )
            return

        subscriptions = await self._storage.list_matching_webhooks(
            event.tenant_id, event.topic_id, event.event_type
        )
        now = datetime.now(UTC)
        active_subs = [s for s in subscriptions if self._is_dispatchable(s, now)]
        if not active_subs:
            await self._queue.ack(MATCH_EVENTS_STREAM, self._group, message.message_id)
            return

        payload = event.model_dump(mode="json")
        sem = asyncio.Semaphore(self._max_concurrency)
        results = await asyncio.gather(
            *(
                self._dispatch_idempotent(
                    sub,
                    event_id=event.id,
                    event_type=event.event_type.value,
                    payload=payload,
                    sem=sem,
                )
                for sub in active_subs
            )
        )
        errors = [err for err in results if err is not None]

        if errors:
            await self._queue.move_to_dlq(
                MATCH_EVENTS_STREAM,
                self._group,
                message,
                error="; ".join(errors),
            )
            return

        await self._queue.ack(MATCH_EVENTS_STREAM, self._group, message.message_id)

    async def _handle_scrape_trigger(self, message: StreamMessage) -> None:
        try:
            trigger = ScrapeTriggerEvent.model_validate(message.payload)
        except ValidationError as exc:
            await self._queue.move_to_dlq(
                SCRAPE_TRIGGERS_STREAM,
                self._group,
                message,
                error=f"invalid_scrape_trigger_payload: {exc}",
            )
            return

        if not self._scrape_trigger_webhooks:
            await self._queue.ack(SCRAPE_TRIGGERS_STREAM, self._group, message.message_id)
            return

        payload = trigger.model_dump(mode="json")
        sem = asyncio.Semaphore(self._max_concurrency)
        resolved_subs: list[WebhookSubscription] = []
        for configured_sub in self._scrape_trigger_webhooks:
            persisted = await self._storage.get_webhook(configured_sub.id)
            resolved_subs.append(persisted if persisted is not None else configured_sub)

        results = await asyncio.gather(
            *(
                self._dispatch_idempotent(
                    target_sub,
                    event_id=trigger.trigger_id,
                    event_type=f"SCRAPE_TRIGGER_{trigger.trigger_reason}",
                    payload=payload,
                    sem=sem,
                )
                for target_sub in resolved_subs
            )
        )
        errors = [err for err in results if err is not None]

        if errors:
            await self._queue.move_to_dlq(
                SCRAPE_TRIGGERS_STREAM,
                self._group,
                message,
                error="; ".join(errors),
            )
            return

        await self._queue.ack(SCRAPE_TRIGGERS_STREAM, self._group, message.message_id)

    async def _handle_message(self, stream: str, message: StreamMessage) -> None:
        if stream == MATCH_EVENTS_STREAM:
            await self._handle_match_event(message)
        elif stream == SCRAPE_TRIGGERS_STREAM:
            await self._handle_scrape_trigger(message)
        else:
            raise ValueError(f"Unsupported delivery stream: {stream!r}")

    async def process_once(self, *, block_ms: int | None = None) -> int:
        """Consume one batch from match_events and scrape_triggers and deliver webhooks."""
        effective_block = self._block_ms if block_ms is None else block_ms
        processed = 0
        for stream in SUPPORTED_DELIVERY_STREAMS:
            try:
                messages = await self._queue.consume_group(
                    stream,
                    self._group,
                    self._consumer_name,
                    count=self._batch_size,
                    block_ms=effective_block,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "delivery_consume_error",
                    stream=stream,
                    error=str(exc),
                )
                continue
            for msg in messages:
                try:
                    await self._handle_message(stream, msg)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "delivery_processing_error",
                        stream=stream,
                        message_id=msg.message_id,
                        error=str(exc),
                    )
                processed += 1
        return processed

    async def reap_stalled_once(self) -> int:
        """Run one XAUTOCLAIM sweep across both streams; move poisoned entries to DLQ."""
        reclaimed_total = 0
        for stream in SUPPORTED_DELIVERY_STREAMS:
            try:
                stalled = await self._queue.reclaim_stalled(
                    stream,
                    self._group,
                    self._consumer_name,
                    min_idle_ms=self._visibility_timeout_ms,
                    count=self._batch_size,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "delivery_reclaim_error",
                    stream=stream,
                    error=str(exc),
                )
                continue
            for msg in stalled:
                reclaimed_total += 1
                if msg.delivery_count > self._max_stream_retries:
                    logger.warning(
                        "delivery_poisoned_message_dlq",
                        stream=stream,
                        message_id=msg.message_id,
                        delivery_count=msg.delivery_count,
                    )
                    await self._queue.move_to_dlq(
                        stream,
                        self._group,
                        msg,
                        error=(
                            f"max_stream_retries_exceeded: "
                            f"{msg.delivery_count} > {self._max_stream_retries}"
                        ),
                    )
                else:
                    try:
                        await self._handle_message(stream, msg)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "delivery_reclaimed_message_error",
                            stream=stream,
                            message_id=msg.message_id,
                            error=str(exc),
                        )
        return reclaimed_total

    async def replay_dlq(
        self,
        stream: str,
        *,
        message_ids: list[str] | None = None,
        count: int = 50,
    ) -> int:
        """Replay DLQ entries back onto the primary delivery stream."""
        base_stream = stream[:-4] if stream.endswith(".dlq") else stream
        if base_stream not in SUPPORTED_DELIVERY_STREAMS:
            raise ValueError(f"Unsupported delivery DLQ stream: {stream!r}")
        return await self._queue.replay_dlq(base_stream, message_ids=message_ids, count=count)

    async def _reaper_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.reap_stalled_once()
            except Exception as exc:
                logger.warning("delivery_reaper_error", error=str(exc))
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=self._reaper_interval_sec)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run delivery consumer loop alongside periodic XAUTOCLAIM background reaper."""
        stop = stop_event or asyncio.Event()
        reaper_task = asyncio.create_task(self._reaper_loop(stop))
        try:
            while not stop.is_set():
                try:
                    processed = await self.process_once()
                    if processed == 0 and not stop.is_set():
                        with suppress(TimeoutError):
                            await asyncio.wait_for(stop.wait(), timeout=0.01)
                except Exception as exc:
                    logger.warning("delivery_loop_error", error=str(exc))
                    with suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), timeout=0.5)
        finally:
            stop.set()
            reaper_task.cancel()
            with suppress(asyncio.CancelledError):
                await reaper_task
