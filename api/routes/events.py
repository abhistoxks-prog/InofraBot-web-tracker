"""Match events, single-use SSE tickets, live stream, and feedback routes (/v1/events/*)."""

from __future__ import annotations

import asyncio
import json
import secrets
from collections.abc import AsyncIterator
from contextlib import suppress
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Query, status
from fastapi.responses import StreamingResponse

from api.auth import AuthDep
from api.deps import (
    EmbedderDep,
    QueueDep,
    SettingsDep,
    StorageDep,
    enforce_rate_limit,
    invalidate_kw_scopes,
    scope_keys_from_links,
)
from core.learning.bandit import update_bandit_stats
from core.learning.prototypes import update_prototype_centroid
from core.models.domain import (
    AlertFeedback,
    AlertFeedbackType,
    FeedbackOrigin,
    InofraModel,
    Topic,
    VerifiedMatchEvent,
)
from core.models.events import MatchEventMessage
from core.telemetry import get_logger

logger = get_logger(__name__)

router = APIRouter(prefix="/v1/events", tags=["events"])

_SSE_TICKET_PREFIX = "inofra:sse_ticket:"
_SSE_TICKET_TTL_SEC = 60
_SSE_KEEPALIVE_SEC = 15.0
# Cluster-wide slot lease: refreshed every keepalive interval, so a crashed API replica's
# slots expire on their own instead of locking the tenant out forever.
_SSE_SLOT_TTL_SEC = 45


class SseTicketResponse(InofraModel):
    ticket: str
    expires_in_sec: int


class EventListResponse(InofraModel):
    items: list[VerifiedMatchEvent]


class EventFeedbackRequest(InofraModel):
    feedback_type: AlertFeedbackType
    origin: FeedbackOrigin = FeedbackOrigin.PIPELINE_AUTO
    reason: str | None = None
    negative_keyword: str | None = None


class EventFeedbackResponse(InofraModel):
    feedback: AlertFeedback
    topic: Topic
    deduplicated: bool = False


@router.post("/ticket", status_code=status.HTTP_201_CREATED, response_model=SseTicketResponse)
async def create_sse_ticket(auth: AuthDep, queue: QueueDep) -> SseTicketResponse:
    await enforce_rate_limit(
        queue, bucket="sse_ticket", tenant_id=auth.tenant_id, limit=60, window_sec=60
    )
    ticket = secrets.token_urlsafe(32)
    payload = json.dumps({"tenant_id": str(auth.tenant_id), "role": auth.role.value})
    await queue.cache_set(
        f"{_SSE_TICKET_PREFIX}{ticket}",
        payload,
        ttl_sec=_SSE_TICKET_TTL_SEC,
    )
    return SseTicketResponse(ticket=ticket, expires_in_sec=_SSE_TICKET_TTL_SEC)


@router.get("/stream")
async def stream_events(
    queue: QueueDep,
    settings: SettingsDep,
    ticket: Annotated[str | None, Query()] = None,
) -> StreamingResponse:
    cleaned_ticket = (ticket or "").strip()
    if not cleaned_ticket:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing SSE ticket",
        )

    raw_ticket = await queue.cache_getdel(f"{_SSE_TICKET_PREFIX}{cleaned_ticket}")
    if raw_ticket is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid, expired, or already used SSE ticket",
        )

    try:
        ticket_data = json.loads(raw_ticket)
        tenant_id = UUID(str(ticket_data["tenant_id"]))
    except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Malformed SSE ticket payload",
        ) from exc

    connection_id = uuid4().hex
    acquired = await queue.acquire_sse_slot(
        tenant_id,
        connection_id,
        max_connections=settings.SSE_MAX_CONNECTIONS_PER_TENANT,
        ttl_sec=_SSE_SLOT_TTL_SEC,
    )
    if not acquired:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many concurrent SSE connections for this tenant",
        )

    async def _event_stream() -> AsyncIterator[str]:
        local_q: asyncio.Queue[MatchEventMessage | None] = asyncio.Queue(
            maxsize=settings.SSE_QUEUE_MAXSIZE
        )

        async def _pump() -> None:
            try:
                async for msg in queue.subscribe_sse_events(tenant_id):
                    if local_q.full():
                        # Drop oldest event under backpressure so slow clients never OOM the API.
                        with suppress(asyncio.QueueEmpty):
                            local_q.get_nowait()
                    with suppress(asyncio.QueueFull):
                        local_q.put_nowait(msg)
            except asyncio.CancelledError:
                raise
            finally:
                if local_q.full():
                    with suppress(asyncio.QueueEmpty):
                        local_q.get_nowait()
                with suppress(asyncio.QueueFull):
                    local_q.put_nowait(None)

        pump_task = asyncio.create_task(_pump())
        loop = asyncio.get_running_loop()
        last_refresh = loop.time()

        async def _maybe_refresh_slot() -> None:
            nonlocal last_refresh
            if loop.time() - last_refresh >= _SSE_KEEPALIVE_SEC:
                last_refresh = loop.time()
                await queue.refresh_sse_slot(
                    tenant_id, connection_id, ttl_sec=_SSE_SLOT_TTL_SEC
                )

        # Yield briefly so pubsub subscription registers before flushing connected comment.
        await asyncio.sleep(0.01)
        try:
            yield ": connected\n\n"
            while True:
                try:
                    msg = await asyncio.wait_for(local_q.get(), timeout=_SSE_KEEPALIVE_SEC)
                except TimeoutError:
                    await _maybe_refresh_slot()
                    yield ": keepalive\n\n"
                    continue
                if msg is None:
                    break
                await _maybe_refresh_slot()
                yield f"event: match\ndata: {msg.model_dump_json()}\n\n"
        finally:
            pump_task.cancel()
            with suppress(asyncio.CancelledError):
                await pump_task
            with suppress(Exception):
                await queue.release_sse_slot(tenant_id, connection_id)

    return StreamingResponse(
        _event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("", response_model=EventListResponse)
async def list_events(
    auth: AuthDep,
    storage: StorageDep,
    topic_id: Annotated[UUID | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> EventListResponse:
    items = await storage.list_events(
        auth.tenant_id,
        topic_id=topic_id,
        limit=limit,
        offset=offset,
    )
    return EventListResponse(items=items)


@router.post(
    "/{event_id}/feedback",
    status_code=status.HTTP_201_CREATED,
    response_model=EventFeedbackResponse,
)
async def submit_event_feedback(
    event_id: UUID,
    body: EventFeedbackRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
    embedder: EmbedderDep,
) -> EventFeedbackResponse:
    event = await storage.get_event(event_id)
    if event is None or event.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found")

    topic = await storage.get_topic(event.topic_id)
    if topic is None or topic.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Topic not found")

    neg_kw = body.negative_keyword.strip() if body.negative_keyword else None
    if neg_kw == "":
        neg_kw = None

    feedback, is_new = await storage.record_alert_feedback_idempotent(
        AlertFeedback(
            id=uuid4(),
            event_id=event.id,
            tenant_id=auth.tenant_id,
            topic_id=topic.id,
            feedback_type=body.feedback_type,
            origin=body.origin,
            reason=body.reason,
            added_negative_keyword=neg_kw,
            created_at=datetime.now(UTC),
        )
    )

    if not is_new:
        logger.debug(
            "event_feedback_deduplicated",
            event_id=str(event.id),
            origin=body.origin.value,
        )
        return EventFeedbackResponse(feedback=feedback, topic=topic, deduplicated=True)

    # 1. Online Rocchio Topic Prototype Update
    topic_updates: dict[str, object] = {}
    if body.feedback_type in {
        AlertFeedbackType.USEFUL,
        AlertFeedbackType.NOISE,
        AlertFeedbackType.FALSE_ALARM,
    }:
        item_text = f"{event.title}\n{event.snippet}".strip()
        if item_text:
            emb = await embedder.embed_query(item_text)
            if body.feedback_type == AlertFeedbackType.USEFUL:
                new_bytes, new_cnt = update_prototype_centroid(
                    topic.positive_centroid, topic.positive_feedback_count, emb
                )
                topic_updates["positive_centroid"] = new_bytes
                topic_updates["positive_feedback_count"] = new_cnt
            else:
                new_bytes, new_cnt = update_prototype_centroid(
                    topic.negative_centroid, topic.negative_feedback_count, emb
                )
                topic_updates["negative_centroid"] = new_bytes
                topic_updates["negative_feedback_count"] = new_cnt

    if neg_kw is not None:
        existing_lower = {k.lower() for k in topic.negative_keywords}
        if neg_kw.lower() not in existing_lower:
            topic_updates["negative_keywords"] = [*topic.negative_keywords, neg_kw]

    if topic_updates:
        topic = await storage.update_topic(topic.model_copy(update=topic_updates))
        if "negative_keywords" in topic_updates:
            links = await storage.list_topic_links(topic.id)
            await invalidate_kw_scopes(queue, scope_keys_from_links(links))

    # 2. Online Source Registry Bayesian Bandit + Peak-Hour Histogram Update
    if event.source_id is not None:
        source = await storage.get_source(event.source_id)
        if source is not None:
            new_alpha, new_beta = update_bandit_stats(
                source.bandit_alpha, source.bandit_beta, verdict=body.feedback_type
            )
            hist = dict(source.publish_hour_histogram)
            useful_cnt = source.useful_events_count
            noise_cnt = source.noise_events_count
            if body.feedback_type == AlertFeedbackType.USEFUL:
                useful_cnt += 1
                hour_key = f"{event.created_at.astimezone(UTC).hour:02d}"
                hist[hour_key] = int(hist.get(hour_key, 0)) + 1
            elif body.feedback_type in {
                AlertFeedbackType.NOISE,
                AlertFeedbackType.FALSE_ALARM,
            }:
                noise_cnt += 1
            await storage.update_source(
                source.model_copy(
                    update={
                        "bandit_alpha": new_alpha,
                        "bandit_beta": new_beta,
                        "useful_events_count": useful_cnt,
                        "noise_events_count": noise_cnt,
                        "publish_hour_histogram": hist,
                    }
                )
            )
            logger.info(
                "online_learning_feedback_applied",
                event_id=str(event.id),
                topic_id=str(topic.id),
                source_id=str(source.id),
                verdict=body.feedback_type.value,
                origin=body.origin.value,
                bandit_alpha=new_alpha,
                bandit_beta=new_beta,
            )

    return EventFeedbackResponse(feedback=feedback, topic=topic, deduplicated=False)
