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
    QueueDep,
    SettingsDep,
    StorageDep,
    enforce_rate_limit,
    invalidate_kw_scopes,
    scope_keys_from_links,
)
from core.models.domain import (
    AlertFeedback,
    AlertFeedbackType,
    InofraModel,
    Topic,
    VerifiedMatchEvent,
)
from core.models.events import MatchEventMessage

router = APIRouter(prefix="/v1/events", tags=["events"])

_SSE_TICKET_PREFIX = "inofra:sse_ticket:"
_SSE_TICKET_TTL_SEC = 60
_SSE_KEEPALIVE_SEC = 15.0
_ACTIVE_SSE_CONNECTIONS: dict[UUID, int] = {}


class SseTicketResponse(InofraModel):
    ticket: str
    expires_in_sec: int


class EventListResponse(InofraModel):
    items: list[VerifiedMatchEvent]


class EventFeedbackRequest(InofraModel):
    feedback_type: AlertFeedbackType
    negative_keyword: str | None = None


class EventFeedbackResponse(InofraModel):
    feedback: AlertFeedback
    topic: Topic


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

    active = _ACTIVE_SSE_CONNECTIONS.get(tenant_id, 0)
    if active >= settings.SSE_MAX_CONNECTIONS_PER_TENANT:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many concurrent SSE connections for this tenant",
        )
    _ACTIVE_SSE_CONNECTIONS[tenant_id] = active + 1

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
        # Yield briefly so pubsub subscription registers before flushing connected comment.
        await asyncio.sleep(0.01)
        try:
            yield ": connected\n\n"
            while True:
                try:
                    msg = await asyncio.wait_for(local_q.get(), timeout=_SSE_KEEPALIVE_SEC)
                except TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                if msg is None:
                    break
                yield f"event: match\ndata: {msg.model_dump_json()}\n\n"
        finally:
            pump_task.cancel()
            with suppress(asyncio.CancelledError):
                await pump_task
            remaining = _ACTIVE_SSE_CONNECTIONS.get(tenant_id, 1) - 1
            if remaining <= 0:
                _ACTIVE_SSE_CONNECTIONS.pop(tenant_id, None)
            else:
                _ACTIVE_SSE_CONNECTIONS[tenant_id] = remaining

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

    feedback = await storage.record_alert_feedback(
        AlertFeedback(
            id=uuid4(),
            event_id=event.id,
            tenant_id=auth.tenant_id,
            topic_id=topic.id,
            feedback_type=body.feedback_type,
            added_negative_keyword=neg_kw,
            created_at=datetime.now(UTC),
        )
    )

    if neg_kw is not None:
        existing_lower = {k.lower() for k in topic.negative_keywords}
        if neg_kw.lower() not in existing_lower:
            topic = await storage.update_topic(
                topic.model_copy(
                    update={"negative_keywords": [*topic.negative_keywords, neg_kw]}
                )
            )
        links = await storage.list_topic_links(topic.id)
        await invalidate_kw_scopes(queue, scope_keys_from_links(links))

    return EventFeedbackResponse(feedback=feedback, topic=topic)
