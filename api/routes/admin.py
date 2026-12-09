"""Admin-only DLQ inspection & replay routes (/v1/admin/dlq/*)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Body, HTTPException, status
from pydantic import Field

from api.auth import AdminDep
from api.deps import QueueDep
from core.models.domain import InofraModel
from core.ports.queue import StreamMessage

router = APIRouter(prefix="/v1/admin", tags=["admin"])

WORKER_ROLES: tuple[str, ...] = ("probe", "poller", "matcher", "stream", "delivery")
WORKER_HEARTBEAT_PREFIX = "inofra:worker:heartbeat:"

VALID_DLQ_STREAMS: tuple[str, ...] = (
    "inofra:probe_jobs",
    "inofra:raw_sightings",
    "inofra:scrape_triggers",
    "inofra:match_events",
)


class DlqListResponse(InofraModel):
    streams: dict[str, list[StreamMessage]]


class ReplayDlqRequest(InofraModel):
    message_ids: list[str] | None = None
    count: int = Field(default=50, ge=1, le=500)


class ReplayDlqResponse(InofraModel):
    stream: str
    replayed_count: int


class QueueStreamView(InofraModel):
    stream: str
    length: int
    messages: list[StreamMessage]


class QueueListResponse(InofraModel):
    queues: list[QueueStreamView]


class PurgeQueueRequest(InofraModel):
    message_ids: list[str] | None = None


class PurgeQueueResponse(InofraModel):
    stream: str
    purged_count: int


@router.get("/queues", response_model=QueueListResponse)
async def list_queue_streams(_admin: AdminDep, queue: QueueDep) -> QueueListResponse:
    views: list[QueueStreamView] = []
    for stream in VALID_DLQ_STREAMS:
        length = await queue.stream_length(stream)
        messages = await queue.list_stream(stream, count=50)
        views.append(QueueStreamView(stream=stream, length=length, messages=messages))
    return QueueListResponse(queues=views)


@router.post("/queues/{stream}/purge", response_model=PurgeQueueResponse)
async def purge_queue_stream(
    stream: str,
    _admin: AdminDep,
    queue: QueueDep,
    body: Annotated[PurgeQueueRequest | None, Body()] = None,
) -> PurgeQueueResponse:
    if stream not in VALID_DLQ_STREAMS:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid stream name: {stream!r}",
        )
    req = body or PurgeQueueRequest()
    purged_count = await queue.purge_stream(stream, message_ids=req.message_ids)
    return PurgeQueueResponse(stream=stream, purged_count=purged_count)


class WorkerHeartbeatView(InofraModel):
    role: str
    alive: bool
    consumer: str | None = None
    pid: int | None = None
    updated_at: datetime | None = None


class WorkerHealthResponse(InofraModel):
    workers: list[WorkerHeartbeatView]


@router.get("/workers", response_model=WorkerHealthResponse)
async def get_workers_health(_admin: AdminDep, queue: QueueDep) -> WorkerHealthResponse:
    views: list[WorkerHeartbeatView] = []
    for role in WORKER_ROLES:
        raw = await queue.cache_get(f"{WORKER_HEARTBEAT_PREFIX}{role}")
        if raw is None:
            views.append(WorkerHeartbeatView(role=role, alive=False))
            continue
        try:
            data = json.loads(raw)
            updated_raw = data.get("updated_at")
            updated_at = (
                datetime.fromisoformat(updated_raw)
                if isinstance(updated_raw, str)
                else datetime.now(UTC)
            )
            views.append(
                WorkerHeartbeatView(
                    role=role,
                    alive=True,
                    consumer=str(data.get("consumer")) if data.get("consumer") else None,
                    pid=int(data["pid"]) if data.get("pid") is not None else None,
                    updated_at=updated_at,
                )
            )
        except (ValueError, TypeError, json.JSONDecodeError):
            views.append(WorkerHeartbeatView(role=role, alive=True))
    return WorkerHealthResponse(workers=views)


@router.get("/dlq", response_model=DlqListResponse)
async def list_dlq_streams(_admin: AdminDep, queue: QueueDep) -> DlqListResponse:
    streams_data: dict[str, list[StreamMessage]] = {}
    for stream in VALID_DLQ_STREAMS:
        streams_data[stream] = await queue.list_dlq(stream, count=50)
    return DlqListResponse(streams=streams_data)


@router.post("/dlq/{stream}/replay", response_model=ReplayDlqResponse)
async def replay_dlq_stream(
    stream: str,
    _admin: AdminDep,
    queue: QueueDep,
    body: Annotated[ReplayDlqRequest | None, Body()] = None,
) -> ReplayDlqResponse:
    if stream not in VALID_DLQ_STREAMS:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid stream name: {stream!r}",
        )
    req = body or ReplayDlqRequest()
    replayed_count = await queue.replay_dlq(
        stream,
        message_ids=req.message_ids,
        count=req.count,
    )
    return ReplayDlqResponse(stream=stream, replayed_count=replayed_count)
