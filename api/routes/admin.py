"""Admin-only DLQ inspection & replay routes (/v1/admin/dlq/*)."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Body, HTTPException, status
from pydantic import Field

from api.auth import AdminDep
from api.deps import QueueDep
from core.models.domain import InofraModel
from core.ports.queue import StreamMessage

router = APIRouter(prefix="/v1/admin", tags=["admin"])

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
