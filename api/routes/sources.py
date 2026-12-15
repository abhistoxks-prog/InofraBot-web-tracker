"""Source registry, probing, L1 creation, and admin governance routes (/v1/sources/*)."""

from __future__ import annotations

import secrets
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Response, status
from pydantic import Field

from api.auth import AdminDep, AuthDep
from api.deps import PROBE_JOBS_STREAM, QueueDep, StorageDep, enforce_rate_limit
from core.models.domain import (
    DetectionLayer,
    InofraModel,
    Source,
    SourceStatus,
    TenantRole,
    TrackingMode,
    TrackingModeHint,
)
from core.models.events import ProbeJobEvent
from core.normalization.url import canonicalize_url, registrable_domain
from integrations.http.ssrf import SSRFError, async_validate_safe_url

router = APIRouter(prefix="/v1/sources", tags=["sources"])


class SourcePublicView(InofraModel):
    """Public source representation omitting ingest_secret_encrypted and binary snapshots."""

    id: UUID
    domain_id: UUID | None = None
    section_id: UUID | None = None
    owner_tenant_id: UUID | None = None
    name: str
    canonical_base_url: str
    domain: str
    surface_type: str = "web"
    site_dna: str = "UNKNOWN"
    bandit_alpha: float = 2.0
    bandit_beta: float = 2.0
    useful_events_count: int = 0
    noise_events_count: int = 0
    publish_hour_histogram: dict[str, int] = Field(default_factory=dict)
    tracking_mode: TrackingMode = TrackingMode.FEED_DISCOVERY
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO
    active_method: DetectionLayer = DetectionLayer.L6_HTML_DIFF
    method_config: dict[str, Any] = Field(default_factory=dict)
    discovered_methods_history: list[dict[str, Any]] = Field(default_factory=list)
    etag: str | None = None
    last_modified: str | None = None
    last_content_hash: str | None = None
    emit_recent_hours: int = 0
    websub_hub_url: str | None = None
    websub_lease_expires_at: datetime | None = None
    stream_cursor: str | None = None
    avg_update_cadence_sec: float | None = None
    cache_304_ratio: float = 0.0
    heat_score: float = 0.5
    poll_interval_sec: int = 300
    min_interval_sec: int = 60
    max_interval_sec: int = 3600
    next_poll_at: datetime | None = None
    status: SourceStatus = SourceStatus.PROBING
    consecutive_failures: int = 0
    baselined_at: datetime | None = None
    created_at: datetime


def _to_public_source(source: Source) -> SourcePublicView:
    data = source.model_dump()
    data.pop("ingest_secret_encrypted", None)
    data.pop("last_text_snapshot", None)
    data.pop("leased_until", None)
    return SourcePublicView.model_validate(data)


class ProbeSourceRequest(InofraModel):
    url: str = Field(min_length=1, max_length=2048)
    name: str | None = Field(default=None, max_length=256)
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO
    emit_recent_hours: int = Field(default=24, ge=0, le=720)


class ProbeSourceResponse(InofraModel):
    source: SourcePublicView
    job_id: UUID


class CreateSourceRequest(InofraModel):
    url: str = Field(min_length=1, max_length=2048)
    name: str = Field(min_length=1, max_length=256)
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO
    emit_recent_hours: int = Field(default=24, ge=0, le=720)
    l1_mode: Literal["NONE", "WEBHOOK", "WEBSUB", "STREAM"] = "NONE"


class CreateSourceResponse(InofraModel):
    source: SourcePublicView
    ingest_secret_once: str | None = None


class SourceListResponse(InofraModel):
    items: list[SourcePublicView]


class SourceDetailResponse(InofraModel):
    source: SourcePublicView


class ReprobeResponse(InofraModel):
    job_id: UUID
    source_id: UUID


class AdminUpdateSourceRequest(InofraModel):
    status: SourceStatus | None = None
    poll_interval_sec: int | None = Field(default=None, ge=10, le=86_400)
    emit_recent_hours: int | None = Field(default=None, ge=0, le=720)


class SourceBackfillRequest(InofraModel):
    emit_recent_hours: int = Field(default=24, ge=0, le=720)


@router.post("/probe", status_code=status.HTTP_202_ACCEPTED, response_model=ProbeSourceResponse)
async def probe_source(
    body: ProbeSourceRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> ProbeSourceResponse:
    await enforce_rate_limit(queue, bucket="source_probe", tenant_id=auth.tenant_id)

    try:
        await async_validate_safe_url(body.url.strip(), allowed_schemes=("http", "https"))
    except SSRFError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Target URL resolves to a disallowed or unreachable address",
        ) from exc

    try:
        canon_url = canonicalize_url(body.url)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid URL: {exc}",
        ) from exc

    dom = registrable_domain(canon_url)
    now = datetime.now(UTC)
    candidate = Source(
        id=uuid4(),
        name=(body.name.strip() if body.name and body.name.strip() else dom or canon_url),
        canonical_base_url=canon_url,
        domain=dom,
        tracking_mode_hint=body.tracking_mode_hint,
        emit_recent_hours=body.emit_recent_hours,
        status=SourceStatus.PROBING,
        created_at=now,
    )
    source, created = await storage.create_or_get_source(candidate)
    if (
        not created
        and source.owner_tenant_id is not None
        and source.owner_tenant_id != auth.tenant_id
        and auth.role != TenantRole.ADMIN
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Cannot probe another tenant's private source",
        )
    if not created:
        can_mutate = (
            auth.role == TenantRole.ADMIN or source.owner_tenant_id == auth.tenant_id
        )
        updates: dict[str, object] = {}
        if source.status == SourceStatus.DORMANT:
            updates["status"] = SourceStatus.PROBING
        if body.emit_recent_hours > 0 and can_mutate:
            updates.update(
                {
                    "emit_recent_hours": body.emit_recent_hours,
                    "baselined_at": None,
                    "etag": None,
                    "last_modified": None,
                    "next_poll_at": now,
                }
            )
        if updates:
            source = await storage.update_source(source.model_copy(update=updates))

    job = ProbeJobEvent(
        job_id=uuid4(),
        job_type="PROBE_SOURCE",
        source_id=source.id,
        domain_id=source.domain_id,
        target_url=source.canonical_base_url,
        tracking_mode_hint=body.tracking_mode_hint,
        requested_by_tenant_id=auth.tenant_id,
        created_at=now,
    )
    await queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))
    return ProbeSourceResponse(source=_to_public_source(source), job_id=job.job_id)


@router.post("", status_code=status.HTTP_201_CREATED, response_model=CreateSourceResponse)
async def create_source(
    body: CreateSourceRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> CreateSourceResponse:
    allowed_schemes = (
        ("ws", "wss", "http", "https") if body.l1_mode == "STREAM" else ("http", "https")
    )
    try:
        await async_validate_safe_url(body.url.strip(), allowed_schemes=allowed_schemes)
    except SSRFError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Target URL resolves to a disallowed or unreachable address",
        ) from exc

    try:
        canon_url = canonicalize_url(body.url)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Invalid URL: {exc}",
        ) from exc

    dom = registrable_domain(canon_url)
    name = body.name.strip() or dom or canon_url
    now = datetime.now(UTC)

    raw_secret_once: str | None = None
    if body.l1_mode == "WEBHOOK":
        raw_secret_once = secrets.token_urlsafe(32)
        candidate = Source(
            id=uuid4(),
            owner_tenant_id=auth.tenant_id,
            name=name,
            canonical_base_url=canon_url,
            domain=dom,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            tracking_mode_hint=body.tracking_mode_hint,
            active_method=DetectionLayer.L1_WEBHOOK,
            method_config={"l1_mode": "WEBHOOK"},
            emit_recent_hours=body.emit_recent_hours,
            ingest_secret_encrypted=storage.encrypt_secret(raw_secret_once),
            status=SourceStatus.HEALTHY,
            baselined_at=now,
            created_at=now,
        )
    elif body.l1_mode == "WEBSUB":
        raw_secret_once = secrets.token_urlsafe(32)
        candidate = Source(
            id=uuid4(),
            owner_tenant_id=auth.tenant_id,
            name=name,
            canonical_base_url=canon_url,
            domain=dom,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            tracking_mode_hint=body.tracking_mode_hint,
            active_method=DetectionLayer.L1_WEBSUB,
            method_config={"l1_mode": "WEBSUB"},
            emit_recent_hours=body.emit_recent_hours,
            ingest_secret_encrypted=storage.encrypt_secret(raw_secret_once),
            status=SourceStatus.HEALTHY,
            baselined_at=now,
            created_at=now,
        )
    elif body.l1_mode == "STREAM":
        scheme = urlsplit(canon_url).scheme.lower()
        stream_type = "websocket" if scheme in {"ws", "wss"} else "sse"
        candidate = Source(
            id=uuid4(),
            owner_tenant_id=auth.tenant_id,
            name=name,
            canonical_base_url=canon_url,
            domain=dom,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            tracking_mode_hint=body.tracking_mode_hint,
            active_method=DetectionLayer.L1_STREAM,
            method_config={
                "l1_mode": "STREAM",
                "stream_type": stream_type,
                "stream_url": canon_url,
            },
            emit_recent_hours=body.emit_recent_hours,
            status=SourceStatus.HEALTHY,
            baselined_at=now,
            created_at=now,
        )
    else:
        candidate = Source(
            id=uuid4(),
            name=name,
            canonical_base_url=canon_url,
            domain=dom,
            tracking_mode_hint=body.tracking_mode_hint,
            emit_recent_hours=body.emit_recent_hours,
            status=SourceStatus.PROBING,
            baselined_at=None,
            created_at=now,
        )

    source, created = await storage.create_or_get_source(candidate)
    if (
        not created
        and source.owner_tenant_id is not None
        and source.owner_tenant_id != auth.tenant_id
        and auth.role != TenantRole.ADMIN
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Source belongs to another tenant",
        )

    if body.l1_mode == "NONE" and (created or source.status == SourceStatus.PROBING):
        job = ProbeJobEvent(
            job_id=uuid4(),
            job_type="PROBE_SOURCE",
            source_id=source.id,
            domain_id=source.domain_id,
            target_url=source.canonical_base_url,
            tracking_mode_hint=body.tracking_mode_hint,
            requested_by_tenant_id=auth.tenant_id,
            created_at=now,
        )
        await queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))

    ingest_secret_once = raw_secret_once if created else None
    return CreateSourceResponse(
        source=_to_public_source(source),
        ingest_secret_once=ingest_secret_once,
    )


@router.get("", response_model=SourceListResponse)
async def list_sources(auth: AuthDep, storage: StorageDep) -> SourceListResponse:
    sources = await storage.list_sources_for_tenant(
        auth.tenant_id, is_admin=(auth.role == TenantRole.ADMIN)
    )
    return SourceListResponse(items=[_to_public_source(s) for s in sources])


@router.get("/{source_id}", response_model=SourceDetailResponse)
async def get_source(
    source_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
) -> SourceDetailResponse:
    source = await storage.get_source(source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")

    if auth.role != TenantRole.ADMIN:
        visible = await storage.list_sources_for_tenant(auth.tenant_id, is_admin=False)
        if not any(s.id == source_id for s in visible):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")

    return SourceDetailResponse(source=_to_public_source(source))


@router.post(
    "/{source_id}/reprobe",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=ReprobeResponse,
)
async def reprobe_source(
    source_id: UUID,
    admin: AdminDep,
    storage: StorageDep,
    queue: QueueDep,
) -> ReprobeResponse:
    source = await storage.get_source(source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")

    job = ProbeJobEvent(
        job_id=uuid4(),
        job_type="REPROBE_SOURCE",
        source_id=source.id,
        domain_id=source.domain_id,
        target_url=source.canonical_base_url,
        tracking_mode_hint=source.tracking_mode_hint,
        requested_by_tenant_id=admin.tenant_id,
        created_at=datetime.now(UTC),
    )
    await queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))
    return ReprobeResponse(job_id=job.job_id, source_id=source.id)


@router.patch("/{source_id}/admin", response_model=SourceDetailResponse)
async def admin_update_source(
    source_id: UUID,
    body: AdminUpdateSourceRequest,
    _admin: AdminDep,
    storage: StorageDep,
) -> SourceDetailResponse:
    source = await storage.get_source(source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")

    updates: dict[str, object] = {}
    if body.status is not None:
        updates["status"] = body.status
    if body.poll_interval_sec is not None:
        updates["poll_interval_sec"] = body.poll_interval_sec
    if body.emit_recent_hours is not None:
        updates["emit_recent_hours"] = body.emit_recent_hours

    if updates:
        source = await storage.update_source(source.model_copy(update=updates))
    return SourceDetailResponse(source=_to_public_source(source))


@router.post("/{source_id}/backfill", response_model=SourceDetailResponse)
async def backfill_source(
    source_id: UUID,
    body: SourceBackfillRequest,
    auth: AuthDep,
    storage: StorageDep,
) -> SourceDetailResponse:
    source = await storage.get_source(source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")

    if auth.role != TenantRole.ADMIN:
        visible = await storage.list_sources_for_tenant(auth.tenant_id, is_admin=False)
        if not any(s.id == source_id for s in visible):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")
        if source.owner_tenant_id != auth.tenant_id:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Admin privileges required to backfill a shared source",
            )

    updated = await storage.update_source(
        source.model_copy(
            update={
                "emit_recent_hours": body.emit_recent_hours,
                "baselined_at": None,
                "etag": None,
                "last_modified": None,
                "next_poll_at": datetime.now(UTC),
            }
        )
    )
    return SourceDetailResponse(source=_to_public_source(updated))


class SourceIntelligenceView(InofraModel):
    source_id: UUID
    site_dna: str
    bandit_alpha: float
    bandit_beta: float
    precision_estimate: float
    useful_events_count: int
    noise_events_count: int
    publish_hour_histogram: dict[str, int]


@router.get("/{source_id}/intelligence", response_model=SourceIntelligenceView)
async def get_source_intelligence(
    source_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
) -> SourceIntelligenceView:
    """Inspect a source's learned Site DNA, Bayesian bandit precision, and peak publish hours."""
    source = await storage.get_source(source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")
    if auth.role != TenantRole.ADMIN:
        visible = await storage.list_sources_for_tenant(auth.tenant_id, is_admin=False)
        if not any(s.id == source_id for s in visible):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")
    denom = max(1e-6, source.bandit_alpha + source.bandit_beta)
    return SourceIntelligenceView(
        source_id=source.id,
        site_dna=source.site_dna.value,
        bandit_alpha=source.bandit_alpha,
        bandit_beta=source.bandit_beta,
        precision_estimate=round(source.bandit_alpha / denom, 4),
        useful_events_count=source.useful_events_count,
        noise_events_count=source.noise_events_count,
        publish_hour_histogram=dict(source.publish_hour_histogram),
    )


@router.delete("/{source_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_source_route(
    source_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> Response:
    source = await storage.get_source(source_id)
    if source is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")
    if auth.role != TenantRole.ADMIN and source.owner_tenant_id != auth.tenant_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin or owner privileges required to delete this source",
        )
    await storage.delete_source(source_id)
    await queue.purge_stream(PROBE_JOBS_STREAM, source_id=source_id)
    await queue.purge_stream("inofra:raw_sightings", source_id=source_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)
