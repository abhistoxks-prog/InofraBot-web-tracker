"""Domain radar, section map, and admin scope routes (/v1/domains/*)."""

from __future__ import annotations

import ipaddress
from datetime import UTC, datetime
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, status
from fastapi.responses import JSONResponse
from pydantic import Field

from api.auth import AdminDep, AuthDep
from api.deps import PROBE_JOBS_STREAM, QueueDep, StorageDep, enforce_rate_limit
from core.models.domain import (
    Domain,
    DomainScope,
    DomainSection,
    InofraModel,
    MappingStatus,
    RobotsPolicy,
    SourceStatus,
    TenantRole,
)
from core.models.events import ProbeJobEvent
from core.normalization.url import registrable_domain
from integrations.http.ssrf import SSRFError, validate_safe_ip

router = APIRouter(prefix="/v1/domains", tags=["domains"])


class MapDomainRequest(InofraModel):
    root_domain: str = Field(min_length=1, max_length=512)
    emit_recent_hours: int = Field(default=24, ge=0, le=720)


class DomainMapResponse(InofraModel):
    domain: Domain
    queued: bool


class DomainListResponse(InofraModel):
    items: list[Domain]


class DomainSectionMapItem(InofraModel):
    section: DomainSection
    topic_count: int


class DomainMapDetailResponse(InofraModel):
    domain: Domain
    sections: list[DomainSectionMapItem]


class UpdateDomainScopeRequest(InofraModel):
    scope: DomainScope | None = None
    max_depth: int | None = Field(default=None, ge=1, le=20)
    max_pages: int | None = Field(default=None, ge=1, le=50_000)
    robots_policy: RobotsPolicy | None = None
    emit_recent_hours: int | None = Field(default=None, ge=0, le=720)


class DomainBackfillRequest(InofraModel):
    emit_recent_hours: int = Field(default=24, ge=0, le=720)


class DomainBackfillResponse(InofraModel):
    domain: Domain
    affected_source_ids: list[UUID]


class DomainResponse(InofraModel):
    domain: Domain


def _normalize_and_validate_domain(raw_domain: str) -> str:
    cleaned = raw_domain.strip()
    if not cleaned or any(ch.isspace() for ch in cleaned):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="root_domain must be a valid domain name",
        )
    normalized = registrable_domain(cleaned)
    if not normalized or "." not in normalized:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="root_domain must be a valid registrable domain",
        )
    try:
        ipaddress.ip_address(normalized)
    except ValueError:
        return normalized

    try:
        validate_safe_ip(normalized)
    except SSRFError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"Disallowed IP target for domain mapping: {exc}",
        ) from exc
    return normalized


@router.post("/map", response_model=DomainMapResponse)
async def map_domain(
    body: MapDomainRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> DomainMapResponse | JSONResponse:
    await enforce_rate_limit(queue, bucket="domain_map", tenant_id=auth.tenant_id)
    normalized = _normalize_and_validate_domain(body.root_domain)
    domain, created = await storage.get_or_create_domain(normalized)
    if (
        (created or auth.role == TenantRole.ADMIN)
        and domain.emit_recent_hours != body.emit_recent_hours
    ):
        domain = await storage.update_domain(
            domain.model_copy(update={"emit_recent_hours": body.emit_recent_hours})
        )

    if domain.mapping_status not in {MappingStatus.MAPPING, MappingStatus.MAPPED}:
        job = ProbeJobEvent(
            job_id=uuid4(),
            job_type="MAP_DOMAIN",
            domain_id=domain.id,
            target_url=f"https://{domain.root_domain}/",
            requested_by_tenant_id=auth.tenant_id,
            created_at=datetime.now(UTC),
        )
        await queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))
        payload = DomainMapResponse(domain=domain, queued=True)
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED, content=payload.model_dump(mode="json")
        )

    return DomainMapResponse(domain=domain, queued=False)


@router.get("", response_model=DomainListResponse)
async def list_domains(auth: AuthDep, storage: StorageDep) -> DomainListResponse:
    is_admin = auth.role == TenantRole.ADMIN
    domains = await storage.list_domains_for_tenant(auth.tenant_id, is_admin=is_admin)
    return DomainListResponse(items=domains)


@router.get("/{domain_id}/map", response_model=DomainMapDetailResponse)
async def get_domain_map(
    domain_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
) -> DomainMapDetailResponse:
    domain = await storage.get_domain(domain_id)
    if domain is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Domain not found")

    is_admin = auth.role == TenantRole.ADMIN
    if not is_admin:
        visible = await storage.list_domains_for_tenant(auth.tenant_id, is_admin=False)
        if not any(d.id == domain_id for d in visible):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Domain not found")

    sections_with_counts = await storage.list_domain_sections(
        domain_id,
        tenant_id=auth.tenant_id,
        is_admin=is_admin,
    )
    items = [
        DomainSectionMapItem(section=section, topic_count=count)
        for section, count in sections_with_counts
    ]
    return DomainMapDetailResponse(domain=domain, sections=items)


@router.patch("/{domain_id}/scope", response_model=DomainResponse)
async def update_domain_scope(
    domain_id: UUID,
    body: UpdateDomainScopeRequest,
    _admin: AdminDep,
    storage: StorageDep,
) -> DomainResponse:
    domain = await storage.get_domain(domain_id)
    if domain is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Domain not found")

    updates: dict[str, object] = {}
    if body.scope is not None:
        updates["scope"] = body.scope
    if body.max_depth is not None:
        updates["max_depth"] = body.max_depth
    if body.max_pages is not None:
        updates["max_pages"] = body.max_pages
    if body.robots_policy is not None:
        updates["robots_policy"] = body.robots_policy
    if body.emit_recent_hours is not None:
        updates["emit_recent_hours"] = body.emit_recent_hours

    if updates:
        domain = await storage.update_domain(domain.model_copy(update=updates))
    return DomainResponse(domain=domain)


@router.post("/{domain_id}/backfill", response_model=DomainBackfillResponse)
async def backfill_domain(
    domain_id: UUID,
    body: DomainBackfillRequest,
    admin: AdminDep,
    storage: StorageDep,
) -> DomainBackfillResponse:
    domain = await storage.get_domain(domain_id)
    if domain is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Domain not found")

    if domain.emit_recent_hours != body.emit_recent_hours:
        domain = await storage.update_domain(
            domain.model_copy(update={"emit_recent_hours": body.emit_recent_hours})
        )

    now = datetime.now(UTC)
    all_sources = await storage.list_sources_for_tenant(admin.tenant_id, is_admin=True)
    affected: list[UUID] = []
    for src in all_sources:
        if src.domain_id != domain_id or src.status == SourceStatus.DORMANT:
            continue
        await storage.update_source(
            src.model_copy(
                update={
                    "emit_recent_hours": body.emit_recent_hours,
                    "baselined_at": None,
                    "etag": None,
                    "last_modified": None,
                    "next_poll_at": now,
                }
            )
        )
        affected.append(src.id)

    return DomainBackfillResponse(domain=domain, affected_source_ids=affected)
