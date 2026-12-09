"""Unified tracking intake (/v1/track) and Manager Agent audit/report routes (/v1/manager/*)."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Annotated
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException, status
from pydantic import Field

from api.auth import AdminDep, AuthDep
from api.deps import (
    PROBE_JOBS_STREAM,
    EmbedderDep,
    QueueDep,
    SectionRouterDep,
    StorageDep,
    VectorStoreDep,
    enforce_rate_limit,
    invalidate_kw_scopes,
    scope_keys_from_links,
    sync_topic_vector,
)
from api.routes.sources import SourcePublicView, _to_public_source
from core.manager import (
    MANAGER_STATUS_CACHE_KEY,
    DailyDigestReport,
    ManagerAuditSnapshot,
    SystemAuditor,
    TrackingModeOverride,
    TrackingPlan,
    plan_tracking,
)
from core.models.domain import (
    Domain,
    InofraModel,
    MappingStatus,
    Source,
    SourceStatus,
    TenantRole,
    Topic,
    TopicSensitivity,
    TopicSourceLink,
    TopicStatus,
    TrackingModeHint,
)
from core.models.events import ProbeJobEvent
from integrations.http.ssrf import SSRFError, async_validate_safe_url

router = APIRouter(prefix="/v1", tags=["manager"])


class UnifiedTrackRequest(InofraModel):
    prompt: str = Field(min_length=1, max_length=2000)
    target: str = Field(min_length=1, max_length=2048)
    lookback_hours: int = Field(default=24, ge=0, le=720)
    mode: TrackingModeOverride = "AUTO"
    name: str | None = Field(default=None, max_length=160)
    keywords: list[str] = Field(default_factory=list)
    negative_keywords: list[str] = Field(default_factory=list)
    sensitivity: TopicSensitivity = TopicSensitivity.BALANCED
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO


class UnifiedTrackResponse(InofraModel):
    plan: TrackingPlan
    topic: Topic
    source: SourcePublicView | None = None
    domain: Domain | None = None
    activated_section_ids: list[str] = Field(default_factory=list)


class RunAuditRequest(InofraModel):
    auto_heal: bool = True


@router.post("/track", status_code=status.HTTP_201_CREATED, response_model=UnifiedTrackResponse)
async def unified_track(
    body: UnifiedTrackRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
    vector_store: VectorStoreDep,
    embedder: EmbedderDep,
    section_router: SectionRouterDep,
) -> UnifiedTrackResponse:
    """Single-call intelligent tracking intake: plan -> validate -> create -> subscribe."""
    await enforce_rate_limit(queue, bucket="unified_track", tenant_id=auth.tenant_id, limit=30)

    try:
        plan = plan_tracking(
            body.prompt,
            body.target,
            mode_override=body.mode,
            custom_name=body.name,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc

    # Fail-closed SSRF validation BEFORE creating any DB records
    try:
        await async_validate_safe_url(plan.normalized_target, allowed_schemes=("http", "https"))
    except SSRFError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Target URL resolves to a disallowed or unreachable address",
        ) from exc

    now = datetime.now(UTC)
    topic = await storage.create_topic(
        Topic(
            id=uuid4(),
            tenant_id=auth.tenant_id,
            name=plan.derived_name,
            prompt=body.prompt.strip(),
            keywords=[k.strip() for k in body.keywords if k and k.strip()],
            negative_keywords=[k.strip() for k in body.negative_keywords if k and k.strip()],
            sensitivity=body.sensitivity,
            status=TopicStatus.ACTIVE,
            created_at=now,
        )
    )

    public_source: SourcePublicView | None = None
    domain_out: Domain | None = None
    activated_section_ids: list[str] = []

    if plan.strategy == "DIRECT_URL":
        candidate = Source(
            id=uuid4(),
            name=plan.root_domain or plan.normalized_target,
            canonical_base_url=plan.normalized_target,
            domain=plan.root_domain,
            tracking_mode_hint=body.tracking_mode_hint,
            emit_recent_hours=body.lookback_hours,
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
            await storage.delete_topic(topic.id)
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cannot subscribe to another tenant's private source",
            )
        if not created:
            can_mutate = (
                auth.role == TenantRole.ADMIN or source.owner_tenant_id == auth.tenant_id
            )
            updates: dict[str, object] = {}
            if source.status == SourceStatus.DORMANT:
                updates["status"] = SourceStatus.PROBING
            if body.lookback_hours > 0 and can_mutate:
                updates.update(
                    {
                        "emit_recent_hours": body.lookback_hours,
                        "baselined_at": None,
                        "etag": None,
                        "last_modified": None,
                        "next_poll_at": now,
                    }
                )
            if updates:
                source = await storage.update_source(source.model_copy(update=updates))

        await storage.ensure_topic_source_link(
            TopicSourceLink(
                id=uuid4(),
                topic_id=topic.id,
                source_id=source.id,
                created_at=now,
            )
        )
        if created or source.status == SourceStatus.PROBING:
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
        public_source = _to_public_source(source)
    else:
        domain, created = await storage.get_or_create_domain(plan.root_domain)
        if created or (
            auth.role == TenantRole.ADMIN and domain.emit_recent_hours != body.lookback_hours
        ):
            domain = await storage.update_domain(
                domain.model_copy(update={"emit_recent_hours": body.lookback_hours})
            )
        await storage.ensure_topic_source_link(
            TopicSourceLink(
                id=uuid4(),
                topic_id=topic.id,
                domain_id=domain.id,
                created_at=now,
            )
        )
        if domain.mapping_status in {MappingStatus.UNMAPPED, MappingStatus.FAILED}:
            map_job = ProbeJobEvent(
                job_id=uuid4(),
                job_type="MAP_DOMAIN",
                domain_id=domain.id,
                target_url=f"https://{domain.root_domain}/",
                requested_by_tenant_id=auth.tenant_id,
                created_at=now,
            )
            await queue.publish(PROBE_JOBS_STREAM, map_job.model_dump(mode="json"))
        elif domain.mapping_status == MappingStatus.MAPPED:
            routed = await section_router.route_and_activate_topic(topic, domain)
            activated_section_ids = [str(sec.id) for sec in routed]
        domain_out = domain

    all_links = await sync_topic_vector(
        topic,
        storage=storage,
        vector_store=vector_store,
        embedder=embedder,
    )
    await invalidate_kw_scopes(queue, scope_keys_from_links(all_links))

    return UnifiedTrackResponse(
        plan=plan,
        topic=topic,
        source=public_source,
        domain=domain_out,
        activated_section_ids=activated_section_ids,
    )


@router.get("/manager/status", response_model=ManagerAuditSnapshot)
async def get_manager_status(
    _admin: AdminDep,
    storage: StorageDep,
    queue: QueueDep,
) -> ManagerAuditSnapshot:
    cached = await queue.cache_get(MANAGER_STATUS_CACHE_KEY)
    if cached is not None:
        try:
            return ManagerAuditSnapshot.model_validate_json(cached)
        except Exception:  # noqa: BLE001
            pass
    auditor = SystemAuditor(storage=storage, queue=queue)
    return await auditor.run_audit(auto_heal=False)


@router.post("/manager/audit", response_model=ManagerAuditSnapshot)
async def trigger_manager_audit(
    _admin: AdminDep,
    storage: StorageDep,
    queue: QueueDep,
    body: Annotated[RunAuditRequest | None, Body()] = None,
) -> ManagerAuditSnapshot:
    req = body or RunAuditRequest()
    auditor = SystemAuditor(storage=storage, queue=queue)
    return await auditor.run_audit(auto_heal=req.auto_heal)


@router.get("/manager/report", response_model=DailyDigestReport)
async def get_manager_daily_report(
    admin: AdminDep,
    storage: StorageDep,
    queue: QueueDep,
) -> DailyDigestReport:
    auditor = SystemAuditor(storage=storage, queue=queue)
    return await auditor.build_daily_report(tenant_id=admin.tenant_id)
