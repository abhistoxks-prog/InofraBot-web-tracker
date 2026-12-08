"""Source Pack CRUD & dynamic domain routing routes (/v1/packs/*)."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Response, status
from pydantic import Field

from api.auth import AuthDep
from api.deps import (
    PROBE_JOBS_STREAM,
    QueueDep,
    SectionRouterDep,
    StorageDep,
    invalidate_kw_scopes,
    invalidate_pack_rev_cache,
)
from core.models.domain import (
    AuthContext,
    InofraModel,
    MappingStatus,
    SourcePack,
    SourcePackItem,
    TenantRole,
)
from core.models.events import ProbeJobEvent
from core.ports.storage import StoragePort

router = APIRouter(prefix="/v1/packs", tags=["packs"])


class CreatePackRequest(InofraModel):
    name: str = Field(min_length=1, max_length=256)
    description: str = Field(default="", max_length=2000)
    is_global: bool = False
    source_ids: list[UUID] = Field(default_factory=list)
    domain_ids: list[UUID] = Field(default_factory=list)


class UpdatePackRequest(InofraModel):
    name: str | None = Field(default=None, min_length=1, max_length=256)
    description: str | None = Field(default=None, max_length=2000)
    source_ids: list[UUID] | None = None
    domain_ids: list[UUID] | None = None


class PackDetailResponse(InofraModel):
    pack: SourcePack
    items: list[SourcePackItem]


class PackListResponse(InofraModel):
    items: list[SourcePack]


async def _validate_pack_targets(
    *,
    source_ids: list[UUID],
    domain_ids: list[UUID],
    auth: AuthContext,
    storage: StoragePort,
) -> tuple[list[UUID], list[UUID]]:
    unique_sources = list(dict.fromkeys(source_ids))
    unique_domains = list(dict.fromkeys(domain_ids))

    for sid in unique_sources:
        src = await storage.get_source(sid)
        if src is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail=f"Source not found: {sid}"
            )
        if (
            src.owner_tenant_id is not None
            and src.owner_tenant_id != auth.tenant_id
            and auth.role != TenantRole.ADMIN
        ):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cannot include another tenant's private source in a pack",
            )

    for did in unique_domains:
        dom = await storage.get_domain(did)
        if dom is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail=f"Domain not found: {did}"
            )

    return unique_sources, unique_domains


@router.post("", status_code=status.HTTP_201_CREATED, response_model=PackDetailResponse)
async def create_pack(
    body: CreatePackRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> PackDetailResponse:
    if body.is_global and auth.role != TenantRole.ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can create global source packs",
        )

    name = body.name.strip()
    if not name:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Pack name must be non-empty",
        )

    source_ids, domain_ids = await _validate_pack_targets(
        source_ids=body.source_ids,
        domain_ids=body.domain_ids,
        auth=auth,
        storage=storage,
    )

    pack = SourcePack(
        id=uuid4(),
        name=name,
        description=body.description,
        is_global=body.is_global,
        tenant_id=None if body.is_global else auth.tenant_id,
        created_at=datetime.now(UTC),
    )
    saved_pack, items = await storage.create_pack(
        pack, source_ids=source_ids, domain_ids=domain_ids
    )
    await invalidate_pack_rev_cache(queue, items)
    return PackDetailResponse(pack=saved_pack, items=items)


@router.get("", response_model=PackListResponse)
async def list_packs(auth: AuthDep, storage: StorageDep) -> PackListResponse:
    items = await storage.list_packs(
        tenant_id=auth.tenant_id,
        is_admin=(auth.role == TenantRole.ADMIN),
    )
    return PackListResponse(items=items)


@router.get("/{pack_id}", response_model=PackDetailResponse)
async def get_pack(
    pack_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
) -> PackDetailResponse:
    pack = await storage.get_pack(pack_id)
    if pack is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")
    if (
        not pack.is_global
        and pack.tenant_id != auth.tenant_id
        and auth.role != TenantRole.ADMIN
    ):
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")
    items = await storage.list_pack_items(pack_id)
    return PackDetailResponse(pack=pack, items=items)


@router.patch("/{pack_id}", response_model=PackDetailResponse)
async def update_pack(
    pack_id: UUID,
    body: UpdatePackRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
    section_router: SectionRouterDep,
) -> PackDetailResponse:
    pack = await storage.get_pack(pack_id)
    if pack is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")

    if pack.is_global:
        if auth.role != TenantRole.ADMIN:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Only admins can modify global packs",
            )
    elif pack.tenant_id != auth.tenant_id and auth.role != TenantRole.ADMIN:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")

    old_items = await storage.list_pack_items(pack_id)
    old_domain_ids = {item.domain_id for item in old_items if item.domain_id is not None}

    if body.source_ids is not None or body.domain_ids is not None:
        resolved_sources = (
            body.source_ids
            if body.source_ids is not None
            else [item.source_id for item in old_items if item.source_id is not None]
        )
        resolved_domains = (
            body.domain_ids
            if body.domain_ids is not None
            else [item.domain_id for item in old_items if item.domain_id is not None]
        )
        source_ids, domain_ids = await _validate_pack_targets(
            source_ids=resolved_sources,
            domain_ids=resolved_domains,
            auth=auth,
            storage=storage,
        )
    else:
        source_ids, domain_ids = None, None

    updates: dict[str, object] = {}
    if body.name is not None:
        cleaned = body.name.strip()
        if not cleaned:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Pack name must be non-empty",
            )
        updates["name"] = cleaned
    if body.description is not None:
        updates["description"] = body.description

    updated_pack, new_items = await storage.update_pack(
        pack.model_copy(update=updates),
        source_ids=source_ids,
        domain_ids=domain_ids,
    )
    await invalidate_pack_rev_cache(queue, [*old_items, *new_items])

    new_domain_ids = [
        item.domain_id
        for item in new_items
        if item.domain_id is not None and item.domain_id not in old_domain_ids
    ]
    now = datetime.now(UTC)
    for did in dict.fromkeys(new_domain_ids):
        dom = await storage.get_domain(did)
        if dom is None:
            continue
        if dom.mapping_status == MappingStatus.MAPPED:
            topics = await storage.list_topics_subscribed_to_domain(did)
            for topic in topics:
                await section_router.route_and_activate_topic(topic, dom)
        elif dom.mapping_status in {MappingStatus.UNMAPPED, MappingStatus.FAILED}:
            job = ProbeJobEvent(
                job_id=uuid4(),
                job_type="MAP_DOMAIN",
                domain_id=dom.id,
                target_url=f"https://{dom.root_domain}/",
                requested_by_tenant_id=auth.tenant_id,
                created_at=now,
            )
            await queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))

    await invalidate_kw_scopes(queue, [f"pack:{pack_id}"])
    return PackDetailResponse(pack=updated_pack, items=new_items)


@router.delete("/{pack_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_pack(
    pack_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> Response:
    pack = await storage.get_pack(pack_id)
    if pack is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")

    if pack.is_global:
        if auth.role != TenantRole.ADMIN:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Only admins can delete global packs",
            )
    elif pack.tenant_id != auth.tenant_id and auth.role != TenantRole.ADMIN:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")

    old_items = await storage.list_pack_items(pack_id)
    await storage.delete_pack(pack_id)
    await invalidate_pack_rev_cache(queue, old_items)
    for item in old_items:
        if item.source_id is not None:
            await storage.deactivate_unused_surface(item.source_id)
    await invalidate_kw_scopes(queue, [f"pack:{pack_id}"])
    return Response(status_code=status.HTTP_204_NO_CONTENT)
