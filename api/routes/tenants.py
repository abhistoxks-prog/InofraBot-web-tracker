"""Platform-admin tenant onboarding and API key lifecycle routes (/v1/admin/tenants, /keys).

Before this router existed, onboarding a second customer or rotating a leaked key required
hand-written SQL against the ``tenants`` / ``api_keys`` tables. Raw keys are returned exactly
once at creation time; only their SHA-256 hash is ever stored.
"""

from __future__ import annotations

import secrets
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, HTTPException, status
from pydantic import Field

from api.auth import AdminDep, hash_api_key
from api.deps import StorageDep
from core.models.domain import ApiKey, InofraModel, Tenant, TenantRole
from core.ports.storage import LastAdminKeyError
from core.telemetry import get_logger

router = APIRouter(prefix="/v1/admin", tags=["admin-tenants"])
logger = get_logger(__name__)

# Recognizable prefix lets secret scanners (GitHub, GitGuardian, trufflehog) flag leaked keys.
API_KEY_PREFIX = "inofra_"


def generate_api_key() -> str:
    """Return a new high-entropy (256-bit) raw API key."""
    return f"{API_KEY_PREFIX}{secrets.token_urlsafe(32)}"


class ApiKeyView(InofraModel):
    """Key metadata safe to return to clients (never includes ``key_hash``)."""

    id: UUID
    tenant_id: UUID
    name: str
    role: TenantRole
    created_at: datetime
    revoked_at: datetime | None = None


def _to_key_view(key: ApiKey) -> ApiKeyView:
    return ApiKeyView(
        id=key.id,
        tenant_id=key.tenant_id,
        name=key.name,
        role=key.role,
        created_at=key.created_at,
        revoked_at=key.revoked_at,
    )


class CreateTenantRequest(InofraModel):
    name: str = Field(min_length=1, max_length=160)
    role: TenantRole = TenantRole.TENANT
    llm_daily_quota: int = Field(default=100, ge=0, le=1_000_000)
    key_name: str = Field(default="default", min_length=1, max_length=120)


class CreateTenantResponse(InofraModel):
    tenant: Tenant
    api_key: ApiKeyView
    api_key_once: str


class TenantListResponse(InofraModel):
    items: list[Tenant]


class CreateApiKeyRequest(InofraModel):
    name: str = Field(min_length=1, max_length=120)


class CreateApiKeyResponse(InofraModel):
    api_key: ApiKeyView
    api_key_once: str


class ApiKeyListResponse(InofraModel):
    items: list[ApiKeyView]


class RevokeApiKeyResponse(InofraModel):
    api_key: ApiKeyView


@router.post(
    "/tenants", status_code=status.HTTP_201_CREATED, response_model=CreateTenantResponse
)
async def create_tenant(
    body: CreateTenantRequest, admin: AdminDep, storage: StorageDep
) -> CreateTenantResponse:
    raw_key = generate_api_key()
    tenant, api_key = await storage.create_tenant_with_key(
        name=body.name.strip(),
        role=body.role,
        key_hash=hash_api_key(raw_key),
        llm_daily_quota=body.llm_daily_quota,
        key_name=body.key_name.strip(),
    )
    logger.info(
        "admin_tenant_created",
        actor_tenant_id=str(admin.tenant_id),
        tenant_id=str(tenant.id),
        role=tenant.role.value,
    )
    return CreateTenantResponse(
        tenant=tenant, api_key=_to_key_view(api_key), api_key_once=raw_key
    )


@router.get("/tenants", response_model=TenantListResponse)
async def list_tenants(_admin: AdminDep, storage: StorageDep) -> TenantListResponse:
    return TenantListResponse(items=await storage.list_tenants())


@router.post(
    "/tenants/{tenant_id}/keys",
    status_code=status.HTTP_201_CREATED,
    response_model=CreateApiKeyResponse,
)
async def create_tenant_api_key(
    tenant_id: UUID, body: CreateApiKeyRequest, admin: AdminDep, storage: StorageDep
) -> CreateApiKeyResponse:
    """Issue an additional key (step 1 of zero-downtime rotation: issue new, then revoke old)."""
    tenant = await storage.get_tenant(tenant_id)
    if tenant is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found")
    raw_key = generate_api_key()
    api_key = await storage.create_api_key(
        tenant_id=tenant.id,
        name=body.name.strip(),
        role=tenant.role,
        key_hash=hash_api_key(raw_key),
    )
    logger.info(
        "admin_api_key_created",
        actor_tenant_id=str(admin.tenant_id),
        tenant_id=str(tenant.id),
        key_id=str(api_key.id),
    )
    return CreateApiKeyResponse(api_key=_to_key_view(api_key), api_key_once=raw_key)


@router.get("/tenants/{tenant_id}/keys", response_model=ApiKeyListResponse)
async def list_tenant_api_keys(
    tenant_id: UUID, _admin: AdminDep, storage: StorageDep
) -> ApiKeyListResponse:
    if await storage.get_tenant(tenant_id) is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Tenant not found")
    keys = await storage.list_api_keys(tenant_id)
    return ApiKeyListResponse(items=[_to_key_view(k) for k in keys])


@router.post("/keys/{key_id}/revoke", response_model=RevokeApiKeyResponse)
async def revoke_api_key(
    key_id: UUID, admin: AdminDep, storage: StorageDep
) -> RevokeApiKeyResponse:
    try:
        revoked = await storage.revoke_api_key(key_id)
    except LastAdminKeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Refusing to revoke the last active admin API key (would lock out the platform)",
        ) from exc
    if revoked is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="API key not found")
    logger.info(
        "admin_api_key_revoked",
        actor_tenant_id=str(admin.tenant_id),
        tenant_id=str(revoked.tenant_id),
        key_id=str(revoked.id),
    )
    return RevokeApiKeyResponse(api_key=_to_key_view(revoked))
