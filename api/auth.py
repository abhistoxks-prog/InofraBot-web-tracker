"""Authentication and role enforcement for standalone Bearer and gateway HMAC modes."""

from __future__ import annotations

import hashlib
import hmac
import time
from typing import Annotated
from uuid import UUID

from fastapi import Depends, Header, HTTPException, status

from api.deps import SettingsDep, StorageDep
from core.models.domain import AuthContext, TenantRole

_GATEWAY_MAX_SKEW_SECONDS = 300


def _extract_bearer_token(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.strip().partition(" ")
    if scheme.lower() != "bearer":
        return None
    cleaned = token.strip()
    return cleaned or None


def hash_api_key(raw_key: str) -> str:
    """Compute canonical SHA-256 hex digest for API key storage & lookup."""
    return hashlib.sha256(raw_key.encode()).hexdigest()


async def get_auth_context(
    settings: SettingsDep,
    storage: StorageDep,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    x_tenant_id: Annotated[str | None, Header(alias="X-Tenant-Id")] = None,
    x_tenant_role: Annotated[str | None, Header(alias="X-Tenant-Role")] = None,
    x_gateway_timestamp: Annotated[str | None, Header(alias="X-Gateway-Timestamp")] = None,
    x_gateway_signature: Annotated[str | None, Header(alias="X-Gateway-Signature")] = None,
) -> AuthContext:
    """Authenticate caller strictly according to ``Settings.AUTH_MODE``."""
    if settings.AUTH_MODE == "standalone":
        # Strictly ignore X-Tenant-Id / X-Tenant-Role / X-Gateway-* headers.
        _ = (x_tenant_id, x_tenant_role, x_gateway_timestamp, x_gateway_signature)
        raw_key = _extract_bearer_token(authorization)
        if not raw_key:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing Bearer API key",
            )
        api_key = await storage.get_api_key_by_hash(hash_api_key(raw_key))
        if api_key is None or api_key.revoked_at is not None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or revoked API key",
            )
        tenant = await storage.get_tenant(api_key.tenant_id)
        if tenant is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Tenant not found for API key",
            )
        return AuthContext(
            tenant_id=tenant.id,
            role=api_key.role,
            llm_daily_quota=tenant.llm_daily_quota,
            auth_method="standalone_key",
        )

    # AUTH_MODE == "gateway"
    if not (x_tenant_id and x_tenant_role and x_gateway_timestamp and x_gateway_signature):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing gateway authentication headers",
        )

    raw_tenant_id = x_tenant_id.strip()
    try:
        tenant_uuid = UUID(raw_tenant_id)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid X-Tenant-Id header",
        ) from exc

    raw_role = x_tenant_role.strip()
    try:
        role = TenantRole(raw_role)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid X-Tenant-Role header",
        ) from exc

    try:
        ts = int(x_gateway_timestamp.strip())
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid X-Gateway-Timestamp header",
        ) from exc

    now_epoch = int(time.time())
    if abs(now_epoch - ts) > _GATEWAY_MAX_SKEW_SECONDS:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Gateway timestamp outside allowed skew window",
        )

    signed_payload = f"{ts}.{raw_tenant_id}.{raw_role}".encode()
    expected_sig = hmac.new(
        settings.GATEWAY_SHARED_SECRET.encode(),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()
    provided_sig = x_gateway_signature.strip()
    if not hmac.compare_digest(provided_sig, expected_sig):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid gateway HMAC signature",
        )

    tenant = await storage.get_tenant(tenant_uuid)
    return AuthContext(
        tenant_id=tenant_uuid,
        role=role,
        llm_daily_quota=tenant.llm_daily_quota if tenant is not None else 100,
        auth_method="gateway_hmac",
    )


AuthDep = Annotated[AuthContext, Depends(get_auth_context)]


async def require_admin(auth: AuthDep) -> AuthContext:
    """Ensure the authenticated caller has the ``admin`` role."""
    if auth.role != TenantRole.ADMIN:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Admin role required",
        )
    return auth


AdminDep = Annotated[AuthContext, Depends(require_admin)]


def verify_metrics_bearer(
    settings: SettingsDep,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    """Protect ``GET /metrics`` when ``METRICS_BEARER_TOKEN`` is configured."""
    expected = settings.METRICS_BEARER_TOKEN.strip()
    if not expected:
        return
    token = _extract_bearer_token(authorization)
    if not token or not hmac.compare_digest(token, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing metrics bearer token",
        )
