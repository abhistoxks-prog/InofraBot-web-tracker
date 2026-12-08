"""Idempotent startup admin tenant & API key bootstrap."""

from __future__ import annotations

from sqlalchemy.exc import IntegrityError

from api.auth import hash_api_key
from core.config import Settings
from core.models.domain import ApiKey, TenantRole
from core.ports.storage import StoragePort
from core.telemetry import get_logger

logger = get_logger(__name__)


async def bootstrap_admin_if_configured(
    storage: StoragePort,
    settings: Settings,
) -> ApiKey | None:
    """Idempotently seed an initial admin Tenant + hashed ApiKey from BOOTSTRAP_ADMIN_API_KEY."""
    raw_key = settings.BOOTSTRAP_ADMIN_API_KEY.strip()
    if not raw_key:
        return None

    key_hash = hash_api_key(raw_key)
    existing = await storage.get_api_key_by_hash(key_hash)
    if existing is not None:
        return existing

    try:
        tenant, api_key = await storage.create_tenant_with_key(
            name="bootstrap-admin",
            role=TenantRole.ADMIN,
            key_hash=key_hash,
            llm_daily_quota=1000,
            key_name="bootstrap-admin",
        )
        logger.info("bootstrap_admin_created", tenant_id=str(tenant.id))
        return api_key
    except IntegrityError:
        # Concurrent startup race on unique key_hash: re-fetch the winning row.
        return await storage.get_api_key_by_hash(key_hash)
