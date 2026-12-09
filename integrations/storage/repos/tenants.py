"""Tenant and API key repository mixin."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import ApiKey, Tenant, TenantRole
from integrations.storage.models import ApiKeyRow, TenantRow
from integrations.storage.repos.mappers import _row_to_api_key, _row_to_tenant


class TenantRepoMixin:
    """Repository methods for tenants and API keys."""

    _session_factory: async_sessionmaker[AsyncSession]

    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None:
        async with self._session_factory() as session:
            row = await session.scalar(select(ApiKeyRow).where(ApiKeyRow.key_hash == key_hash))
            return _row_to_api_key(row) if row is not None else None

    async def get_tenant(self, tenant_id: UUID) -> Tenant | None:
        async with self._session_factory() as session:
            row = await session.get(TenantRow, tenant_id)
            return _row_to_tenant(row) if row is not None else None

    async def create_tenant_with_key(
        self,
        *,
        name: str,
        role: TenantRole,
        key_hash: str,
        llm_daily_quota: int = 100,
        key_name: str = "default",
    ) -> tuple[Tenant, ApiKey]:
        now = datetime.now(UTC)
        tenant_row = TenantRow(
            id=uuid4(),
            name=name,
            role=role.value,
            llm_daily_quota=llm_daily_quota,
            created_at=now,
        )
        key_row = ApiKeyRow(
            id=uuid4(),
            tenant_id=tenant_row.id,
            name=key_name,
            key_hash=key_hash,
            role=role.value,
            created_at=now,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(tenant_row)
                await session.flush()
                session.add(key_row)
        return _row_to_tenant(tenant_row), _row_to_api_key(key_row)
