"""Tenant and API key repository mixin."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import ApiKey, Tenant, TenantRole
from core.ports.storage import LastAdminKeyError
from integrations.storage.models import ApiKeyRow, TenantRow
from integrations.storage.repos.mappers import _row_to_api_key, _row_to_tenant


class TenantRepoMixin:
    """Repository methods for tenants and API keys."""

    _session_factory: async_sessionmaker[AsyncSession]

    async def ping(self) -> None:
        async with self._session_factory() as session:
            await session.execute(text("SELECT 1"))

    async def list_tenants(self, *, limit: int = 500) -> list[Tenant]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(TenantRow).order_by(TenantRow.created_at.desc()).limit(limit)
                )
            ).all()
            return [_row_to_tenant(r) for r in rows]

    async def create_api_key(
        self, *, tenant_id: UUID, name: str, role: TenantRole, key_hash: str
    ) -> ApiKey:
        row = ApiKeyRow(
            id=uuid4(),
            tenant_id=tenant_id,
            name=name,
            key_hash=key_hash,
            role=role.value,
            created_at=datetime.now(UTC),
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_api_key(row)

    async def list_api_keys(self, tenant_id: UUID) -> list[ApiKey]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(ApiKeyRow)
                    .where(ApiKeyRow.tenant_id == tenant_id)
                    .order_by(ApiKeyRow.created_at.desc())
                )
            ).all()
            return [_row_to_api_key(r) for r in rows]

    async def revoke_api_key(self, key_id: UUID) -> ApiKey | None:
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(ApiKeyRow, key_id, with_for_update=True)
                if row is None:
                    return None
                if row.revoked_at is not None:
                    return _row_to_api_key(row)
                if row.role == TenantRole.ADMIN.value:
                    # Lock every active admin key so two concurrent revokes cannot both pass.
                    active_admin_ids = (
                        await session.scalars(
                            select(ApiKeyRow.id)
                            .where(
                                ApiKeyRow.role == TenantRole.ADMIN.value,
                                ApiKeyRow.revoked_at.is_(None),
                            )
                            .with_for_update()
                        )
                    ).all()
                    if len(active_admin_ids) <= 1:
                        raise LastAdminKeyError("Cannot revoke the last active admin API key")
                row.revoked_at = datetime.now(UTC)
            return _row_to_api_key(row)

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
