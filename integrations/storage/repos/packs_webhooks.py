"""Source packs, webhook subscriptions, and WebSub pending intents repository mixin."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import delete, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.models.domain import (
    SourcePack,
    SourcePackItem,
    StoryEventType,
    WebhookStatus,
    WebhookSubscription,
    WebSubPendingIntent,
)
from integrations.storage.models import (
    SourcePackItemRow,
    SourcePackRow,
    WebhookSubscriptionRow,
    WebSubPendingIntentRow,
)
from integrations.storage.repos.mappers import (
    _row_to_pack,
    _row_to_pack_item,
    _row_to_webhook,
    _row_to_websub_intent,
)


class PacksWebhooksRepoMixin:
    """Repository methods for source packs, webhooks, and WebSub intents."""

    _session_factory: async_sessionmaker[AsyncSession]

    # -----------------------------------------------------------------------
    # Packs
    # -----------------------------------------------------------------------

    async def create_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]:
        now = datetime.now(UTC)
        pack_row = SourcePackRow(
            id=pack.id,
            name=pack.name,
            description=pack.description,
            is_global=pack.is_global,
            tenant_id=pack.tenant_id,
            created_at=pack.created_at,
        )
        item_rows = [
            SourcePackItemRow(id=uuid4(), pack_id=pack.id, source_id=sid, created_at=now)
            for sid in (source_ids or [])
        ] + [
            SourcePackItemRow(id=uuid4(), pack_id=pack.id, domain_id=did, created_at=now)
            for did in (domain_ids or [])
        ]
        async with self._session_factory() as session:
            async with session.begin():
                session.add(pack_row)
                await session.flush()
                for item in item_rows:
                    session.add(item)
        return _row_to_pack(pack_row), [_row_to_pack_item(it) for it in item_rows]

    async def get_pack(self, pack_id: UUID) -> SourcePack | None:
        async with self._session_factory() as session:
            row = await session.get(SourcePackRow, pack_id)
            return _row_to_pack(row) if row is not None else None

    async def list_packs(
        self, *, tenant_id: UUID | None, is_admin: bool = False, limit: int = 500
    ) -> list[SourcePack]:
        async with self._session_factory() as session:
            stmt = select(SourcePackRow)
            if not is_admin:
                if tenant_id is None:
                    stmt = stmt.where(SourcePackRow.is_global.is_(True))
                else:
                    stmt = stmt.where(
                        or_(SourcePackRow.is_global.is_(True), SourcePackRow.tenant_id == tenant_id)
                    )
            rows = (
                await session.scalars(stmt.order_by(SourcePackRow.created_at.desc()).limit(limit))
            ).all()
            return [_row_to_pack(r) for r in rows]

    async def update_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]:
        now = datetime.now(UTC)
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.get(SourcePackRow, pack.id)
                if row is None:
                    raise KeyError(f"SourcePack not found: {pack.id}")
                row.name = pack.name
                row.description = pack.description
                row.is_global = pack.is_global
                row.tenant_id = pack.tenant_id

                if source_ids is not None or domain_ids is not None:
                    await session.execute(
                        delete(SourcePackItemRow).where(SourcePackItemRow.pack_id == pack.id)
                    )
                    for sid in source_ids or []:
                        session.add(
                            SourcePackItemRow(
                                id=uuid4(), pack_id=pack.id, source_id=sid, created_at=now
                            )
                        )
                    for did in domain_ids or []:
                        session.add(
                            SourcePackItemRow(
                                id=uuid4(), pack_id=pack.id, domain_id=did, created_at=now
                            )
                        )

            items = (
                await session.scalars(
                    select(SourcePackItemRow).where(SourcePackItemRow.pack_id == pack.id)
                )
            ).all()
            return _row_to_pack(row), [_row_to_pack_item(it) for it in items]

    async def delete_pack(self, pack_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    delete(SourcePackRow).where(SourcePackRow.id == pack_id)
                )
                return (res.rowcount or 0) > 0

    async def list_pack_items(self, pack_id: UUID) -> list[SourcePackItem]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(SourcePackItemRow).where(SourcePackItemRow.pack_id == pack_id)
                )
            ).all()
            return [_row_to_pack_item(r) for r in rows]

    # -----------------------------------------------------------------------
    # Webhooks
    # -----------------------------------------------------------------------

    async def create_webhook(self, sub: WebhookSubscription) -> WebhookSubscription:
        row = WebhookSubscriptionRow(
            id=sub.id,
            tenant_id=sub.tenant_id,
            target_url=sub.target_url,
            secret_encrypted=sub.secret_encrypted,
            event_types=[et.value for et in sub.event_types],
            topic_ids=list(sub.topic_ids),
            status=sub.status.value,
            consecutive_failures=sub.consecutive_failures,
            circuit_opened_at=sub.circuit_opened_at,
            created_at=sub.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_webhook(row)

    async def list_webhooks(
        self, tenant_id: UUID, limit: int = 500
    ) -> list[WebhookSubscription]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(WebhookSubscriptionRow)
                    .where(WebhookSubscriptionRow.tenant_id == tenant_id)
                    .order_by(WebhookSubscriptionRow.created_at.desc())
                    .limit(limit)
                )
            ).all()
            return [_row_to_webhook(r) for r in rows]

    async def get_webhook(self, webhook_id: UUID) -> WebhookSubscription | None:
        async with self._session_factory() as session:
            row = await session.get(WebhookSubscriptionRow, webhook_id)
            return _row_to_webhook(row) if row is not None else None

    async def delete_webhook(self, webhook_id: UUID, tenant_id: UUID) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    delete(WebhookSubscriptionRow).where(
                        WebhookSubscriptionRow.id == webhook_id,
                        WebhookSubscriptionRow.tenant_id == tenant_id,
                    )
                )
                return (res.rowcount or 0) > 0

    async def list_matching_webhooks(
        self, tenant_id: UUID, topic_id: UUID, event_type: StoryEventType
    ) -> list[WebhookSubscription]:
        async with self._session_factory() as session:
            rows = (
                await session.scalars(
                    select(WebhookSubscriptionRow).where(
                        WebhookSubscriptionRow.tenant_id == tenant_id,
                        WebhookSubscriptionRow.status == WebhookStatus.ACTIVE.value,
                    )
                )
            ).all()
            return [
                _row_to_webhook(r)
                for r in rows
                if event_type.value in r.event_types
                and (not r.topic_ids or topic_id in r.topic_ids)
            ]

    async def update_webhook_circuit(
        self,
        webhook_id: UUID,
        *,
        status: WebhookStatus,
        consecutive_failures: int,
        circuit_opened_at: datetime | None = None,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                await session.execute(
                    update(WebhookSubscriptionRow)
                    .where(WebhookSubscriptionRow.id == webhook_id)
                    .values(
                        status=status.value,
                        consecutive_failures=consecutive_failures,
                        circuit_opened_at=circuit_opened_at,
                    )
                )

    # -----------------------------------------------------------------------
    # WebSub Pending Intents
    # -----------------------------------------------------------------------

    async def create_websub_intent(self, intent: WebSubPendingIntent) -> WebSubPendingIntent:
        row = WebSubPendingIntentRow(
            id=intent.id,
            source_id=intent.source_id,
            hub_url=intent.hub_url,
            topic_url=intent.topic_url,
            verify_token_hash=intent.verify_token_hash,
            secret_encrypted=intent.secret_encrypted,
            lease_seconds=intent.lease_seconds,
            expires_at=intent.expires_at,
            verified_at=intent.verified_at,
            created_at=intent.created_at,
        )
        async with self._session_factory() as session:
            async with session.begin():
                session.add(row)
        return _row_to_websub_intent(row)

    async def verify_and_consume_websub_intent(
        self, source_id: UUID, verify_token_hash: str
    ) -> WebSubPendingIntent | None:
        now = datetime.now(UTC)
        async with self._session_factory() as session:
            async with session.begin():
                row = await session.scalar(
                    select(WebSubPendingIntentRow)
                    .where(
                        WebSubPendingIntentRow.source_id == source_id,
                        WebSubPendingIntentRow.verify_token_hash == verify_token_hash,
                        WebSubPendingIntentRow.verified_at.is_(None),
                        WebSubPendingIntentRow.expires_at > now,
                    )
                    .with_for_update()
                )
                if row is None:
                    return None
                row.verified_at = now
                return _row_to_websub_intent(row)
