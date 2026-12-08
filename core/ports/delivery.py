"""Outbound webhook delivery port protocol."""

from __future__ import annotations

from typing import Any, Protocol
from uuid import UUID

from core.models.domain import InofraModel, WebhookSubscription


class DeliveryResult(InofraModel):
    succeeded: bool
    status_code: int | None = None
    error: str = ""


class WebhookDispatcherPort(Protocol):
    async def dispatch(
        self,
        subscription: WebhookSubscription,
        *,
        event_id: UUID,
        event_type: str,
        payload: dict[str, Any],
    ) -> DeliveryResult: ...
