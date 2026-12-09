"""Outbound webhook subscription routes (/v1/webhooks/*)."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Response, status
from pydantic import Field

from api.auth import AuthDep
from api.deps import QueueDep, StorageDep, enforce_rate_limit
from core.models.domain import (
    InofraModel,
    StoryEventType,
    WebhookStatus,
    WebhookSubscription,
)
from integrations.http.ssrf import SSRFError, async_validate_safe_url

router = APIRouter(prefix="/v1/webhooks", tags=["webhooks"])


class WebhookPublicView(InofraModel):
    """Public webhook representation (never exposes secret_encrypted)."""

    id: UUID
    tenant_id: UUID
    target_url: str
    event_types: list[StoryEventType]
    topic_ids: list[UUID] = Field(default_factory=list)
    status: WebhookStatus = WebhookStatus.ACTIVE
    consecutive_failures: int = 0
    circuit_opened_at: datetime | None = None
    created_at: datetime


class CreateWebhookRequest(InofraModel):
    target_url: str = Field(min_length=1, max_length=2048)
    secret: str = Field(min_length=1, max_length=512)
    event_types: list[StoryEventType] = Field(
        default_factory=lambda: [
            StoryEventType.NEW_STORY,
            StoryEventType.STORY_CORROBORATED,
            StoryEventType.PAGE_CHANGED,
        ]
    )
    topic_ids: list[UUID] = Field(default_factory=list)


class WebhookResponse(InofraModel):
    webhook: WebhookPublicView


class WebhookListResponse(InofraModel):
    items: list[WebhookPublicView]


def _to_public_webhook(sub: WebhookSubscription) -> WebhookPublicView:
    return WebhookPublicView(
        id=sub.id,
        tenant_id=sub.tenant_id,
        target_url=sub.target_url,
        event_types=list(sub.event_types),
        topic_ids=list(sub.topic_ids),
        status=sub.status,
        consecutive_failures=sub.consecutive_failures,
        circuit_opened_at=sub.circuit_opened_at,
        created_at=sub.created_at,
    )


@router.post("", status_code=status.HTTP_201_CREATED, response_model=WebhookResponse)
async def create_webhook(
    body: CreateWebhookRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
) -> WebhookResponse:
    await enforce_rate_limit(
        queue, bucket="webhooks_create", tenant_id=auth.tenant_id, limit=20, window_sec=60
    )
    cleaned_secret = body.secret.strip()
    if not cleaned_secret:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Webhook secret must be non-empty",
        )
    if not body.event_types:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Webhook event_types must be non-empty",
        )

    try:
        await async_validate_safe_url(body.target_url.strip(), allowed_schemes=("http", "https"))
    except SSRFError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Target URL resolves to a disallowed or unreachable address",
        ) from exc

    sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=auth.tenant_id,
        target_url=body.target_url.strip(),
        secret_encrypted=storage.encrypt_secret(cleaned_secret),
        event_types=list(dict.fromkeys(body.event_types)),
        topic_ids=list(dict.fromkeys(body.topic_ids)),
        status=WebhookStatus.ACTIVE,
        consecutive_failures=0,
        circuit_opened_at=None,
        created_at=datetime.now(UTC),
    )
    saved = await storage.create_webhook(sub)
    return WebhookResponse(webhook=_to_public_webhook(saved))


@router.get("", response_model=WebhookListResponse)
async def list_webhooks(auth: AuthDep, storage: StorageDep) -> WebhookListResponse:
    subs = await storage.list_webhooks(auth.tenant_id)
    return WebhookListResponse(items=[_to_public_webhook(s) for s in subs])


@router.delete("/{webhook_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_webhook(
    webhook_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
) -> Response:
    deleted = await storage.delete_webhook(webhook_id, auth.tenant_id)
    if not deleted:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Webhook not found")
    return Response(status_code=status.HTTP_204_NO_CONTENT)
