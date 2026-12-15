"""Queue, distributed lease, cache, and Pub/Sub port protocols."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Protocol
from uuid import UUID

from pydantic import Field

from core.models.domain import InofraModel
from core.models.events import MatchEventMessage, ScrapeTriggerEvent


class StreamMessage(InofraModel):
    stream: str
    message_id: str
    payload: dict[str, Any]
    delivery_count: int = 1


class DistributedLeasePort(Protocol):
    @property
    def owner_token(self) -> str: ...

    async def acquire(self) -> bool: ...

    async def renew(self) -> bool: ...

    async def release(self) -> bool: ...


class QueuePort(Protocol):
    async def publish(self, stream: str, payload: dict[str, Any]) -> str: ...

    async def consume_group(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        count: int = 20,
        block_ms: int = 2000,
    ) -> list[StreamMessage]: ...

    async def ack(self, stream: str, group: str, message_id: str) -> None: ...

    async def reclaim_stalled(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 60_000,
        count: int = 20,
    ) -> list[StreamMessage]: ...

    async def move_to_dlq(
        self, stream: str, group: str, message: StreamMessage, *, error: str
    ) -> str: ...

    async def list_dlq(self, stream: str, *, count: int = 50) -> list[StreamMessage]: ...

    async def replay_dlq(
        self, stream: str, *, message_ids: list[str] | None = None, count: int = 50
    ) -> int: ...

    async def list_stream(self, stream: str, *, count: int = 50) -> list[StreamMessage]: ...

    async def stream_length(self, stream: str) -> int: ...

    async def purge_stream(
        self,
        stream: str,
        *,
        message_ids: list[str] | None = None,
        source_id: UUID | None = None,
    ) -> int: ...

    async def claim_and_publish_scrape_trigger(
        self,
        *,
        dedup_key: str,
        candidate_trigger: ScrapeTriggerEvent,
        ttl_sec: int = 259_200,
    ) -> tuple[bool, UUID]: ...

    async def cache_get(self, key: str) -> str | None: ...

    async def cache_set(self, key: str, value: str, *, ttl_sec: int) -> None: ...

    async def cache_getdel(self, key: str) -> str | None: ...

    async def cache_delete(self, key: str) -> None: ...

    async def incr_with_ttl(self, key: str, *, ttl_sec: int) -> int: ...

    async def ping(self) -> None:
        """Raise if the queue backend is unreachable (used by ``/ready``)."""
        ...

    # Cluster-wide SSE connection slots (TTL-leased so crashed replicas self-heal).
    async def acquire_sse_slot(
        self, tenant_id: UUID, connection_id: str, *, max_connections: int, ttl_sec: int
    ) -> bool: ...

    async def refresh_sse_slot(
        self, tenant_id: UUID, connection_id: str, *, ttl_sec: int
    ) -> None: ...

    async def release_sse_slot(self, tenant_id: UUID, connection_id: str) -> None: ...

    async def incr_kw_version(self, scope_key: str) -> int: ...

    async def get_kw_version(self, scope_key: str) -> int: ...

    async def publish_kw_invalidation(self, scope_key: str) -> None: ...

    def subscribe_kw_invalidations(self) -> AsyncIterator[str]: ...

    async def publish_sse_event(self, tenant_id: UUID, event: MatchEventMessage) -> None: ...

    def subscribe_sse_events(self, tenant_id: UUID) -> AsyncIterator[MatchEventMessage]: ...

    def make_lease(self, lease_key: str, *, ttl_ms: int = 30_000) -> DistributedLeasePort: ...


__all__ = ["DistributedLeasePort", "Field", "QueuePort", "StreamMessage"]
