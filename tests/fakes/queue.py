"""In-memory FakeQueueAdapter and FakeDistributedLease for pure unit tests."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from core.models.events import MatchEventMessage, ScrapeTriggerEvent
from core.ports.queue import StreamMessage


class FakeDistributedLease:
    """In-memory fenced distributed lease matching Redis Lua lease semantics."""

    def __init__(
        self,
        store: dict[str, tuple[str, datetime]],
        lease_key: str,
        ttl_ms: int,
    ) -> None:
        self._store = store
        self._lease_key = lease_key
        self._ttl_ms = ttl_ms
        self._owner_token = uuid4().hex

    @property
    def owner_token(self) -> str:
        return self._owner_token

    async def acquire(self) -> bool:
        now = datetime.now(UTC)
        current = self._store.get(self._lease_key)
        if current is not None and current[1] > now and current[0] != self._owner_token:
            return False
        self._store[self._lease_key] = (
            self._owner_token,
            now + timedelta(milliseconds=self._ttl_ms),
        )
        return True

    async def renew(self) -> bool:
        now = datetime.now(UTC)
        current = self._store.get(self._lease_key)
        if current is None or current[0] != self._owner_token or current[1] <= now:
            return False
        self._store[self._lease_key] = (
            self._owner_token,
            now + timedelta(milliseconds=self._ttl_ms),
        )
        return True

    async def release(self) -> bool:
        current = self._store.get(self._lease_key)
        if current is None or current[0] != self._owner_token:
            return False
        del self._store[self._lease_key]
        return True


class FakeQueueAdapter:
    """In-memory implementation of QueuePort for unit tests."""

    def __init__(self) -> None:
        self._seq = 0
        self.streams: dict[str, list[StreamMessage]] = defaultdict(list)
        self.pel: dict[tuple[str, str], dict[str, tuple[StreamMessage, datetime]]] = defaultdict(
            dict
        )
        self.cursors: dict[tuple[str, str], int] = defaultdict(int)
        self.dlqs: dict[str, list[StreamMessage]] = defaultdict(list)
        self.scrape_dedup: dict[str, tuple[UUID, datetime]] = {}
        self.cache: dict[str, tuple[str, datetime | None]] = {}
        self.counters: dict[str, tuple[int, datetime | None]] = {}
        self.sse_slots: dict[UUID, dict[str, datetime]] = {}
        self.kw_versions: dict[str, int] = defaultdict(int)
        self._kw_subscribers: list[asyncio.Queue[str]] = []
        self._sse_subscribers: dict[UUID, list[asyncio.Queue[MatchEventMessage]]] = defaultdict(
            list
        )
        self.leases: dict[str, tuple[str, datetime]] = {}

    def _next_id(self) -> str:
        self._seq += 1
        return f"{int(datetime.now(UTC).timestamp() * 1000)}-{self._seq}"

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        msg_id = self._next_id()
        self.streams[stream].append(
            StreamMessage(stream=stream, message_id=msg_id, payload=payload, delivery_count=1)
        )
        return msg_id

    async def consume_group(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        count: int = 20,
        block_ms: int = 2000,
    ) -> list[StreamMessage]:
        _ = (consumer, block_ms)
        idx = self.cursors[(stream, group)]
        entries = self.streams[stream]
        batch = entries[idx : idx + count]
        self.cursors[(stream, group)] = idx + len(batch)
        now = datetime.now(UTC)
        for msg in batch:
            self.pel[(stream, group)][msg.message_id] = (msg, now)
        return batch

    async def ack(self, stream: str, group: str, message_id: str) -> None:
        self.pel[(stream, group)].pop(message_id, None)

    async def reclaim_stalled(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 60_000,
        count: int = 20,
    ) -> list[StreamMessage]:
        _ = consumer
        now = datetime.now(UTC)
        cutoff = now - timedelta(milliseconds=min_idle_ms)
        reclaimed: list[StreamMessage] = []
        group_pel = self.pel[(stream, group)]
        for msg_id, (msg, delivered_at) in list(group_pel.items()):
            if len(reclaimed) >= count:
                break
            if delivered_at <= cutoff:
                updated = msg.model_copy(update={"delivery_count": msg.delivery_count + 1})
                group_pel[msg_id] = (updated, now)
                reclaimed.append(updated)
        return reclaimed

    async def move_to_dlq(
        self, stream: str, group: str, message: StreamMessage, *, error: str
    ) -> str:
        dlq_stream = f"{stream}.dlq"
        dlq_id = await self.publish(
            dlq_stream, {"original_message": message.model_dump(mode="json"), "error": error}
        )
        self.dlqs[dlq_stream].append(self.streams[dlq_stream][-1])
        await self.ack(stream, group, message.message_id)
        return dlq_id

    async def list_dlq(self, stream: str, *, count: int = 50) -> list[StreamMessage]:
        dlq_stream = stream if stream.endswith(".dlq") else f"{stream}.dlq"
        return self.dlqs[dlq_stream][:count]

    async def replay_dlq(
        self, stream: str, *, message_ids: list[str] | None = None, count: int = 50
    ) -> int:
        dlq_stream = stream if stream.endswith(".dlq") else f"{stream}.dlq"
        target_stream = stream[:-4] if stream.endswith(".dlq") else stream
        items = self.dlqs[dlq_stream]
        replayed = 0
        remaining: list[StreamMessage] = []
        for msg in items:
            should_replay = (
                (message_ids is None and replayed < count)
                or (message_ids is not None and msg.message_id in message_ids)
            )
            if should_replay:
                orig = msg.payload.get("original_message", {}).get("payload", msg.payload)
                await self.publish(target_stream, orig)
                replayed += 1
            else:
                remaining.append(msg)
        self.dlqs[dlq_stream] = remaining
        return replayed

    async def list_stream(self, stream: str, *, count: int = 50) -> list[StreamMessage]:
        return self.streams[stream][:count]

    async def stream_length(self, stream: str) -> int:
        return len(self.streams[stream])

    async def purge_stream(
        self,
        stream: str,
        *,
        message_ids: list[str] | None = None,
        source_id: UUID | None = None,
    ) -> int:
        items = self.streams[stream]
        if message_ids is not None:
            id_set = set(message_ids)
            kept = [m for m in items if m.message_id not in id_set]
            removed = len(items) - len(kept)
            self.streams[stream] = kept
            return removed
        if source_id is not None:
            sid_str = str(source_id)
            kept = [m for m in items if str(m.payload.get("source_id", "")) != sid_str]
            removed = len(items) - len(kept)
            self.streams[stream] = kept
            return removed
        removed = len(items)
        self.streams[stream] = []
        return removed

    async def claim_and_publish_scrape_trigger(
        self,
        *,
        dedup_key: str,
        candidate_trigger: ScrapeTriggerEvent,
        ttl_sec: int = 259_200,
    ) -> tuple[bool, UUID]:
        now = datetime.now(UTC)
        existing = self.scrape_dedup.get(dedup_key)
        if existing is not None and existing[1] > now:
            return False, existing[0]
        self.scrape_dedup[dedup_key] = (
            candidate_trigger.trigger_id,
            now + timedelta(seconds=ttl_sec),
        )
        await self.publish("inofra:scrape_triggers", candidate_trigger.model_dump(mode="json"))
        return True, candidate_trigger.trigger_id

    async def cache_get(self, key: str) -> str | None:
        entry = self.cache.get(key)
        if entry is None:
            return None
        val, expires_at = entry
        if expires_at is not None and expires_at <= datetime.now(UTC):
            del self.cache[key]
            return None
        return val

    async def cache_set(self, key: str, value: str, *, ttl_sec: int) -> None:
        expires_at = datetime.now(UTC) + timedelta(seconds=ttl_sec)
        self.cache[key] = (value, expires_at)

    async def cache_getdel(self, key: str) -> str | None:
        val = await self.cache_get(key)
        self.cache.pop(key, None)
        return val

    async def cache_delete(self, key: str) -> None:
        self.cache.pop(key, None)

    async def incr_with_ttl(self, key: str, *, ttl_sec: int) -> int:
        now = datetime.now(UTC)
        current = self.counters.get(key)
        if current is None or (current[1] is not None and current[1] <= now):
            self.counters[key] = (1, now + timedelta(seconds=ttl_sec))
            return 1
        new_val = current[0] + 1
        self.counters[key] = (new_val, current[1])
        return new_val

    async def ping(self) -> None:
        return None

    def _sse_slots_for(self, tenant_id: UUID) -> dict[str, datetime]:
        slots = self.sse_slots.setdefault(tenant_id, {})
        now = datetime.now(UTC)
        for conn_id in [c for c, exp in slots.items() if exp <= now]:
            slots.pop(conn_id, None)
        return slots

    async def acquire_sse_slot(
        self, tenant_id: UUID, connection_id: str, *, max_connections: int, ttl_sec: int
    ) -> bool:
        slots = self._sse_slots_for(tenant_id)
        if len(slots) >= max_connections:
            return False
        slots[connection_id] = datetime.now(UTC) + timedelta(seconds=max(1, ttl_sec))
        return True

    async def refresh_sse_slot(self, tenant_id: UUID, connection_id: str, *, ttl_sec: int) -> None:
        slots = self._sse_slots_for(tenant_id)
        if connection_id in slots:
            slots[connection_id] = datetime.now(UTC) + timedelta(seconds=max(1, ttl_sec))

    async def release_sse_slot(self, tenant_id: UUID, connection_id: str) -> None:
        self._sse_slots_for(tenant_id).pop(connection_id, None)

    async def incr_kw_version(self, scope_key: str) -> int:
        self.kw_versions[scope_key] += 1
        return self.kw_versions[scope_key]

    async def get_kw_version(self, scope_key: str) -> int:
        return self.kw_versions[scope_key]

    async def publish_kw_invalidation(self, scope_key: str) -> None:
        for q in self._kw_subscribers:
            await q.put(scope_key)

    async def subscribe_kw_invalidations(self) -> AsyncIterator[str]:
        q: asyncio.Queue[str] = asyncio.Queue()
        self._kw_subscribers.append(q)
        try:
            while True:
                yield await q.get()
        finally:
            self._kw_subscribers.remove(q)

    async def publish_sse_event(self, tenant_id: UUID, event: MatchEventMessage) -> None:
        for q in self._sse_subscribers[tenant_id]:
            await q.put(event)

    async def subscribe_sse_events(self, tenant_id: UUID) -> AsyncIterator[MatchEventMessage]:
        q: asyncio.Queue[MatchEventMessage] = asyncio.Queue()
        self._sse_subscribers[tenant_id].append(q)
        try:
            while True:
                yield await q.get()
        finally:
            self._sse_subscribers[tenant_id].remove(q)

    def make_lease(self, lease_key: str, *, ttl_ms: int = 30_000) -> FakeDistributedLease:
        return FakeDistributedLease(self.leases, lease_key, ttl_ms)
