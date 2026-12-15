"""Production Redis 7 Streams, Lua deduplication, Pub/Sub, and Politeness adapter."""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from core.config import get_settings
from core.models.events import MatchEventMessage, ScrapeTriggerEvent
from core.ports.queue import StreamMessage
from core.telemetry import DLQ_MESSAGES_TOTAL
from integrations.queue.leases import DistributedLease

_CLAIM_SCRAPE_TRIGGER_LUA = """
local existing = redis.call("GET", KEYS[1])
if existing then
    return {0, existing}
end
redis.call("SET", KEYS[1], ARGV[1], "EX", tonumber(ARGV[2]))
redis.call("XADD", KEYS[2], "*", "payload", ARGV[3])
return {1, ARGV[1]}
"""

_INCR_WITH_TTL_LUA = """
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
end
return current
"""

_ACQUIRE_DOMAIN_SLOT_LUA = """
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", tonumber(ARGV[1]))
local count = redis.call("ZCARD", KEYS[1])
if count >= tonumber(ARGV[2]) then
    return 0
end
redis.call("ZADD", KEYS[1], tonumber(ARGV[3]), ARGV[4])
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[5]))
return 1
"""

_CONSUME_RATE_TOKEN_LUA = """
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("EXPIRE", KEYS[1], 60)
end
local ttl = redis.call("TTL", KEYS[1])
if ttl < 0 then
    ttl = 60
end
local rpm = tonumber(ARGV[1])
if current > rpm then
    return {0, ttl}
end
return {1, rpm - current}
"""

_KW_INVALIDATIONS_CHANNEL = "inofra:kw_invalidations"
_SSE_SLOTS_PREFIX = "inofra:sse_slots:"
_SCRAPE_TRIGGERS_STREAM = "inofra:scrape_triggers"


def _decode_str(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _parse_stream_payload(fields: dict[Any, Any]) -> dict[str, Any]:
    raw_payload = fields.get("payload")
    if raw_payload is None:
        raw_payload = fields.get(b"payload")
    if raw_payload is not None:
        decoded = _decode_str(raw_payload)
        parsed = json.loads(decoded)
        if isinstance(parsed, dict):
            return parsed
        return {"value": parsed}
    return {_decode_str(k): _decode_str(v) for k, v in fields.items()}


class RedisStreamsQueueAdapter:
    """Production Redis 7 implementation of QueuePort."""

    def __init__(self, redis_client_or_url: aioredis.Redis | str | None = None) -> None:
        if isinstance(redis_client_or_url, aioredis.Redis):
            self._redis = redis_client_or_url
            self._owns_client = False
        else:
            url = redis_client_or_url or get_settings().REDIS_URL
            self._redis = aioredis.from_url(url, decode_responses=True)
            self._owns_client = True

        self._ensured_groups: set[tuple[str, str]] = set()
        self._claim_script = self._redis.register_script(_CLAIM_SCRAPE_TRIGGER_LUA)
        self._incr_ttl_script = self._redis.register_script(_INCR_WITH_TTL_LUA)
        self._slot_script = self._redis.register_script(_ACQUIRE_DOMAIN_SLOT_LUA)

    @property
    def redis(self) -> aioredis.Redis:
        return self._redis

    async def close(self) -> None:
        if self._owns_client:
            await self._redis.aclose()

    async def _ensure_group(self, stream: str, group: str) -> None:
        key = (stream, group)
        if key in self._ensured_groups:
            return
        try:
            await self._redis.xgroup_create(stream, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        self._ensured_groups.add(key)

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        msg_id = await self._redis.xadd(
            stream,
            {"payload": json.dumps(payload, default=str)},
        )
        return _decode_str(msg_id)

    async def consume_group(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        count: int = 20,
        block_ms: int = 2000,
    ) -> list[StreamMessage]:
        await self._ensure_group(stream, group)
        entries = await self._redis.xreadgroup(
            groupname=group,
            consumername=consumer,
            streams={stream: ">"},
            count=count,
            block=block_ms,
        )
        if not entries:
            return []
        messages: list[StreamMessage] = []
        for _stream_name, items in entries:
            for msg_id, fields in items:
                messages.append(
                    StreamMessage(
                        stream=stream,
                        message_id=_decode_str(msg_id),
                        payload=_parse_stream_payload(fields),
                        delivery_count=1,
                    )
                )
        return messages

    async def ack(self, stream: str, group: str, message_id: str) -> None:
        """Acknowledge AND delete the entry.

        Every work stream has exactly one consumer group, so once that group ACKs an entry
        nothing will ever read it again. XACK alone leaves the payload in the stream forever:
        Redis memory grows without bound (OOM under the 256 MB compose limit) and ``XLEN``
        (used for backlog alerts and the queue monitor) counts already-processed work.
        If a second consumer group is ever added to a stream, this must change.
        """
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.xack(stream, group, message_id)
            pipe.xdel(stream, message_id)
            await pipe.execute()

    async def reclaim_stalled(
        self,
        stream: str,
        group: str,
        consumer: str,
        *,
        min_idle_ms: int = 60_000,
        count: int = 20,
    ) -> list[StreamMessage]:
        await self._ensure_group(stream, group)
        result = await self._redis.xautoclaim(
            name=stream,
            groupname=group,
            consumername=consumer,
            min_idle_time=min_idle_ms,
            start_id="0-0",
            count=count,
        )
        claimed_entries = result[1] if len(result) > 1 else []
        if not claimed_entries:
            return []

        valid_entries = [
            (_decode_str(mid), fields)
            for mid, fields in claimed_entries
            if fields is not None
        ]
        if not valid_entries:
            return []

        async with self._redis.pipeline(transaction=False) as pipe:
            for mid, _ in valid_entries:
                pipe.xpending_range(stream, group, min=mid, max=mid, count=1)
            pending_results = await pipe.execute()

        messages: list[StreamMessage] = []
        for (mid, fields), pending in zip(valid_entries, pending_results, strict=True):
            delivery_count = int(pending[0]["times_delivered"]) if pending else 2
            messages.append(
                StreamMessage(
                    stream=stream,
                    message_id=mid,
                    payload=_parse_stream_payload(fields),
                    delivery_count=delivery_count,
                )
            )
        return messages

    async def move_to_dlq(
        self, stream: str, group: str, message: StreamMessage, *, error: str
    ) -> str:
        dlq_stream = stream if stream.endswith(".dlq") else f"{stream}.dlq"
        dlq_id = await self.publish(
            dlq_stream,
            {
                "original_message": message.model_dump(mode="json"),
                "error": error,
            },
        )
        await self.ack(stream, group, message.message_id)
        DLQ_MESSAGES_TOTAL.labels(stream=stream).inc()
        return dlq_id

    async def list_dlq(self, stream: str, *, count: int = 50) -> list[StreamMessage]:
        dlq_stream = stream if stream.endswith(".dlq") else f"{stream}.dlq"
        entries = await self._redis.xrange(dlq_stream, min="-", max="+", count=count)
        return [
            StreamMessage(
                stream=dlq_stream,
                message_id=_decode_str(mid),
                payload=_parse_stream_payload(fields),
                delivery_count=1,
            )
            for mid, fields in entries
        ]

    async def replay_dlq(
        self, stream: str, *, message_ids: list[str] | None = None, count: int = 50
    ) -> int:
        dlq_stream = stream if stream.endswith(".dlq") else f"{stream}.dlq"
        target_stream = stream[:-4] if stream.endswith(".dlq") else stream
        fetch_count = max(count, len(message_ids) * 10) if message_ids else count
        entries = await self._redis.xrange(dlq_stream, min="-", max="+", count=fetch_count)
        if not entries:
            return 0

        wanted = set(message_ids) if message_ids is not None else None
        replayed = 0
        for mid, fields in entries:
            msg_id_str = _decode_str(mid)
            if wanted is not None and msg_id_str not in wanted:
                continue
            if wanted is None and replayed >= count:
                break
            payload = _parse_stream_payload(fields)
            original = payload.get("original_message")
            if isinstance(original, dict) and isinstance(original.get("payload"), dict):
                replay_payload = original["payload"]
            else:
                replay_payload = payload
            await self.publish(target_stream, replay_payload)
            await self._redis.xdel(dlq_stream, msg_id_str)
            replayed += 1
        return replayed

    async def list_stream(self, stream: str, *, count: int = 50) -> list[StreamMessage]:
        entries = await self._redis.xrange(stream, min="-", max="+", count=count)
        return [
            StreamMessage(
                stream=stream,
                message_id=_decode_str(mid),
                payload=_parse_stream_payload(fields),
                delivery_count=1,
            )
            for mid, fields in entries
        ]

    async def stream_length(self, stream: str) -> int:
        return int(await self._redis.xlen(stream))

    async def purge_stream(
        self,
        stream: str,
        *,
        message_ids: list[str] | None = None,
        source_id: UUID | None = None,
    ) -> int:
        if message_ids is not None:
            if not message_ids:
                return 0
            return int(await self._redis.xdel(stream, *message_ids))

        if source_id is not None:
            sid_str = str(source_id)
            entries = await self._redis.xrange(stream, min="-", max="+", count=1000)
            to_delete = [
                _decode_str(mid)
                for mid, fields in entries
                if str(_parse_stream_payload(fields).get("source_id", "")) == sid_str
            ]
            if not to_delete:
                return 0
            return int(await self._redis.xdel(stream, *to_delete))

        length = int(await self._redis.xlen(stream))
        await self._redis.xtrim(stream, maxlen=0, approximate=False)
        return length

    async def claim_and_publish_scrape_trigger(
        self,
        *,
        dedup_key: str,
        candidate_trigger: ScrapeTriggerEvent,
        ttl_sec: int = 259_200,
    ) -> tuple[bool, UUID]:
        redis_dedup_key = f"inofra:scrape_dedup:{dedup_key}"
        res = await self._claim_script(
            keys=[redis_dedup_key, _SCRAPE_TRIGGERS_STREAM],
            args=[
                str(candidate_trigger.trigger_id),
                str(ttl_sec),
                candidate_trigger.model_dump_json(),
            ],
        )
        claimed = int(res[0]) == 1
        canonical_id = UUID(_decode_str(res[1]))
        return claimed, canonical_id

    async def cache_get(self, key: str) -> str | None:
        val = await self._redis.get(key)
        return _decode_str(val) if val is not None else None

    async def cache_set(self, key: str, value: str, *, ttl_sec: int) -> None:
        await self._redis.set(key, value, ex=ttl_sec)

    async def cache_getdel(self, key: str) -> str | None:
        val = await self._redis.getdel(key)
        return _decode_str(val) if val is not None else None

    async def cache_delete(self, key: str) -> None:
        await self._redis.delete(key)

    async def incr_with_ttl(self, key: str, *, ttl_sec: int) -> int:
        res = await self._incr_ttl_script(keys=[key], args=[ttl_sec])
        return int(res)

    async def ping(self) -> None:
        await self._redis.ping()

    async def acquire_sse_slot(
        self, tenant_id: UUID, connection_id: str, *, max_connections: int, ttl_sec: int
    ) -> bool:
        now_ms = int(datetime.now(UTC).timestamp() * 1000)
        ttl = max(1, ttl_sec)
        res = await self._slot_script(
            keys=[f"{_SSE_SLOTS_PREFIX}{tenant_id}"],
            args=[now_ms, max_connections, now_ms + ttl * 1000, connection_id, ttl * 2],
        )
        return int(res) == 1

    async def refresh_sse_slot(self, tenant_id: UUID, connection_id: str, *, ttl_sec: int) -> None:
        key = f"{_SSE_SLOTS_PREFIX}{tenant_id}"
        ttl = max(1, ttl_sec)
        expires_ms = int(datetime.now(UTC).timestamp() * 1000) + ttl * 1000
        # XX: only refresh an existing slot; never silently re-acquire past the cap.
        await self._redis.zadd(key, {connection_id: expires_ms}, xx=True)
        await self._redis.expire(key, ttl * 2)

    async def release_sse_slot(self, tenant_id: UUID, connection_id: str) -> None:
        await self._redis.zrem(f"{_SSE_SLOTS_PREFIX}{tenant_id}", connection_id)

    async def incr_kw_version(self, scope_key: str) -> int:
        res = await self._redis.incr(f"inofra:kw_ver:{scope_key}")
        return int(res)

    async def get_kw_version(self, scope_key: str) -> int:
        val = await self._redis.get(f"inofra:kw_ver:{scope_key}")
        return int(val) if val is not None else 0

    async def publish_kw_invalidation(self, scope_key: str) -> None:
        await self._redis.publish(_KW_INVALIDATIONS_CHANNEL, scope_key)

    async def subscribe_kw_invalidations(self) -> AsyncIterator[str]:
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(_KW_INVALIDATIONS_CHANNEL)
        try:
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is not None and msg.get("type") == "message":
                    yield _decode_str(msg["data"])
                else:
                    await asyncio.sleep(0.01)
        finally:
            await pubsub.unsubscribe(_KW_INVALIDATIONS_CHANNEL)
            await pubsub.aclose()

    async def publish_sse_event(self, tenant_id: UUID, event: MatchEventMessage) -> None:
        await self._redis.publish(f"inofra:sse:{tenant_id}", event.model_dump_json())

    async def subscribe_sse_events(self, tenant_id: UUID) -> AsyncIterator[MatchEventMessage]:
        channel = f"inofra:sse:{tenant_id}"
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(channel)
        try:
            while True:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg is not None and msg.get("type") == "message":
                    yield MatchEventMessage.model_validate_json(_decode_str(msg["data"]))
                else:
                    await asyncio.sleep(0.01)
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    def make_lease(self, lease_key: str, *, ttl_ms: int = 30_000) -> DistributedLease:
        return DistributedLease(self._redis, lease_key, ttl_ms=ttl_ms)


class RedisPolitenessStore:
    """Production Redis 7 implementation of PolitenessStorePort."""

    def __init__(self, redis_client_or_url: aioredis.Redis | str | None = None) -> None:
        if isinstance(redis_client_or_url, aioredis.Redis):
            self._redis = redis_client_or_url
            self._owns_client = False
        else:
            url = redis_client_or_url or get_settings().REDIS_URL
            self._redis = aioredis.from_url(url, decode_responses=True)
            self._owns_client = True

        self._acquire_slot_script = self._redis.register_script(_ACQUIRE_DOMAIN_SLOT_LUA)
        self._rate_script = self._redis.register_script(_CONSUME_RATE_TOKEN_LUA)

    async def close(self) -> None:
        if self._owns_client:
            await self._redis.aclose()

    async def acquire_domain_slot(
        self, domain: str, *, max_concurrency: int, ttl_sec: int = 30
    ) -> str | None:
        now_ms = int(datetime.now(UTC).timestamp() * 1000)
        expires_ms = now_ms + max(1, ttl_sec) * 1000
        token = uuid4().hex
        key = f"inofra:politeness:sem:{domain}"
        acquired = await self._acquire_slot_script(
            keys=[key],
            args=[now_ms, max_concurrency, expires_ms, token, max(1, ttl_sec) + 5],
        )
        return token if int(acquired or 0) == 1 else None

    async def release_domain_slot(self, domain: str, token: str) -> None:
        await self._redis.zrem(f"inofra:politeness:sem:{domain}", token)

    async def consume_rate_token(self, domain: str, *, rpm: int) -> tuple[bool, int]:
        key = f"inofra:politeness:bucket:{domain}"
        res = await self._rate_script(keys=[key], args=[rpm])
        allowed = int(res[0]) == 1
        second = int(res[1])
        return allowed, max(0 if allowed else 1, second)

    async def get_robots_cache(self, domain: str) -> str | None:
        val = await self._redis.get(f"inofra:politeness:robots:{domain}")
        return _decode_str(val) if val is not None else None

    async def set_robots_cache(self, domain: str, policy_payload: str, ttl_sec: int) -> None:
        await self._redis.set(
            f"inofra:politeness:robots:{domain}",
            policy_payload,
            ex=max(1, ttl_sec),
        )

    async def get_backoff_until(self, domain: str) -> datetime | None:
        val = await self._redis.get(f"inofra:politeness:backoff:{domain}")
        if val is None:
            return None
        until = datetime.fromisoformat(_decode_str(val))
        if until.tzinfo is None:
            until = until.replace(tzinfo=UTC)
        if until <= datetime.now(UTC):
            await self._redis.delete(f"inofra:politeness:backoff:{domain}")
            return None
        return until

    async def set_backoff_until(self, domain: str, until: datetime) -> None:
        now = datetime.now(UTC)
        target = until if until.tzinfo is not None else until.replace(tzinfo=UTC)
        ttl_sec = max(1, math.ceil((target - now).total_seconds()))
        await self._redis.set(
            f"inofra:politeness:backoff:{domain}",
            target.isoformat(),
            ex=ttl_sec,
        )
