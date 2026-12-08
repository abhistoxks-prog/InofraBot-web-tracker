"""Fenced Redis distributed lease using UUID owner tokens and Lua compare-and-delete."""

from __future__ import annotations

from uuid import uuid4

import redis.asyncio as aioredis

_RENEW_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("PEXPIRE", KEYS[1], tonumber(ARGV[2]))
else
    return 0
end
"""

_RELEASE_LUA = """
if redis.call("GET", KEYS[1]) == ARGV[1] then
    return redis.call("DEL", KEYS[1])
else
    return 0
end
"""


class DistributedLease:
    """Fenced distributed lease backed by Redis PX+NX and Lua owner verification."""

    def __init__(
        self,
        redis_client: aioredis.Redis,
        lease_key: str,
        *,
        ttl_ms: int = 30_000,
        owner_token: str | None = None,
    ) -> None:
        self._redis = redis_client
        self._lease_key = lease_key
        self._ttl_ms = ttl_ms
        self._owner_token = owner_token or uuid4().hex
        self._renew_script = self._redis.register_script(_RENEW_LUA)
        self._release_script = self._redis.register_script(_RELEASE_LUA)

    @property
    def lease_key(self) -> str:
        return self._lease_key

    @property
    def owner_token(self) -> str:
        return self._owner_token

    async def acquire(self) -> bool:
        acquired = await self._redis.set(
            self._lease_key,
            self._owner_token,
            px=self._ttl_ms,
            nx=True,
        )
        return bool(acquired)

    async def renew(self) -> bool:
        res = await self._renew_script(
            keys=[self._lease_key],
            args=[self._owner_token, self._ttl_ms],
        )
        return int(res or 0) == 1

    async def release(self) -> bool:
        res = await self._release_script(
            keys=[self._lease_key],
            args=[self._owner_token],
        )
        return int(res or 0) == 1
