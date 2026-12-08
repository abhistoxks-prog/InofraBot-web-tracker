"""Politeness, rate-limiting, and RFC 9309 robots.txt port protocols."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

from core.models.domain import InofraModel, RobotsPolicy


class PolitenessDecision(InofraModel):
    allowed: bool
    reason: str = ""
    retry_after_sec: int = 0


class PolitenessStorePort(Protocol):
    async def acquire_domain_slot(
        self, domain: str, *, max_concurrency: int, ttl_sec: int = 30
    ) -> str | None: ...

    async def release_domain_slot(self, domain: str, token: str) -> None: ...

    async def consume_rate_token(self, domain: str, *, rpm: int) -> tuple[bool, int]: ...

    async def get_robots_cache(self, domain: str) -> str | None: ...

    async def set_robots_cache(self, domain: str, policy_payload: str, ttl_sec: int) -> None: ...

    async def get_backoff_until(self, domain: str) -> datetime | None: ...

    async def set_backoff_until(self, domain: str, until: datetime) -> None: ...


class PolitenessLimiterPort(Protocol):
    async def check_and_acquire(
        self,
        url: str,
        *,
        rpm: int = 30,
        robots_policy: RobotsPolicy = RobotsPolicy.RESPECT,
        max_concurrency: int = 2,
    ) -> tuple[PolitenessDecision, str | None]: ...

    async def release(self, url: str, slot_token: str | None) -> None: ...

    async def record_response(
        self, url: str, status_code: int, headers: dict[str, str]
    ) -> int: ...
