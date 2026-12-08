"""In-memory FakePolitenessStore and FakePolitenessLimiter for pure unit tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

from core.models.domain import RobotsPolicy
from core.normalization.url import registrable_domain
from core.ports.politeness import PolitenessDecision


class FakePolitenessStore:
    """In-memory implementation of PolitenessStorePort."""

    def __init__(self) -> None:
        self.slots: dict[str, set[str]] = {}
        self.rate_counts: dict[str, int] = {}
        self.robots_cache: dict[str, tuple[str, datetime]] = {}
        self.backoffs: dict[str, datetime] = {}

    async def acquire_domain_slot(
        self, domain: str, *, max_concurrency: int, ttl_sec: int = 30
    ) -> str | None:
        _ = ttl_sec
        active = self.slots.setdefault(domain, set())
        if len(active) >= max_concurrency:
            return None
        token = uuid4().hex
        active.add(token)
        return token

    async def release_domain_slot(self, domain: str, token: str) -> None:
        self.slots.get(domain, set()).discard(token)

    async def consume_rate_token(self, domain: str, *, rpm: int) -> tuple[bool, int]:
        count = self.rate_counts.get(domain, 0) + 1
        self.rate_counts[domain] = count
        if count > rpm:
            return False, 60
        return True, max(0, rpm - count)

    async def get_robots_cache(self, domain: str) -> str | None:
        entry = self.robots_cache.get(domain)
        if entry is None:
            return None
        payload, expires_at = entry
        if expires_at <= datetime.now(UTC):
            del self.robots_cache[domain]
            return None
        return payload

    async def set_robots_cache(self, domain: str, policy_payload: str, ttl_sec: int) -> None:
        self.robots_cache[domain] = (
            policy_payload,
            datetime.now(UTC) + timedelta(seconds=ttl_sec),
        )

    async def get_backoff_until(self, domain: str) -> datetime | None:
        until = self.backoffs.get(domain)
        if until is not None and until <= datetime.now(UTC):
            del self.backoffs[domain]
            return None
        return until

    async def set_backoff_until(self, domain: str, until: datetime) -> None:
        self.backoffs[domain] = until


class FakePolitenessLimiter:
    """In-memory implementation of PolitenessLimiterPort."""

    def __init__(self, store: FakePolitenessStore | None = None) -> None:
        self.store = store or FakePolitenessStore()

    async def check_and_acquire(
        self,
        url: str,
        *,
        rpm: int = 30,
        robots_policy: RobotsPolicy = RobotsPolicy.RESPECT,
        max_concurrency: int = 2,
    ) -> tuple[PolitenessDecision, str | None]:
        _ = robots_policy
        domain = registrable_domain(url)
        backoff_until = await self.store.get_backoff_until(domain)
        if backoff_until is not None:
            retry_sec = max(1, int((backoff_until - datetime.now(UTC)).total_seconds()))
            return (
                PolitenessDecision(allowed=False, reason="backoff", retry_after_sec=retry_sec),
                None,
            )
        ok, _remaining = await self.store.consume_rate_token(domain, rpm=rpm)
        if not ok:
            return (
                PolitenessDecision(allowed=False, reason="rate_limit", retry_after_sec=60),
                None,
            )
        token = await self.store.acquire_domain_slot(domain, max_concurrency=max_concurrency)
        if token is None:
            return (
                PolitenessDecision(allowed=False, reason="concurrency_limit", retry_after_sec=2),
                None,
            )
        return PolitenessDecision(allowed=True), token

    async def release(self, url: str, slot_token: str | None) -> None:
        if slot_token is not None:
            await self.store.release_domain_slot(registrable_domain(url), slot_token)

    async def record_response(
        self, url: str, status_code: int, headers: dict[str, str]
    ) -> int:
        if status_code == 429 or 500 <= status_code < 600:
            retry_raw = headers.get("Retry-After") or headers.get("retry-after") or "60"
            try:
                retry_sec = max(1, int(retry_raw))
            except ValueError:
                retry_sec = 60
            await self.store.set_backoff_until(
                registrable_domain(url), datetime.now(UTC) + timedelta(seconds=retry_sec)
            )
            return retry_sec
        return 0
