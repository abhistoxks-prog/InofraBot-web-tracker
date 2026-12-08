"""Certificate Transparency (crt.sh) subdomain discovery adapter."""

from __future__ import annotations

import json
import re
import time
from typing import Any

from core.normalization.url import registrable_domain
from core.ports.http import HttpClientPort
from core.ports.queue import QueuePort
from core.telemetry import get_logger

logger = get_logger(__name__)

_HOSTNAME_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)
_MAX_SUBDOMAINS = 100


class CTSubdomainAdapter:
    """Best-effort crt.sh adapter with 24h Redis caching, 5s timeout, and circuit breaker."""

    def __init__(
        self,
        http_client: HttpClientPort,
        queue: QueuePort,
        *,
        timeout_sec: float = 5.0,
        cache_ttl_sec: int = 86_400,
        failure_threshold: int = 3,
        circuit_cooldown_sec: float = 300.0,
    ) -> None:
        self._http_client = http_client
        self._queue = queue
        self._timeout_sec = timeout_sec
        self._cache_ttl_sec = cache_ttl_sec
        self._failure_threshold = failure_threshold
        self._circuit_cooldown_sec = circuit_cooldown_sec
        self._consecutive_failures = 0
        self._circuit_open_until: float | None = None

    def _is_circuit_open(self) -> bool:
        if self._circuit_open_until is None:
            return False
        if time.monotonic() < self._circuit_open_until:
            return True
        # Cooldown elapsed: allow half-open probe
        self._circuit_open_until = None
        return False

    def _record_failure(self, root_domain: str, reason: str) -> None:
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._failure_threshold:
            self._circuit_open_until = time.monotonic() + self._circuit_cooldown_sec
        logger.warning(
            "ct_subdomain_lookup_failed",
            root_domain=root_domain,
            reason=reason,
            consecutive_failures=self._consecutive_failures,
            circuit_open=self._circuit_open_until is not None,
        )

    def _record_success(self) -> None:
        self._consecutive_failures = 0
        self._circuit_open_until = None

    @staticmethod
    def _extract_subdomains(payload: Any, root_domain: str) -> list[str]:
        if not isinstance(payload, list):
            return []
        found: set[str] = set()
        suffix = f".{root_domain}"
        for entry in payload:
            if not isinstance(entry, dict):
                continue
            raw_candidates: list[str] = []
            for key in ("name_value", "common_name"):
                val = entry.get(key)
                if isinstance(val, str) and val.strip():
                    raw_candidates.extend(val.splitlines())
            for raw in raw_candidates:
                host = raw.strip().lower().rstrip(".")
                if host.startswith("*."):
                    host = host[2:]
                if not host or "*" in host:
                    continue
                if not _HOSTNAME_RE.match(host):
                    continue
                if not host.endswith(suffix):
                    continue
                if registrable_domain(host) != root_domain:
                    continue
                found.add(host)
        return sorted(found)[:_MAX_SUBDOMAINS]

    async def discover_subdomains(self, root_domain: str) -> list[str]:
        """Discover subdomains for root_domain via crt.sh, returning [] on failure."""
        normalized_root = registrable_domain(root_domain)
        if not normalized_root:
            return []

        cache_key = f"inofra:ct_cache:{normalized_root}"
        try:
            cached = await self._queue.cache_get(cache_key)
            if cached is not None:
                parsed_cache = json.loads(cached)
                if isinstance(parsed_cache, list):
                    return [str(x) for x in parsed_cache]
        except Exception as exc:  # noqa: BLE001
            logger.warning("ct_cache_read_failed", root_domain=normalized_root, error=str(exc))

        if self._is_circuit_open():
            return []

        url = f"https://crt.sh/?q=%25.{normalized_root}&output=json"
        try:
            response = await self._http_client.request(
                "GET",
                url,
                timeout_sec=self._timeout_sec,
                max_bytes=2_097_152,
            )
            if response.status_code != 200:
                self._record_failure(normalized_root, f"http_{response.status_code}")
                return []
            payload = json.loads(response.body.decode("utf-8", errors="replace"))
        except Exception as exc:  # noqa: BLE001
            self._record_failure(normalized_root, str(exc))
            return []

        self._record_success()
        subdomains = self._extract_subdomains(payload, normalized_root)
        try:
            await self._queue.cache_set(
                cache_key,
                json.dumps(subdomains),
                ttl_sec=self._cache_ttl_sec,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("ct_cache_write_failed", root_domain=normalized_root, error=str(exc))
        return subdomains
