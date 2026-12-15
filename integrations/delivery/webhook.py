"""IP-pinned, HMAC-SHA256 signed outbound webhook dispatcher with retries & circuit breaker."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import random
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import httpx

from core.models.domain import WebhookStatus, WebhookSubscription
from core.ports.delivery import DeliveryResult
from core.ports.http import HttpClientPort
from core.ports.storage import StoragePort
from core.telemetry import WEBHOOK_DELIVERIES_TOTAL, get_logger
from integrations.http.client import ResponseTooLargeError
from integrations.http.ssrf import SSRFError

logger = get_logger(__name__)

_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({408, 425, 429})


def compute_hmac_signature(
    secret: str | bytes,
    timestamp: int | str,
    raw_body: bytes | str,
) -> str:
    """Compute canonical `sha256=<hex>` signature for `f\"{timestamp}.{raw_body}\"`."""
    secret_bytes = secret.encode("utf-8") if isinstance(secret, str) else secret
    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    signed_payload = f"{timestamp}.".encode() + body_bytes
    digest = hmac.new(secret_bytes, signed_payload, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


class WebhookDispatcher:
    """Production WebhookDispatcherPort routing POSTs strictly through SSRFHttpClient."""

    def __init__(
        self,
        *,
        http_client: HttpClientPort,
        storage: StoragePort,
        max_retries: int = 5,
        base_backoff_sec: float = 0.5,
        max_backoff_sec: float = 30.0,
        circuit_failure_threshold: int = 5,
        circuit_cooldown_sec: float = 300.0,
        timeout_sec: float = 10.0,
        max_total_elapsed_sec: float = 35.0,
        max_response_bytes: int = 65_536,
        sleep_fn: Callable[[float], Awaitable[None]] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self._http_client = http_client
        self._storage = storage
        self._max_retries = max(0, max_retries)
        self._base_backoff_sec = max(0.0, base_backoff_sec)
        self._max_backoff_sec = max(self._base_backoff_sec, max_backoff_sec)
        self._circuit_failure_threshold = max(1, circuit_failure_threshold)
        self._circuit_cooldown_sec = max(0.0, float(circuit_cooldown_sec))
        self._timeout_sec = timeout_sec
        self._max_total_elapsed_sec = max(1.0, max_total_elapsed_sec)
        self._max_response_bytes = max_response_bytes
        self._sleep = sleep_fn or asyncio.sleep
        self._rng = rng or random.Random()

    async def _safe_update_circuit(
        self,
        webhook_id: UUID,
        *,
        status: WebhookStatus,
        consecutive_failures: int,
        circuit_opened_at: datetime | None,
    ) -> None:
        try:
            await self._storage.update_webhook_circuit(
                webhook_id,
                status=status,
                consecutive_failures=consecutive_failures,
                circuit_opened_at=circuit_opened_at,
            )
        except KeyError:
            logger.debug("webhook_circuit_skip_unpersisted", webhook_id=str(webhook_id))

    def is_half_open_eligible(
        self,
        subscription: WebhookSubscription,
        *,
        now: datetime | None = None,
    ) -> bool:
        """Return True if a CIRCUIT_OPEN webhook has passed its cooldown and may probe once."""
        if subscription.status != WebhookStatus.CIRCUIT_OPEN:
            return False
        if subscription.circuit_opened_at is None or self._circuit_cooldown_sec <= 0:
            return False
        ref_now = now or datetime.now(UTC)
        opened = subscription.circuit_opened_at
        if opened.tzinfo is None:
            opened = opened.replace(tzinfo=UTC)
        return (ref_now - opened).total_seconds() >= self._circuit_cooldown_sec

    async def dispatch(
        self,
        subscription: WebhookSubscription,
        *,
        event_id: UUID,
        event_type: str,
        payload: dict[str, Any],
    ) -> DeliveryResult:
        half_open_probe = False
        if subscription.status != WebhookStatus.ACTIVE:
            if self.is_half_open_eligible(subscription):
                half_open_probe = True
                logger.info(
                    "webhook_circuit_half_open_probe",
                    webhook_id=str(subscription.id),
                    event_id=str(event_id),
                )
            else:
                status_label = (
                    "circuit_open"
                    if subscription.status == WebhookStatus.CIRCUIT_OPEN
                    else "disabled"
                )
                WEBHOOK_DELIVERIES_TOTAL.labels(status=status_label).inc()
                return DeliveryResult(
                    succeeded=False,
                    status_code=None,
                    error=f"webhook_{subscription.status.value.lower()}",
                )

        try:
            plaintext_secret = self._storage.decrypt_secret(subscription.secret_encrypted)
        except Exception as exc:
            logger.warning(
                "webhook_secret_decryption_failed",
                webhook_id=str(subscription.id),
                error_type=type(exc).__name__,
            )
            WEBHOOK_DELIVERIES_TOTAL.labels(status="failed").inc()
            return DeliveryResult(
                succeeded=False,
                status_code=None,
                error="secret_decryption_failed",
            )

        raw_body = json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8")

        failed_attempts = 0
        last_status_code: int | None = None
        last_error = ""
        deadline = time.monotonic() + self._max_total_elapsed_sec

        max_attempts = 1 if half_open_probe else (self._max_retries + 1)
        for attempt in range(max_attempts):
            timestamp = str(int(time.time()))
            signature = compute_hmac_signature(plaintext_secret, timestamp, raw_body)
            headers = {
                "Content-Type": "application/json",
                "X-Inofra-Signature": signature,
                "X-Inofra-Timestamp": timestamp,
                "X-Inofra-Event-Id": str(event_id),
                "X-Inofra-Event-Type": event_type,
            }

            retryable = False
            try:
                response = await self._http_client.request(
                    "POST",
                    subscription.target_url,
                    headers=headers,
                    raw_body=raw_body,
                    max_bytes=self._max_response_bytes,
                    timeout_sec=self._timeout_sec,
                )
            except SSRFError as exc:
                logger.warning(
                    "webhook_ssrf_blocked",
                    webhook_id=str(subscription.id),
                    event_id=str(event_id),
                    reason=str(exc),
                )
                total_failures = subscription.consecutive_failures + failed_attempts + 1
                should_open = total_failures >= self._circuit_failure_threshold
                await self._safe_update_circuit(
                    subscription.id,
                    status=WebhookStatus.CIRCUIT_OPEN if should_open else WebhookStatus.ACTIVE,
                    consecutive_failures=total_failures,
                    circuit_opened_at=datetime.now(UTC) if should_open else None,
                )
                WEBHOOK_DELIVERIES_TOTAL.labels(status="ssrf_blocked").inc()
                return DeliveryResult(
                    succeeded=False,
                    status_code=None,
                    error=f"ssrf_blocked: {exc}",
                )
            except (httpx.HTTPError, ResponseTooLargeError, TimeoutError, OSError) as exc:
                failed_attempts += 1
                last_status_code = None
                last_error = f"{type(exc).__name__}: {exc}"
                retryable = True
            else:
                if 200 <= response.status_code < 300:
                    if (
                        subscription.consecutive_failures > 0
                        or subscription.status != WebhookStatus.ACTIVE
                    ):
                        await self._safe_update_circuit(
                            subscription.id,
                            status=WebhookStatus.ACTIVE,
                            consecutive_failures=0,
                            circuit_opened_at=None,
                        )
                    WEBHOOK_DELIVERIES_TOTAL.labels(status="succeeded").inc()
                    return DeliveryResult(
                        succeeded=True,
                        status_code=response.status_code,
                    )

                failed_attempts += 1
                last_status_code = response.status_code
                last_error = f"http_{response.status_code}"
                retryable = (
                    response.status_code >= 500 or response.status_code in _RETRYABLE_STATUS_CODES
                )

            if not retryable or attempt >= (max_attempts - 1):
                break

            remaining_budget = deadline - time.monotonic()
            if remaining_budget <= 0:
                last_error = f"{last_error} (retry budget exhausted)"
                break

            WEBHOOK_DELIVERIES_TOTAL.labels(status="retrying").inc()
            exp_delay = min(self._max_backoff_sec, self._base_backoff_sec * (2**attempt))
            jittered_delay = min(
                self._max_backoff_sec,
                exp_delay * self._rng.uniform(0.75, 1.25),
                remaining_budget,
            )
            if jittered_delay > 0:
                await self._sleep(jittered_delay)

        total_failures = subscription.consecutive_failures + failed_attempts
        should_open = total_failures >= self._circuit_failure_threshold
        await self._safe_update_circuit(
            subscription.id,
            status=WebhookStatus.CIRCUIT_OPEN if should_open else WebhookStatus.ACTIVE,
            consecutive_failures=total_failures,
            circuit_opened_at=datetime.now(UTC) if should_open else None,
        )
        WEBHOOK_DELIVERIES_TOTAL.labels(
            status="circuit_open" if should_open else "failed"
        ).inc()
        logger.warning(
            "webhook_delivery_failed",
            webhook_id=str(subscription.id),
            event_id=str(event_id),
            status_code=last_status_code,
            consecutive_failures=total_failures,
            circuit_opened=should_open,
        )
        return DeliveryResult(
            succeeded=False,
            status_code=last_status_code,
            error=last_error or "delivery_failed",
        )
