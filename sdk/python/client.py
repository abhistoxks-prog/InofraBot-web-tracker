"""Async Python SDK & HMAC webhook verifier for Inofra Web-Tracker."""

from __future__ import annotations

import hashlib
import hmac
import time
from typing import Any

import httpx


def verify_webhook_signature(
    *,
    secret: str,
    raw_body: bytes | str,
    signature_header: str | None,
    timestamp_header: str | None,
    max_skew_sec: int = 300,
    now_epoch_sec: int | None = None,
) -> bool:
    """Verify inbound `X-Inofra-Signature` + `X-Inofra-Timestamp` headers in constant time."""
    if not secret or not signature_header or not timestamp_header:
        return False
    try:
        ts = int(timestamp_header.strip())
    except ValueError:
        return False

    ref_now = now_epoch_sec if now_epoch_sec is not None else int(time.time())
    if abs(ref_now - ts) > max_skew_sec:
        return False

    body_bytes = raw_body.encode("utf-8") if isinstance(raw_body, str) else raw_body
    signed = f"{ts}.".encode() + body_bytes
    expected = f"sha256={hmac.new(secret.encode('utf-8'), signed, hashlib.sha256).hexdigest()}"
    return hmac.compare_digest(expected, signature_header.strip())


class InofraWebTrackerClient:
    """Plug-and-play async HTTP client supporting standalone Bearer and gateway HMAC auth."""

    def __init__(
        self,
        base_url: str,
        *,
        api_key: str | None = None,
        gateway_secret: str | None = None,
        tenant_id: str | None = None,
        tenant_role: str = "MEMBER",
        timeout_sec: float = 15.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if not api_key and not (gateway_secret and tenant_id):
            raise ValueError("Provide either api_key or (gateway_secret + tenant_id)")
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._gateway_secret = gateway_secret
        self._tenant_id = tenant_id
        self._tenant_role = tenant_role
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(timeout=timeout_sec)

    async def __aenter__(self) -> InofraWebTrackerClient:
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _auth_headers(self) -> dict[str, str]:
        if self._api_key:
            return {"Authorization": f"Bearer {self._api_key}"}
        assert self._gateway_secret and self._tenant_id
        ts = str(int(time.time()))
        sig = hmac.new(
            self._gateway_secret.encode("utf-8"),
            f"{ts}.{self._tenant_id}.{self._tenant_role}".encode(),
            hashlib.sha256,
        ).hexdigest()
        return {
            "X-Tenant-Id": self._tenant_id,
            "X-Tenant-Role": self._tenant_role,
            "X-Gateway-Timestamp": ts,
            "X-Gateway-Signature": sig,
        }

    async def track(
        self,
        *,
        prompt: str,
        target: str,
        lookback_hours: int = 24,
        mode: str = "AUTO",
        idempotency_key: str | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        headers = self._auth_headers()
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        payload = {
            "prompt": prompt,
            "target": target,
            "lookback_hours": lookback_hours,
            "mode": mode,
            **extra,
        }
        resp = await self._client.post(f"{self._base_url}/v1/track", json=payload, headers=headers)
        resp.raise_for_status()
        return dict(resp.json())

    async def batch_track(self, items: list[dict[str, Any]]) -> dict[str, Any]:
        resp = await self._client.post(
            f"{self._base_url}/v1/track/batch",
            json={"items": items},
            headers=self._auth_headers(),
        )
        resp.raise_for_status()
        return dict(resp.json())

    async def register_webhook(
        self,
        *,
        target_url: str,
        secret: str,
        event_types: list[str] | None = None,
        topic_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"target_url": target_url, "secret": secret}
        if event_types is not None:
            payload["event_types"] = event_types
        if topic_ids is not None:
            payload["topic_ids"] = topic_ids
        resp = await self._client.post(
            f"{self._base_url}/v1/webhooks", json=payload, headers=self._auth_headers()
        )
        resp.raise_for_status()
        return dict(resp.json())

    async def reset_webhook(self, webhook_id: str) -> dict[str, Any]:
        resp = await self._client.post(
            f"{self._base_url}/v1/webhooks/{webhook_id}/reset",
            headers=self._auth_headers(),
        )
        resp.raise_for_status()
        return dict(resp.json())

    async def test_webhook(self, webhook_id: str) -> dict[str, Any]:
        resp = await self._client.post(
            f"{self._base_url}/v1/webhooks/{webhook_id}/test",
            headers=self._auth_headers(),
        )
        resp.raise_for_status()
        return dict(resp.json())
