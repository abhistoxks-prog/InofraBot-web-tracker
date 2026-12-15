"""Tests for v2 production upgrades: half-open circuit breaker, internal webhook allowlist,
Playwright guardrails, idempotent/batch /v1/track, unified 'all' runner, SSE core module, and SDK.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from api.auth import hash_api_key
from api.main import create_app
from core.config import Settings
from core.models.domain import (
    DetectionLayer,
    Source,
    SourceStatus,
    StoryEventType,
    Tenant,
    TenantRole,
    TrackingMode,
    WebhookStatus,
    WebhookSubscription,
)
from core.normalization.sse import SSEParser, parse_stream_payload_to_sightings
from integrations.delivery.webhook import WebhookDispatcher, compute_hmac_signature
from integrations.http.browser import PlaywrightBrowserAdapter
from integrations.http.ssrf import SSRFError, validate_safe_url
from sdk.python.client import verify_webhook_signature
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter
from workers.runner import build_all_workers_runtime, build_arg_parser


def _make_settings(**overrides: object) -> Settings:
    key = Fernet.generate_key().decode("ascii")
    defaults: dict[str, object] = {
        "DATABASE_URL": "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra",
        "REDIS_URL": "redis://localhost:6379/0",
        "QDRANT_URL": "http://localhost:6333",
        "WEBHOOK_ENCRYPTION_KEYS": key,
        "AUTH_MODE": "standalone",
        "INOFRA_CONTACT_EMAIL": "test@inofra.local",
        "PUBLIC_BASE_URL": "http://localhost:8000",
    }
    defaults.update(overrides)
    return Settings(**defaults)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# 1. Opt-in Internal Webhook Host Allowlist (Fail-Closed by Default)
# ---------------------------------------------------------------------------


def test_ssrf_internal_allowlist_is_fail_closed_and_scoped() -> None:
    def _fake_resolver(host: str, _port: int) -> list[str]:
        mapping = {
            "inofra-backend": ["172.18.0.5"],
            "localhost": ["127.0.0.1"],
            "metadata.internal": ["169.254.169.254"],
        }
        return mapping[host]

    # Fail-closed by default
    with pytest.raises(SSRFError):
        validate_safe_url("http://inofra-backend:8080/webhooks/tracker", resolver=_fake_resolver)

    # Explicitly allowlisted internal host passes and pins resolved IP
    target = validate_safe_url(
        "http://inofra-backend:8080/webhooks/tracker",
        resolver=_fake_resolver,
        allowed_internal_hosts={"inofra-backend"},
    )
    assert target.host == "inofra-backend"
    assert target.resolved_ip == "172.18.0.5"
    assert target.port == 8080

    # Non-allowlisted metadata IP is STILL blocked
    with pytest.raises(SSRFError):
        validate_safe_url(
            "http://metadata.internal/latest/meta-data/",
            resolver=_fake_resolver,
            allowed_internal_hosts={"inofra-backend"},
        )

    # Embedded credentials STILL blocked even for allowlisted hosts
    with pytest.raises(SSRFError):
        validate_safe_url(
            "http://user:pass@inofra-backend:8080/webhooks/tracker",
            resolver=_fake_resolver,
            allowed_internal_hosts={"inofra-backend"},
        )


# ---------------------------------------------------------------------------
# 2. Half-Open Webhook Circuit Breaker Auto-Recovery
# ---------------------------------------------------------------------------


async def test_webhook_half_open_circuit_recovers_after_cooldown() -> None:
    storage = FakeStorageAdapter()
    now = datetime.now(UTC)
    sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=uuid4(),
        target_url="https://hooks.example.com/inofra",
        secret_encrypted=storage.encrypt_secret("super-secret"),
        event_types=[StoryEventType.NEW_STORY],
        status=WebhookStatus.CIRCUIT_OPEN,
        consecutive_failures=5,
        circuit_opened_at=now - timedelta(seconds=60),
        created_at=now - timedelta(hours=1),
    )
    await storage.create_webhook(sub)

    fake_http = AsyncMock()
    fake_http.request.return_value = MagicMock(status_code=200)

    dispatcher = WebhookDispatcher(
        http_client=fake_http,
        storage=storage,
        circuit_cooldown_sec=300.0,
    )

    # Within cooldown -> blocked immediately without hitting HTTP
    blocked = await dispatcher.dispatch(
        sub, event_id=uuid4(), event_type="NEW_STORY", payload={"ok": True}
    )
    assert blocked.succeeded is False
    assert blocked.error == "webhook_circuit_open"
    fake_http.request.assert_not_awaited()

    # After cooldown -> half-open probe succeeds and resets circuit to ACTIVE
    expired_sub = sub.model_copy(update={"circuit_opened_at": now - timedelta(seconds=400)})
    await storage.update_webhook_circuit(
        sub.id,
        status=WebhookStatus.CIRCUIT_OPEN,
        consecutive_failures=5,
        circuit_opened_at=expired_sub.circuit_opened_at,
    )
    recovered = await dispatcher.dispatch(
        expired_sub, event_id=uuid4(), event_type="NEW_STORY", payload={"ok": True}
    )
    assert recovered.succeeded is True
    assert recovered.status_code == 200
    fake_http.request.assert_awaited_once()

    updated = (await storage.list_webhooks(sub.tenant_id))[0]
    assert updated.status == WebhookStatus.ACTIVE
    assert updated.consecutive_failures == 0
    assert updated.circuit_opened_at is None


async def test_webhook_half_open_probe_failure_reopens_without_retry_storm() -> None:
    storage = FakeStorageAdapter()
    now = datetime.now(UTC)
    sub = WebhookSubscription(
        id=uuid4(),
        tenant_id=uuid4(),
        target_url="https://hooks.example.com/inofra",
        secret_encrypted=storage.encrypt_secret("super-secret"),
        event_types=[StoryEventType.NEW_STORY],
        status=WebhookStatus.CIRCUIT_OPEN,
        consecutive_failures=5,
        circuit_opened_at=now - timedelta(seconds=600),
        created_at=now - timedelta(hours=1),
    )
    await storage.create_webhook(sub)

    fake_http = AsyncMock()
    fake_http.request.return_value = MagicMock(status_code=503)

    dispatcher = WebhookDispatcher(
        http_client=fake_http,
        storage=storage,
        max_retries=5,
        circuit_cooldown_sec=300.0,
    )
    res = await dispatcher.dispatch(
        sub, event_id=uuid4(), event_type="NEW_STORY", payload={"ok": False}
    )
    assert res.succeeded is False
    assert res.status_code == 503
    # Only 1 probe attempt during half-open (no 6-attempt retry storm)
    assert fake_http.request.await_count == 1


# ---------------------------------------------------------------------------
# 3. API Routes: Webhook Reset, Idempotent /v1/track, and /v1/track/batch
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _build_authed_client(
    *, settings: Settings | None = None
) -> AsyncIterator[tuple[httpx.AsyncClient, FakeStorageAdapter, Tenant, dict[str, str]]]:
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()
    raw_key = "inofra_test_key_v2"
    tenant, _api_key = await storage.create_tenant_with_key(
        name="Inofra",
        role=TenantRole.ADMIN,
        key_hash=hash_api_key(raw_key),
        llm_daily_quota=50,
    )
    app = create_app(
        settings=settings or _make_settings(),
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=embedder,
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client, storage, tenant, {"Authorization": f"Bearer {raw_key}"}


async def test_webhook_reset_endpoint_reactivates_circuit_open_webhook() -> None:
    async with _build_authed_client() as (client, storage, tenant, headers):
        now = datetime.now(UTC)
        sub = await storage.create_webhook(
            WebhookSubscription(
                id=uuid4(),
                tenant_id=tenant.id,
                target_url="https://hooks.example.com/inofra",
                secret_encrypted=storage.encrypt_secret("secret123"),
                event_types=[StoryEventType.NEW_STORY],
                status=WebhookStatus.CIRCUIT_OPEN,
                consecutive_failures=7,
                circuit_opened_at=now,
                created_at=now,
            )
        )
        resp = await client.post(f"/v1/webhooks/{sub.id}/reset", headers=headers)
        assert resp.status_code == 200
        body = resp.json()["webhook"]
        assert body["status"] == "ACTIVE"
        assert body["consecutive_failures"] == 0
        assert body["circuit_opened_at"] is None


async def test_unified_track_idempotency_and_batch_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import api.routes.manager as manager_routes

    async def _fake_validate(url: str, **_kwargs: object) -> object:
        if "127.0.0.1" in url or "blocked.local" in url:
            raise SSRFError("blocked")
        return MagicMock()

    monkeypatch.setattr(manager_routes, "async_validate_safe_url", _fake_validate)

    async with _build_authed_client() as (client, storage, tenant, headers):
        payload = {
            "prompt": "OpenAI API pricing and model launches",
            "target": "https://openai.com/news/rss.xml",
            "lookback_hours": 24,
        }
        r1 = await client.post(
            "/v1/track",
            json=payload,
            headers={**headers, "Idempotency-Key": "stream:42:openai"},
        )
        assert r1.status_code == 201
        r2 = await client.post(
            "/v1/track",
            json=payload,
            headers={**headers, "Idempotency-Key": "stream:42:openai"},
        )
        assert r2.status_code == 201
        assert r1.json()["topic"]["id"] == r2.json()["topic"]["id"]
        assert len(await storage.list_topics(tenant.id)) == 1

        # Batch track: 1 valid + 1 SSRF-blocked -> isolates error cleanly
        batch_resp = await client.post(
            "/v1/track/batch",
            json={
                "items": [
                    {"prompt": "Anthropic releases", "target": "https://anthropic.com/news"},
                    {"prompt": "Internal probe", "target": "http://127.0.0.1:8080/secret"},
                ]
            },
            headers=headers,
        )
        assert batch_resp.status_code == 201
        batch_data = batch_resp.json()
        assert len(batch_data["results"]) == 1
        assert len(batch_data["errors"]) == 1
        assert batch_data["errors"][0]["index"] == 1


# ---------------------------------------------------------------------------
# 4. Playwright Browser Guardrails & Asset Blocking
# ---------------------------------------------------------------------------


async def test_playwright_render_route_guard_blocks_heavy_assets() -> None:
    adapter = PlaywrightBrowserAdapter(
        max_concurrent_pages=2,
        max_pages_before_recycle=10,
        block_heavy_assets=True,
    )
    route = AsyncMock()
    route.request = MagicMock(resource_type="image", url="https://cdn.example.com/hero.png")
    await adapter._render_route_guard(route)
    route.abort.assert_awaited_once_with("blockedbyclient")


# ---------------------------------------------------------------------------
# 5. Unified 'all' Worker Runner
# ---------------------------------------------------------------------------


async def test_runner_all_mode_cli_and_shared_runtime() -> None:
    parser = build_arg_parser()
    parsed = parser.parse_args(["all", "--roles", "delivery,manager", "--consumer-name", "inofra"])
    assert parsed.role == "all"
    assert parsed.roles == "delivery,manager"

    settings = _make_settings(WEBHOOK_ALLOWED_INTERNAL_HOSTS="localhost,inofra-backend")
    multi = build_all_workers_runtime(
        roles=("delivery", "manager"),
        settings=settings,
        consumer_prefix="test",
    )
    try:
        assert [rt.role for rt in multi.runtimes] == ["delivery", "manager"]
        for rt in multi.runtimes:
            rt.worker.run_forever = AsyncMock()  # type: ignore[method-assign]
        stop = asyncio.Event()
        stop.set()
        await multi.run(stop)
        for rt in multi.runtimes:
            rt.worker.run_forever.assert_awaited_once()
    finally:
        await multi.close()


# ---------------------------------------------------------------------------
# 6. Core SSE Parser & Python SDK HMAC Verifier
# ---------------------------------------------------------------------------


def test_core_sse_parser_and_sdk_hmac_verification() -> None:
    parser = SSEParser()
    events = parser.feed(b'id: 42\nevent: update\ndata: {"title":"New GPU","url":"https://a.com/1"}\n\n')
    assert len(events) == 1
    assert events[0].id == "42"

    source = Source(
        id=uuid4(),
        name="Stream",
        canonical_base_url="https://a.com/stream",
        domain="a.com",
        tracking_mode=TrackingMode.FEED_DISCOVERY,
        active_method=DetectionLayer.L1_STREAM,
        status=SourceStatus.HEALTHY,
        created_at=datetime.now(UTC),
    )
    sightings = parse_stream_payload_to_sightings(
        source, events[0].data, event_name=events[0].event
    )
    assert len(sightings) == 1
    assert sightings[0].title == "New GPU"

    # SDK HMAC verification matches WebhookDispatcher signature format
    body = b'{"event_type":"NEW_STORY","id":"abc"}'
    ts = "1700000000"
    sig = compute_hmac_signature("my-secret", ts, body)
    assert verify_webhook_signature(
        secret="my-secret",
        raw_body=body,
        signature_header=sig,
        timestamp_header=ts,
        now_epoch_sec=1700000010,
    )
    assert not verify_webhook_signature(
        secret="my-secret",
        raw_body=b'{"event_type":"TAMPERED"}',
        signature_header=sig,
        timestamp_header=ts,
        now_epoch_sec=1700000010,
    )
    assert not verify_webhook_signature(
        secret="my-secret",
        raw_body=body,
        signature_header=sig,
        timestamp_header=ts,
        now_epoch_sec=1700001000,  # Outside 300s skew
    )
