"""Infra-free tests for the enterprise upgrades: tenant/key lifecycle, readiness, request IDs,
and cluster-wide SSE connection slots. Uses in-memory fakes so they run in any CI job."""

from __future__ import annotations

import asyncio
import socket
from uuid import uuid4

import httpx
import pytest
import uvicorn
from cryptography.fernet import Fernet

from api.auth import hash_api_key
from api.main import create_app
from core.config import Settings
from core.models.domain import TenantRole
from core.ports.storage import LastAdminKeyError
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter

ADMIN_KEY = "admin-test-key-0123456789abcdef"


def _settings(**overrides: object) -> Settings:
    base: dict[str, object] = {
        "WEBHOOK_ENCRYPTION_KEYS": Fernet.generate_key().decode("ascii"),
        "AUTH_MODE": "standalone",
        "INOFRA_CONTACT_EMAIL": "alerts@inofra.local",
        "SSE_MAX_CONNECTIONS_PER_TENANT": 2,
    }
    base.update(overrides)
    return Settings(**base)


@pytest.fixture
async def env():
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector = FakeVectorStoreAdapter()
    await storage.create_tenant_with_key(
        name="platform", role=TenantRole.ADMIN, key_hash=hash_api_key(ADMIN_KEY)
    )
    app = create_app(
        _settings(),
        storage=storage,
        queue=queue,
        vector_store=vector,
        embedder=FakeEmbeddingAdapter(),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield {"client": client, "storage": storage, "queue": queue, "vector": vector}


def _auth(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


async def test_tenant_onboarding_key_rotation_and_revocation(env) -> None:
    client: httpx.AsyncClient = env["client"]

    # Non-admin / unauthenticated callers are denied by default.
    assert (await client.post("/v1/admin/tenants", json={"name": "x"})).status_code == 401

    created = await client.post(
        "/v1/admin/tenants",
        json={"name": "  Acme Corp ", "llm_daily_quota": 50},
        headers=_auth(ADMIN_KEY),
    )
    assert created.status_code == 201, created.text
    body = created.json()
    tenant_id = body["tenant"]["id"]
    first_key = body["api_key_once"]
    assert first_key.startswith("inofra_") and len(first_key) > 40
    assert body["tenant"]["name"] == "Acme Corp"
    assert body["tenant"]["role"] == "tenant"
    assert "key_hash" not in body["api_key"]

    # The new tenant key works, but it is NOT admin.
    assert (await client.get("/v1/topics", headers=_auth(first_key))).status_code == 200
    forbidden = await client.get("/v1/admin/tenants", headers=_auth(first_key))
    assert forbidden.status_code == 403

    listing = await client.get("/v1/admin/tenants", headers=_auth(ADMIN_KEY))
    assert tenant_id in {t["id"] for t in listing.json()["items"]}

    # Rotation step 1: issue a second key; both keys work during the overlap window.
    rotated = await client.post(
        f"/v1/admin/tenants/{tenant_id}/keys", json={"name": "ci"}, headers=_auth(ADMIN_KEY)
    )
    assert rotated.status_code == 201
    second_key = rotated.json()["api_key_once"]
    assert second_key != first_key
    assert rotated.json()["api_key"]["role"] == "tenant"
    assert (await client.get("/v1/topics", headers=_auth(second_key))).status_code == 200

    keys = await client.get(f"/v1/admin/tenants/{tenant_id}/keys", headers=_auth(ADMIN_KEY))
    key_items = keys.json()["items"]
    assert len(key_items) == 2
    assert all("key_hash" not in k for k in key_items)
    first_key_id = next(k["id"] for k in key_items if k["name"] == "default")

    # Rotation step 2: revoke the old key -> immediately rejected; idempotent on repeat.
    revoke = await client.post(f"/v1/admin/keys/{first_key_id}/revoke", headers=_auth(ADMIN_KEY))
    assert revoke.status_code == 200
    assert revoke.json()["api_key"]["revoked_at"] is not None
    assert (await client.get("/v1/topics", headers=_auth(first_key))).status_code == 401
    assert (await client.get("/v1/topics", headers=_auth(second_key))).status_code == 200
    again = await client.post(f"/v1/admin/keys/{first_key_id}/revoke", headers=_auth(ADMIN_KEY))
    assert again.status_code == 200


async def test_admin_routes_validate_inputs_and_unknown_ids(env) -> None:
    client: httpx.AsyncClient = env["client"]
    h = _auth(ADMIN_KEY)
    assert (await client.post("/v1/admin/tenants", json={"name": ""}, headers=h)).status_code == 422
    too_big = await client.post(
        "/v1/admin/tenants", json={"name": "a", "llm_daily_quota": -1}, headers=h
    )
    assert too_big.status_code == 422
    unknown = uuid4()
    r = await client.post(f"/v1/admin/tenants/{unknown}/keys", json={"name": "k"}, headers=h)
    assert r.status_code == 404
    assert (await client.get(f"/v1/admin/tenants/{unknown}/keys", headers=h)).status_code == 404
    assert (await client.post(f"/v1/admin/keys/{unknown}/revoke", headers=h)).status_code == 404
    assert (await client.post("/v1/admin/keys/not-a-uuid/revoke", headers=h)).status_code == 422


async def test_cannot_revoke_last_admin_key_but_can_after_second_admin(env) -> None:
    client: httpx.AsyncClient = env["client"]
    storage: FakeStorageAdapter = env["storage"]
    h = _auth(ADMIN_KEY)
    admin_key = await storage.get_api_key_by_hash(hash_api_key(ADMIN_KEY))
    assert admin_key is not None

    locked = await client.post(f"/v1/admin/keys/{admin_key.id}/revoke", headers=h)
    assert locked.status_code == 409
    assert (await client.get("/v1/admin/tenants", headers=h)).status_code == 200

    # Create a second admin tenant, then the original admin key can be retired safely.
    second = await client.post(
        "/v1/admin/tenants", json={"name": "ops", "role": "admin"}, headers=h
    )
    second_admin_key = second.json()["api_key_once"]
    ok = await client.post(f"/v1/admin/keys/{admin_key.id}/revoke", headers=h)
    assert ok.status_code == 200
    assert (await client.get("/v1/admin/tenants", headers=h)).status_code == 401
    assert (
        await client.get("/v1/admin/tenants", headers=_auth(second_admin_key))
    ).status_code == 200

    # And now the survivor is the last admin key again -> protected.
    survivor = next(
        k for k in storage.api_keys.values() if k.role == TenantRole.ADMIN and not k.revoked_at
    )
    with pytest.raises(LastAdminKeyError):
        await storage.revoke_api_key(survivor.id)


async def test_readiness_reports_each_dependency(env, monkeypatch) -> None:
    client: httpx.AsyncClient = env["client"]
    ok = await client.get("/ready")
    assert ok.status_code == 200
    assert ok.json() == {
        "status": "ready",
        "checks": {"postgres": "ok", "redis": "ok", "qdrant": "ok"},
    }

    async def _boom() -> None:
        raise ConnectionError("redis down: secret-host:6379")

    async def _hang() -> None:
        await asyncio.sleep(30)

    monkeypatch.setattr(env["queue"], "ping", _boom)
    monkeypatch.setattr(env["vector"], "ping", _hang)
    monkeypatch.setattr(env["storage"], "ping", _hang)

    # Patch the timeout on the live settings object so the hang check finishes fast.
    services = client._transport.app.state.services  # type: ignore[attr-defined]
    services.settings = services.settings.model_copy(update={"READINESS_TIMEOUT_SEC": 0.05})

    loop = asyncio.get_running_loop()
    start = loop.time()
    bad = await client.get("/ready")
    elapsed = loop.time() - start
    assert bad.status_code == 503
    assert bad.json()["checks"] == {"postgres": "fail", "redis": "fail", "qdrant": "fail"}
    assert "secret-host" not in bad.text  # never leak infra details to anonymous callers
    assert elapsed < 2.0  # checks run concurrently and are bounded by the timeout

    # Liveness is independent of dependencies.
    assert (await client.get("/health")).status_code == 200


async def test_request_id_is_propagated_or_generated(env) -> None:
    client: httpx.AsyncClient = env["client"]
    r = await client.get("/health", headers={"X-Request-ID": "abc-123.trace:1"})
    assert r.headers["x-request-id"] == "abc-123.trace:1"

    generated = await client.get("/health")
    assert len(generated.headers["x-request-id"]) == 32

    # Log-injection attempt / oversized ids are replaced, not echoed.
    evil = await client.get("/health", headers={"X-Request-ID": "x" * 500})
    assert evil.headers["x-request-id"] != "x" * 500
    evil2 = await client.get("/health", headers={"X-Request-ID": "bad id\tinjected"})
    assert evil2.headers["x-request-id"] != "bad id\tinjected"

    # Error responses carry it too.
    unauth = await client.get("/v1/topics", headers={"X-Request-ID": "req-401"})
    assert unauth.status_code == 401
    assert unauth.headers["x-request-id"] == "req-401"


async def test_sse_slots_are_capped_per_tenant_and_released() -> None:
    queue = FakeQueueAdapter()
    tenant_a, tenant_b = uuid4(), uuid4()
    assert await queue.acquire_sse_slot(tenant_a, "c1", max_connections=2, ttl_sec=30)
    assert await queue.acquire_sse_slot(tenant_a, "c2", max_connections=2, ttl_sec=30)
    assert not await queue.acquire_sse_slot(tenant_a, "c3", max_connections=2, ttl_sec=30)
    # Other tenants are unaffected.
    assert await queue.acquire_sse_slot(tenant_b, "c1", max_connections=2, ttl_sec=30)
    await queue.release_sse_slot(tenant_a, "c1")
    assert await queue.acquire_sse_slot(tenant_a, "c3", max_connections=2, ttl_sec=30)
    # Releasing an unknown slot is a harmless no-op.
    await queue.release_sse_slot(tenant_a, "never-existed")


async def test_sse_stream_enforces_cluster_cap_via_queue_slots(env) -> None:
    client: httpx.AsyncClient = env["client"]
    queue: FakeQueueAdapter = env["queue"]
    storage: FakeStorageAdapter = env["storage"]
    admin_key = await storage.get_api_key_by_hash(hash_api_key(ADMIN_KEY))
    assert admin_key is not None

    # Simulate 2 live connections held by OTHER API replicas (cap is 2 in these settings).
    for conn in ("replica-a", "replica-b"):
        assert await queue.acquire_sse_slot(
            admin_key.tenant_id, conn, max_connections=2, ttl_sec=60
        )

    ticket = (await client.post("/v1/events/ticket", headers=_auth(ADMIN_KEY))).json()["ticket"]
    blocked = await client.get(f"/v1/events/stream?ticket={ticket}")
    assert blocked.status_code == 429

    # Once a replica releases its slot, a new stream is admitted. httpx's ASGITransport buffers
    # whole responses, so the live stream must go over a real uvicorn socket.
    await queue.release_sse_slot(admin_key.tenant_id, "replica-a")
    ticket2 = (await client.post("/v1/events/ticket", headers=_auth(ADMIN_KEY))).json()["ticket"]
    app = client._transport.app  # type: ignore[attr-defined]
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(16)
    port = sock.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(
            app, host="127.0.0.1", port=port, http="h11", lifespan="off", log_level="warning"
        )
    )
    serve_task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:
        await asyncio.sleep(0.02)
    try:
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", timeout=10.0, trust_env=False
        ) as tcp_client:
            async with tcp_client.stream("GET", f"/v1/events/stream?ticket={ticket2}") as resp:
                assert resp.status_code == 200
                assert len(queue.sse_slots[admin_key.tenant_id]) == 2  # replica-b + this one
                async for line in resp.aiter_lines():
                    assert line.startswith(": connected")
                    break

        # Closing the stream releases its slot (only replica-b remains).
        for _ in range(150):
            if set(queue.sse_slots[admin_key.tenant_id]) == {"replica-b"}:
                break
            await asyncio.sleep(0.02)
        assert set(queue.sse_slots[admin_key.tenant_id]) == {"replica-b"}
    finally:
        server.should_exit = True
        await serve_task
        sock.close()


async def test_sse_slots_expire_when_a_replica_crashes() -> None:
    """A replica that dies without releasing must not lock the tenant out forever."""
    queue = FakeQueueAdapter()
    tenant = uuid4()
    assert await queue.acquire_sse_slot(tenant, "dead", max_connections=1, ttl_sec=1)
    assert not await queue.acquire_sse_slot(tenant, "new", max_connections=1, ttl_sec=1)
    await asyncio.sleep(1.1)
    assert await queue.acquire_sse_slot(tenant, "new", max_connections=1, ttl_sec=1)
