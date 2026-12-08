"""Security, tenancy, and REST/SSE functional tests for the M10a Control Plane API."""

from __future__ import annotations

import ast
import asyncio
import hashlib
import hmac
import json
import os
import socket
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import httpx
import pytest
import redis.asyncio as aioredis
import uvicorn
from cryptography.fernet import Fernet
from qdrant_client.models import PointIdsList

from core.config import Settings
from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    AlertFeedbackType,
    DomainSection,
    MappingStatus,
    ScrapeTrigger,
    SourceStatus,
    StoryEventType,
    TenantRole,
    TopicStatus,
    TrackingMode,
    VerifiedMatchEvent,
    WebSubPendingIntent,
)
from core.models.events import MatchEventMessage
from integrations.queue.redis_streams import RedisStreamsQueueAdapter
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import TOPICS_COLLECTION, QdrantVectorAdapter
from tests.fakes.ml import FakeEmbeddingAdapter

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://localhost:6333")
REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_settings(**overrides: object) -> Settings:
    fernet_key = Fernet.generate_key().decode("ascii")
    defaults: dict[str, object] = {
        "DATABASE_URL": DATABASE_URL,
        "REDIS_URL": REDIS_URL,
        "QDRANT_URL": QDRANT_URL,
        "AUTH_MODE": "standalone",
        "GATEWAY_SHARED_SECRET": "",
        "WEBHOOK_ENCRYPTION_KEYS": fernet_key,
        "BOOTSTRAP_ADMIN_API_KEY": "",
        "PUBLIC_BASE_URL": "http://localhost:8000",
        "INOFRA_CONTACT_EMAIL": "alerts@inofra.local",
        "METRICS_BEARER_TOKEN": "",
        "CORS_ORIGINS": "http://localhost:5173",
        "GEMINI_API_KEY": "",
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _gateway_headers(
    secret: str,
    *,
    tenant_id: UUID | str,
    role: str,
    timestamp: int | None = None,
) -> dict[str, str]:
    ts = int(time.time()) if timestamp is None else timestamp
    msg = f"{ts}.{tenant_id}.{role}".encode()
    sig = hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return {
        "X-Tenant-Id": str(tenant_id),
        "X-Tenant-Role": role,
        "X-Gateway-Timestamp": str(ts),
        "X-Gateway-Signature": sig,
    }


@pytest.fixture
async def infra_deps():
    """Real Postgres + Redis + Qdrant adapters without truncating shared state."""
    settings = _make_settings()
    storage = PostgresStorageAdapter(DATABASE_URL, encryption_keys=settings.WEBHOOK_ENCRYPTION_KEYS)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)
    queue = RedisStreamsQueueAdapter(redis_client)
    vector_store = QdrantVectorAdapter(QDRANT_URL)
    await vector_store.ensure_collections(CENTROID_DIM)
    embedder = FakeEmbeddingAdapter()
    try:
        yield {
            "settings": settings,
            "storage": storage,
            "redis": redis_client,
            "queue": queue,
            "vector_store": vector_store,
            "embedder": embedder,
        }
    finally:
        await vector_store.close()
        await queue.close()
        await redis_client.aclose()
        await storage.close()


async def _create_tenant(
    storage: PostgresStorageAdapter,
    *,
    role: TenantRole = TenantRole.TENANT,
    prefix: str = "tenant",
) -> tuple[UUID, str]:
    raw_key = f"inofra_test_{prefix}_{uuid4().hex}"
    key_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    tenant, _ = await storage.create_tenant_with_key(
        name=f"{prefix}-{uuid4().hex[:8]}",
        role=role,
        key_hash=key_hash,
        key_name=f"key-{uuid4().hex[:8]}",
    )
    return tenant.id, raw_key


# ---------------------------------------------------------------------------
# 1. Lean API Import Boundary Audit
# ---------------------------------------------------------------------------


def test_api_package_does_not_import_playwright_or_reranker() -> None:
    api_dir = REPO_ROOT / "api"
    py_files = sorted(api_dir.rglob("*.py"))
    assert py_files, "Expected Python modules under api/"

    forbidden_modules = {
        "playwright",
        "integrations.http.browser",
        "integrations.ml.onnx_reranker",
    }
    forbidden_names = {"PlaywrightBrowserAdapter", "OnnxRerankerAdapter"}

    for py_file in py_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    for mod in forbidden_modules:
                        assert alias.name != mod and not alias.name.startswith(f"{mod}."), (
                            f"{py_file} imports forbidden module {alias.name}"
                        )
            elif isinstance(node, ast.ImportFrom):
                mod_name = node.module or ""
                for mod in forbidden_modules:
                    assert mod_name != mod and not mod_name.startswith(f"{mod}."), (
                        f"{py_file} imports from forbidden module {mod_name}"
                    )
                for alias in node.names:
                    assert alias.name not in forbidden_names, (
                        f"{py_file} imports forbidden symbol {alias.name}"
                    )


# ---------------------------------------------------------------------------
# 2. Health, Metrics & CORS
# ---------------------------------------------------------------------------


async def test_health_metrics_auth_and_cors(infra_deps) -> None:
    from api.main import create_app

    open_settings = _make_settings(
        WEBHOOK_ENCRYPTION_KEYS=infra_deps["settings"].WEBHOOK_ENCRYPTION_KEYS,
        METRICS_BEARER_TOKEN="",
        CORS_ORIGINS="http://localhost:5173",
    )
    open_app = create_app(
        open_settings,
        storage=infra_deps["storage"],
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=open_app), base_url="http://test"
    ) as client:
        h_resp = await client.get("/health")
        assert h_resp.status_code == 200
        assert h_resp.json() == {"status": "ok", "auth_mode": "standalone"}

        m_resp = await client.get("/metrics")
        assert m_resp.status_code == 200
        assert "inofra_" in m_resp.text

        cors_ok = await client.options(
            "/v1/topics",
            headers={
                "Origin": "http://localhost:5173",
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "Authorization, Content-Type",
            },
        )
        assert cors_ok.status_code == 200
        assert cors_ok.headers.get("access-control-allow-origin") == "http://localhost:5173"
        allow_headers = cors_ok.headers.get("access-control-allow-headers", "").lower()
        assert "authorization" in allow_headers
        assert "content-type" in allow_headers

        cors_bad = await client.options(
            "/v1/topics",
            headers={
                "Origin": "https://evil.example",
                "Access-Control-Request-Method": "GET",
            },
        )
        assert "access-control-allow-origin" not in cors_bad.headers

    protected_settings = _make_settings(
        WEBHOOK_ENCRYPTION_KEYS=infra_deps["settings"].WEBHOOK_ENCRYPTION_KEYS,
        METRICS_BEARER_TOKEN="metrics-secret-token",
    )
    protected_app = create_app(
        protected_settings,
        storage=infra_deps["storage"],
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=protected_app), base_url="http://test"
    ) as client:
        assert (await client.get("/metrics")).status_code == 401
        assert (
            await client.get("/metrics", headers={"Authorization": "Bearer wrong"})
        ).status_code == 401
        ok = await client.get(
            "/metrics", headers={"Authorization": "Bearer metrics-secret-token"}
        )
        assert ok.status_code == 200


# ---------------------------------------------------------------------------
# 3. Standalone Auth, Gateway HMAC Auth & Bootstrap Idempotency
# ---------------------------------------------------------------------------


async def test_standalone_auth_ignores_gateway_headers(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    tenant_id, tenant_key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="sa")
    other_id, _ = await _create_tenant(storage, role=TenantRole.ADMIN, prefix="other")

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Deny by default
        assert (await client.get("/v1/topics")).status_code == 401
        assert (
            await client.get("/v1/topics", headers={"Authorization": "Bearer bogus-key"})
        ).status_code == 401

        # Spoofed gateway headers alongside valid tenant Bearer key MUST be ignored
        spoofed_headers = {
            "Authorization": f"Bearer {tenant_key}",
            "X-Tenant-Id": str(other_id),
            "X-Tenant-Role": "admin",
            "X-Gateway-Timestamp": str(int(time.time())),
            "X-Gateway-Signature": "0" * 64,
        }
        assert (await client.get("/v1/admin/dlq", headers=spoofed_headers)).status_code == 403

        create_resp = await client.post(
            "/v1/topics",
            headers=spoofed_headers,
            json={"name": f"Topic-{uuid4().hex[:6]}", "prompt": "Semiconductor wafer news"},
        )
        assert create_resp.status_code == 201
        assert UUID(create_resp.json()["topic"]["tenant_id"]) == tenant_id


async def test_gateway_hmac_auth_validation_and_skew(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    tenant_id, _ = await _create_tenant(storage, role=TenantRole.TENANT, prefix="gw-t")
    admin_id, _ = await _create_tenant(storage, role=TenantRole.ADMIN, prefix="gw-a")

    secret = "super-secret-gateway-hmac-key"
    gw_settings = _make_settings(
        WEBHOOK_ENCRYPTION_KEYS=infra_deps["settings"].WEBHOOK_ENCRYPTION_KEYS,
        AUTH_MODE="gateway",
        GATEWAY_SHARED_SECRET=secret,
    )
    app = create_app(
        gw_settings,
        storage=storage,
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/v1/topics")).status_code == 401

        bad_sig = _gateway_headers(secret, tenant_id=tenant_id, role="tenant")
        bad_sig["X-Gateway-Signature"] = "f" * 64
        assert (await client.get("/v1/topics", headers=bad_sig)).status_code == 401

        stale_past = _gateway_headers(
            secret, tenant_id=tenant_id, role="tenant", timestamp=int(time.time()) - 301
        )
        assert (await client.get("/v1/topics", headers=stale_past)).status_code == 401

        stale_future = _gateway_headers(
            secret, tenant_id=tenant_id, role="tenant", timestamp=int(time.time()) + 301
        )
        assert (await client.get("/v1/topics", headers=stale_future)).status_code == 401

        bad_role = _gateway_headers(secret, tenant_id=tenant_id, role="superuser")
        assert (await client.get("/v1/topics", headers=bad_role)).status_code == 401

        valid_tenant = _gateway_headers(secret, tenant_id=tenant_id, role="tenant")
        assert (await client.get("/v1/topics", headers=valid_tenant)).status_code == 200
        assert (await client.get("/v1/admin/dlq", headers=valid_tenant)).status_code == 403

        valid_admin = _gateway_headers(secret, tenant_id=admin_id, role="admin")
        assert (await client.get("/v1/admin/dlq", headers=valid_admin)).status_code == 200


async def test_bootstrap_admin_is_idempotent(infra_deps) -> None:
    from api.bootstrap import bootstrap_admin_if_configured
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    bootstrap_key = f"inofra_bootstrap_{uuid4().hex}"
    settings = _make_settings(
        WEBHOOK_ENCRYPTION_KEYS=infra_deps["settings"].WEBHOOK_ENCRYPTION_KEYS,
        BOOTSTRAP_ADMIN_API_KEY=bootstrap_key,
    )

    first = await bootstrap_admin_if_configured(storage, settings)
    second = await bootstrap_admin_if_configured(storage, settings)
    assert first is not None
    assert second is not None
    assert first.id == second.id
    assert first.tenant_id == second.tenant_id
    assert first.role == TenantRole.ADMIN

    app = create_app(
        settings,
        storage=storage,
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        dlq_resp = await client.get(
            "/v1/admin/dlq", headers={"Authorization": f"Bearer {bootstrap_key}"}
        )
        assert dlq_resp.status_code == 200


# ---------------------------------------------------------------------------
# 4. Cross-Tenant Domain & Source Isolation (Review Focus #10)
# ---------------------------------------------------------------------------


async def test_cross_tenant_domain_source_isolation(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    embedder: FakeEmbeddingAdapter = infra_deps["embedder"]
    vector_store: QdrantVectorAdapter = infra_deps["vector_store"]

    tenant_a, key_a = await _create_tenant(storage, role=TenantRole.TENANT, prefix="ta")
    tenant_b, key_b = await _create_tenant(storage, role=TenantRole.TENANT, prefix="tb")
    _, key_admin = await _create_tenant(storage, role=TenantRole.ADMIN, prefix="adm")

    headers_a = {"Authorization": f"Bearer {key_a}"}
    headers_b = {"Authorization": f"Bearer {key_b}"}
    headers_admin = {"Authorization": f"Bearer {key_admin}"}

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=infra_deps["queue"],
        vector_store=vector_store,
        embedder=embedder,
    )

    now = datetime.now(UTC)
    unique_dom = f"iso-{uuid4().hex[:8]}.com"
    domain, _ = await storage.get_or_create_domain(unique_dom)
    domain = await storage.update_domain(
        domain.model_copy(update={"mapping_status": MappingStatus.MAPPED, "last_mapped_at": now})
    )
    press_sec, careers_sec = await storage.upsert_domain_sections(
        domain.id,
        [
            DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url=f"https://{unique_dom}/press",
                url_prefix="/press",
                section_title="Semiconductor Press Releases",
                category="news",
                semantic_summary="Semiconductor Press Releases semiconductor fab news",
                created_at=now,
            ),
            DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url=f"https://{unique_dom}/careers",
                url_prefix="/careers",
                section_title="Careers and Hiring",
                category="careers",
                semantic_summary="Careers and Hiring job openings recruiting",
                created_at=now,
            ),
        ],
    )
    sec_vecs = await embedder.embed_texts(
        [press_sec.semantic_summary, careers_sec.semantic_summary]
    )
    await vector_store.upsert_domain_section_vectors(
        [
            (press_sec.id, domain.id, sec_vecs[0], {"section_title": press_sec.section_title}),
            (careers_sec.id, domain.id, sec_vecs[1], {"section_title": careers_sec.section_title}),
        ]
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Tenant A creates private L1_WEBHOOK source
        priv_url = f"https://93.184.216.34/hooks/{uuid4().hex}"
        src_resp = await client.post(
            "/v1/sources",
            headers=headers_a,
            json={"url": priv_url, "name": "Tenant A Private Hook", "l1_mode": "WEBHOOK"},
        )
        assert src_resp.status_code == 201
        src_data = src_resp.json()
        assert src_data["ingest_secret_once"]
        assert "ingest_secret_encrypted" not in src_data["source"]
        priv_source_id = src_data["source"]["id"]

        # Tenant B cannot list, fetch, or subscribe to Tenant A's private source
        list_b = await client.get("/v1/sources", headers=headers_b)
        assert list_b.status_code == 200
        assert priv_source_id not in {s["id"] for s in list_b.json()["items"]}
        get_priv = await client.get(f"/v1/sources/{priv_source_id}", headers=headers_b)
        assert get_priv.status_code == 404

        # Tenant A & Tenant B create topics
        ta_resp = await client.post(
            "/v1/topics",
            headers=headers_a,
            json={"name": "Semiconductor Fab", "prompt": "Semiconductor Press Releases fab news"},
        )
        assert ta_resp.status_code == 201
        topic_a_id = ta_resp.json()["topic"]["id"]

        tb_resp = await client.post(
            "/v1/topics",
            headers=headers_b,
            json={"name": "Job Openings", "prompt": "Careers and Hiring job openings recruiting"},
        )
        assert tb_resp.status_code == 201
        topic_b_id = tb_resp.json()["topic"]["id"]

        sub_priv = await client.post(
            f"/v1/topics/{topic_b_id}/subscriptions",
            headers=headers_b,
            json={"source_id": priv_source_id},
        )
        assert sub_priv.status_code in {403, 404}

        # Tenant A subscribes to shared domain (routes to Press section)
        sub_a = await client.post(
            f"/v1/topics/{topic_a_id}/subscriptions",
            headers=headers_a,
            json={"domain_id": str(domain.id)},
        )
        assert sub_a.status_code == 201

        # Tenant B is NOT subscribed to domain -> hidden in /v1/domains and /v1/domains/{id}/map
        doms_b = await client.get("/v1/domains", headers=headers_b)
        assert str(domain.id) not in {d["id"] for d in doms_b.json()["items"]}
        get_dom_b = await client.get(f"/v1/domains/{domain.id}/map", headers=headers_b)
        assert get_dom_b.status_code == 404

        # Tenant B subscribes to domain (routes to Careers section)
        sub_b = await client.post(
            f"/v1/topics/{topic_b_id}/subscriptions",
            headers=headers_b,
            json={"domain_id": str(domain.id)},
        )
        assert sub_b.status_code == 201

        # Tenant B sees ONLY their own topic_count per section; Admin sees global counts
        map_b = await client.get(f"/v1/domains/{domain.id}/map", headers=headers_b)
        assert map_b.status_code == 200
        counts_b = {item["section"]["id"]: item["topic_count"] for item in map_b.json()["sections"]}
        assert counts_b[str(press_sec.id)] == 0
        assert counts_b[str(careers_sec.id)] == 1

        map_admin = await client.get(f"/v1/domains/{domain.id}/map", headers=headers_admin)
        assert map_admin.status_code == 200
        counts_adm = {
            item["section"]["id"]: item["topic_count"] for item in map_admin.json()["sections"]
        }
        assert counts_adm[str(press_sec.id)] >= 1
        assert counts_adm[str(careers_sec.id)] >= 1


# ---------------------------------------------------------------------------
# 5. Admin Governance & DLQ
# ---------------------------------------------------------------------------


async def test_admin_governance_and_dlq(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    queue: RedisStreamsQueueAdapter = infra_deps["queue"]

    _, key_tenant = await _create_tenant(storage, role=TenantRole.TENANT, prefix="gov-t")
    _, key_admin = await _create_tenant(storage, role=TenantRole.ADMIN, prefix="gov-a")
    headers_t = {"Authorization": f"Bearer {key_tenant}"}
    headers_a = {"Authorization": f"Bearer {key_admin}"}

    domain, _ = await storage.get_or_create_domain(f"gov-{uuid4().hex[:8]}.com")
    source_resp = await storage.create_or_get_source(
        # created directly in storage to avoid probe DNS dependency
        SourceStatus_source := __import__("core.models.domain", fromlist=["Source"]).Source(
            id=uuid4(),
            name="Gov Source",
            canonical_base_url=f"https://93.184.216.34/gov/{uuid4().hex}",
            domain="93.184.216.34",
            status=SourceStatus.HEALTHY,
            created_at=datetime.now(UTC),
        )
    )
    source = source_resp[0]
    _ = SourceStatus_source

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=queue,
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Non-admin 403 checks
        assert (
            await client.patch(
                f"/v1/domains/{domain.id}/scope",
                headers=headers_t,
                json={"scope": "DEEP_CRAWL", "max_depth": 4, "max_pages": 250},
            )
        ).status_code == 403
        assert (
            await client.post(f"/v1/sources/{source.id}/reprobe", headers=headers_t)
        ).status_code == 403
        assert (
            await client.patch(
                f"/v1/sources/{source.id}/admin",
                headers=headers_t,
                json={"poll_interval_sec": 120},
            )
        ).status_code == 403
        assert (
            await client.post(
                "/v1/packs",
                headers=headers_t,
                json={"name": "GlobalAttempt", "is_global": True},
            )
        ).status_code == 403
        assert (await client.get("/v1/admin/dlq", headers=headers_t)).status_code == 403
        assert (
            await client.post("/v1/admin/dlq/inofra:probe_jobs/replay", headers=headers_t)
        ).status_code == 403

        # Admin succeeds
        scope_ok = await client.patch(
            f"/v1/domains/{domain.id}/scope",
            headers=headers_a,
            json={
                "scope": "DEEP_CRAWL",
                "max_depth": 4,
                "max_pages": 250,
                "robots_policy": "ADMIN_ALLOW_OVERRIDE",
            },
        )
        assert scope_ok.status_code == 200
        assert scope_ok.json()["domain"]["scope"] == "DEEP_CRAWL"
        assert scope_ok.json()["domain"]["robots_policy"] == "ADMIN_ALLOW_OVERRIDE"

        reprobe_ok = await client.post(f"/v1/sources/{source.id}/reprobe", headers=headers_a)
        assert reprobe_ok.status_code == 202

        src_adm_ok = await client.patch(
            f"/v1/sources/{source.id}/admin",
            headers=headers_a,
            json={"status": "DEGRADED", "poll_interval_sec": 120},
        )
        assert src_adm_ok.status_code == 200
        assert src_adm_ok.json()["source"]["status"] == "DEGRADED"
        assert src_adm_ok.json()["source"]["poll_interval_sec"] == 120

        pack_ok = await client.post(
            "/v1/packs",
            headers=headers_a,
            json={"name": f"Global-{uuid4().hex[:6]}", "is_global": True},
        )
        assert pack_ok.status_code == 201
        assert pack_ok.json()["pack"]["is_global"] is True

        # Invalid DLQ stream -> 422
        assert (
            await client.post("/v1/admin/dlq/not_a_valid_stream/replay", headers=headers_a)
        ).status_code == 422

        # Push DLQ item and replay via admin API
        marker = uuid4().hex
        dlq_id = await queue.publish(
            "inofra:probe_jobs.dlq",
            {
                "original_message": {"payload": {"marker": marker}},
                "error": "simulated failure",
            },
        )
        dlq_list = await client.get("/v1/admin/dlq", headers=headers_a)
        assert dlq_list.status_code == 200
        probe_dlqs = dlq_list.json()["streams"]["inofra:probe_jobs"]
        assert any(m["message_id"] == dlq_id for m in probe_dlqs)

        replay_ok = await client.post(
            "/v1/admin/dlq/inofra:probe_jobs/replay",
            headers=headers_a,
            json={"message_ids": [dlq_id]},
        )
        assert replay_ok.status_code == 200
        assert replay_ok.json() == {"stream": "inofra:probe_jobs", "replayed_count": 1}


# ---------------------------------------------------------------------------
# 6. Topics, complex_rule Fail-Closed, Qdrant Sync & Subscriptions
# ---------------------------------------------------------------------------


async def test_topics_complex_rule_qdrant_and_subscriptions(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    queue: RedisStreamsQueueAdapter = infra_deps["queue"]
    vector_store: QdrantVectorAdapter = infra_deps["vector_store"]

    tenant_id, key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="top")
    headers = {"Authorization": f"Bearer {key}"}

    app = create_app(
        infra_deps["settings"],  # GEMINI_API_KEY=""
        storage=storage,
        queue=queue,
        vector_store=vector_store,
        embedder=infra_deps["embedder"],
    )

    now = datetime.now(UTC)
    dom_name = f"sub-{uuid4().hex[:8]}.com"
    domain, _ = await storage.get_or_create_domain(dom_name)
    domain = await storage.update_domain(
        domain.model_copy(update={"mapping_status": MappingStatus.MAPPED, "last_mapped_at": now})
    )
    sec = (
        await storage.upsert_domain_sections(
            domain.id,
            [
                DomainSection(
                    id=uuid4(),
                    domain_id=domain.id,
                    parent_url=f"https://{dom_name}/ai",
                    url_prefix="/ai",
                    section_title="AI Accelerators",
                    semantic_summary="AI Accelerators GPU semiconductor silicon",
                    created_at=now,
                )
            ],
        )
    )[0]
    sec_vec = await infra_deps["embedder"].embed_query(sec.semantic_summary)
    await vector_store.upsert_domain_section_vectors(
        [(sec.id, domain.id, sec_vec, {"section_title": sec.section_title})]
    )

    # Create a DORMANT source linked to a section to verify reactivation on direct subscription
    dormant_dom, _ = await storage.get_or_create_domain(f"dorm-{uuid4().hex[:8]}.com")
    dormant_sec = (
        await storage.upsert_domain_sections(
            dormant_dom.id,
            [
                DomainSection(
                    id=uuid4(),
                    domain_id=dormant_dom.id,
                    parent_url=f"https://{dormant_dom.root_domain}/updates",
                    url_prefix="/updates",
                    section_title="Updates",
                    activation_state=ActivationState.DORMANT,
                    created_at=now,
                )
            ],
        )
    )[0]
    from core.models.domain import Source

    dormant_src, _ = await storage.create_or_get_source(
        Source(
            id=uuid4(),
            domain_id=dormant_dom.id,
            section_id=dormant_sec.id,
            name="Dormant Feed",
            canonical_base_url=f"https://93.184.216.34/dormant/{uuid4().hex}",
            domain="93.184.216.34",
            status=SourceStatus.DORMANT,
            created_at=now,
        )
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Fail-closed complex_rule without GEMINI_API_KEY
        fail_create = await client.post(
            "/v1/topics",
            headers=headers,
            json={
                "name": "Capex",
                "prompt": "Fab capex announcements",
                "complex_rule": "Capex must exceed $1B",
            },
        )
        assert fail_create.status_code == 422

        ok_create = await client.post(
            "/v1/topics",
            headers=headers,
            json={
                "name": "AI Silicon",
                "prompt": "AI Accelerators GPU semiconductor silicon",
                "keywords": ["HBM3e"],
            },
        )
        assert ok_create.status_code == 201
        topic_id = UUID(ok_create.json()["topic"]["id"])

        # Verify point exists in Qdrant
        pts = await vector_store.client.retrieve(
            collection_name=TOPICS_COLLECTION, ids=[str(topic_id)]
        )
        assert len(pts) == 1

        # Fail-closed PATCH complex_rule without GEMINI_API_KEY
        fail_patch = await client.patch(
            f"/v1/topics/{topic_id}",
            headers=headers,
            json={"complex_rule": "Must mention 2nm"},
        )
        assert fail_patch.status_code == 422

        # Private pack creation & subscription
        pack_resp = await client.post(
            "/v1/packs",
            headers=headers,
            json={
                "name": f"PrivPack-{uuid4().hex[:6]}",
                "is_global": False,
                "domain_ids": [str(domain.id)],
            },
        )
        assert pack_resp.status_code == 201
        pack_id = UUID(pack_resp.json()["pack"]["id"])

        # Subscribe to dormant source -> reactivates to PROBING + activates section + bumps kw_ver
        sub_src = await client.post(
            f"/v1/topics/{topic_id}/subscriptions",
            headers=headers,
            json={"source_id": str(dormant_src.id)},
        )
        assert sub_src.status_code == 201
        reactivated = await storage.get_source(dormant_src.id)
        assert reactivated is not None and reactivated.status == SourceStatus.PROBING
        assert await queue.get_kw_version(f"source:{dormant_src.id}") >= 1

        # Subscribe to private pack -> indexes pack_id in Qdrant and activates domain sections
        sub_pack = await client.post(
            f"/v1/topics/{topic_id}/subscriptions",
            headers=headers,
            json={"pack_id": str(pack_id)},
        )
        assert sub_pack.status_code == 201
        assert str(sec.id) in sub_pack.json()["activated_section_ids"]
        assert await queue.get_kw_version(f"pack:{pack_id}") >= 1

        pts_after_sub = await vector_store.client.retrieve(
            collection_name=TOPICS_COLLECTION, ids=[str(topic_id)], with_payload=True
        )
        assert len(pts_after_sub) == 1
        payload = pts_after_sub[0].payload or {}
        assert str(pack_id) in payload.get("pack_ids", [])
        assert str(dormant_src.id) in payload.get("source_ids", [])

        # PAUSED removes vector from Qdrant; ACTIVE re-upserts it
        pause_resp = await client.patch(
            f"/v1/topics/{topic_id}", headers=headers, json={"status": TopicStatus.PAUSED.value}
        )
        assert pause_resp.status_code == 200
        assert (
            await vector_store.client.retrieve(
                collection_name=TOPICS_COLLECTION, ids=[str(topic_id)]
            )
        ) == []

        resume_resp = await client.patch(
            f"/v1/topics/{topic_id}", headers=headers, json={"status": TopicStatus.ACTIVE.value}
        )
        assert resume_resp.status_code == 200
        assert (
            len(
                await vector_store.client.retrieve(
                    collection_name=TOPICS_COLLECTION, ids=[str(topic_id)]
                )
            )
            == 1
        )

        # Subscribe via URL
        sub_url = await client.post(
            f"/v1/topics/{topic_id}/subscriptions",
            headers=headers,
            json={"url": f"https://93.184.216.34/feed/{uuid4().hex}"},
        )
        assert sub_url.status_code == 201
        assert len(sub_url.json()["links"]) == 1

        # Cleanup Qdrant point via DELETE /v1/topics/{id} (also deactivates unused dormant_src)
        del_resp = await client.delete(f"/v1/topics/{topic_id}", headers=headers)
        assert del_resp.status_code == 204
        assert (
            await vector_store.client.retrieve(
                collection_name=TOPICS_COLLECTION, ids=[str(topic_id)]
            )
        ) == []
        deactivated = await storage.get_source(dormant_src.id)
        assert deactivated is not None and deactivated.status == SourceStatus.DORMANT


# ---------------------------------------------------------------------------
# 7. Probing, Sources, SSRF Protection & Webhooks
# ---------------------------------------------------------------------------


async def test_probing_sources_ssrf_and_webhooks(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    _, key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="ssrf")
    headers = {"Authorization": f"Bearer {key}"}

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # SSRF rejection on probe, stream source, and webhook
        for ssrf_url in (
            "http://127.0.0.1/admin",
            "http://169.254.169.254/latest/meta-data",
            "http://100.64.0.1/internal",
        ):
            assert (
                await client.post("/v1/sources/probe", headers=headers, json={"url": ssrf_url})
            ).status_code == 422
            assert (
                await client.post(
                    "/v1/webhooks",
                    headers=headers,
                    json={"target_url": ssrf_url, "secret": "whsec_123"},
                )
            ).status_code == 422

        assert (
            await client.post(
                "/v1/sources",
                headers=headers,
                json={"url": "ws://127.0.0.1:9000/ws", "name": "BadWS", "l1_mode": "STREAM"},
            )
        ).status_code == 422

        # Valid probe -> 202
        probe_ok = await client.post(
            "/v1/sources/probe",
            headers=headers,
            json={"url": f"https://93.184.216.34/probe/{uuid4().hex}", "name": "PublicProbe"},
        )
        assert probe_ok.status_code == 202
        assert probe_ok.json()["source"]["status"] == "PROBING"
        UUID(probe_ok.json()["job_id"])

        # Valid STREAM source -> 201, ingest_secret_once is None
        stream_ok = await client.post(
            "/v1/sources",
            headers=headers,
            json={
                "url": f"wss://93.184.216.34/stream/{uuid4().hex}",
                "name": "PublicWS",
                "l1_mode": "STREAM",
            },
        )
        assert stream_ok.status_code == 201
        assert stream_ok.json()["ingest_secret_once"] is None
        assert stream_ok.json()["source"]["active_method"] == "L1_STREAM"

        # Valid webhook -> 201, secret_encrypted never returned, stored encrypted
        wh_ok = await client.post(
            "/v1/webhooks",
            headers=headers,
            json={
                "target_url": f"https://93.184.216.34/wh/{uuid4().hex}",
                "secret": "my-webhook-signing-secret",
            },
        )
        assert wh_ok.status_code == 201
        wh_body = wh_ok.json()["webhook"]
        assert "secret_encrypted" not in wh_body
        assert "secret" not in wh_body
        wh_id = UUID(wh_body["id"])

        stored_wh = await storage.get_webhook(wh_id)
        assert stored_wh is not None
        assert storage.decrypt_secret(stored_wh.secret_encrypted) == "my-webhook-signing-secret"

        assert (await client.delete(f"/v1/webhooks/{wh_id}", headers=headers)).status_code == 204


# ---------------------------------------------------------------------------
# 8. SSE Tickets, Live Stream & Alert Feedback
# ---------------------------------------------------------------------------


async def test_sse_tickets_stream_and_feedback(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    queue: RedisStreamsQueueAdapter = infra_deps["queue"]
    tenant_id, key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="sse")
    _, other_key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="sse-other")
    headers = {"Authorization": f"Bearer {key}"}
    other_headers = {"Authorization": f"Bearer {other_key}"}

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=queue,
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )

    now = datetime.now(UTC)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Acquire single-use SSE ticket
        t_resp = await client.post("/v1/events/ticket", headers=headers)
        assert t_resp.status_code == 201
        ticket = t_resp.json()["ticket"]
        assert t_resp.json()["expires_in_sec"] == 60

        # Create topic + event for tenant
        topic_resp = await client.post(
            "/v1/topics",
            headers=headers,
            json={"name": "SSE Topic", "prompt": "Semiconductor equipment alerts"},
        )
        assert topic_resp.status_code == 201
        topic_id = UUID(topic_resp.json()["topic"]["id"])

        dom, _ = await storage.get_or_create_domain(f"sse-{uuid4().hex[:8]}.com")
        cluster, _, _ = await storage.cluster_and_record_match(
            topic_id=topic_id,
            tracking_mode=TrackingMode.FEED_DISCOVERY,
            canonical_url=f"https://{dom.root_domain}/story-1",
            title="ASML EUV update",
            embedding=[0.1] * CENTROID_DIM,
            entities=["ASML"],
        )
        trigger = await storage.record_scrape_trigger(
            ScrapeTrigger(
                id=uuid4(),
                dedup_key=hashlib.sha256(uuid4().bytes).hexdigest(),
                canonical_url=f"https://{dom.root_domain}/story-1",
                trigger_reason="NEW_URL",
                domain_id=dom.id,
                created_at=now,
            )
        )
        event = await storage.record_verified_match_event(
            VerifiedMatchEvent(
                id=uuid4(),
                tenant_id=tenant_id,
                topic_id=topic_id,
                domain_id=dom.id,
                story_cluster_id=cluster.id,
                scrape_trigger_id=trigger.id,
                event_type=StoryEventType.NEW_STORY,
                canonical_url=f"https://{dom.root_domain}/story-1",
                title="ASML EUV update",
                confidence=0.92,
                matched_tier=2,
                matched_keywords=[],
                created_at=now,
            )
        )

        # Link domain so kw_ver bump is observable
        await client.post(
            f"/v1/topics/{topic_id}/subscriptions",
            headers=headers,
            json={"domain_id": str(dom.id)},
        )

        # Open live SSE stream over real HTTP uvicorn server using ticket (no Bearer header)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        sock.listen(16)
        port = sock.getsockname()[1]
        server = uvicorn.Server(
            uvicorn.Config(
                app,
                host="127.0.0.1",
                port=port,
                http="h11",
                lifespan="off",
                log_level="warning",
            )
        )
        serve_task = asyncio.create_task(server.serve(sockets=[sock]))
        while not server.started:
            await asyncio.sleep(0.02)

        match_msg = MatchEventMessage(**event.model_dump())

        async def _publish_soon() -> None:
            await asyncio.sleep(0.2)
            await queue.publish_sse_event(tenant_id, match_msg)

        pub_task = asyncio.create_task(_publish_soon())
        received_data: dict[str, object] | None = None
        try:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", timeout=10.0, trust_env=False
            ) as tcp_client:
                async with tcp_client.stream(
                    "GET", f"/v1/events/stream?ticket={ticket}"
                ) as stream_resp:
                    if stream_resp.status_code != 200:
                        body = await stream_resp.aread()
                        raise AssertionError(
                            f"Expected 200, got {stream_resp.status_code}: {body!r}"
                        )
                    assert "text/event-stream" in stream_resp.headers["content-type"]
                    current_event = ""
                    async for line in stream_resp.aiter_lines():
                        if line.startswith("event:"):
                            current_event = line.split(":", 1)[1].strip()
                        elif line.startswith("data:") and current_event == "match":
                            received_data = json.loads(line.split(":", 1)[1].strip())
                            break
        finally:
            await pub_task
            server.should_exit = True
            await serve_task
            sock.close()

        assert received_data is not None
        assert received_data["id"] == str(event.id)

        # Ticket is single-use (GETDEL): second use MUST return 401
        reuse_resp = await client.get(f"/v1/events/stream?ticket={ticket}")
        assert reuse_resp.status_code == 401
        assert (await client.get("/v1/events/stream?ticket=invalid-ticket")).status_code == 401

        # List events & submit FALSE_ALARM feedback with negative_keyword
        ev_list = await client.get("/v1/events", headers=headers)
        assert ev_list.status_code == 200
        assert any(e["id"] == str(event.id) for e in ev_list.json()["items"])

        # Other tenant cannot submit feedback on this event
        assert (
            await client.post(
                f"/v1/events/{event.id}/feedback",
                headers=other_headers,
                json={"feedback_type": AlertFeedbackType.FALSE_ALARM.value},
            )
        ).status_code == 404

        prev_kw_ver = await queue.get_kw_version(f"domain:{dom.id}")
        fb_resp = await client.post(
            f"/v1/events/{event.id}/feedback",
            headers=headers,
            json={
                "feedback_type": AlertFeedbackType.FALSE_ALARM.value,
                "negative_keyword": "rumor",
            },
        )
        assert fb_resp.status_code == 201
        assert "rumor" in fb_resp.json()["topic"]["negative_keywords"]
        assert await queue.get_kw_version(f"domain:{dom.id}") > prev_kw_ver

        # Clean up Qdrant vector created by test
        await infra_deps["vector_store"].client.delete(
            collection_name=TOPICS_COLLECTION,
            points_selector=PointIdsList(points=[str(topic_id)]),
        )


# ---------------------------------------------------------------------------
# 9. Inbound L1 Webhook & WebSub Ingest
# ---------------------------------------------------------------------------


async def test_inbound_l1_webhook_and_websub_ingest(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    redis_client: aioredis.Redis = infra_deps["redis"]
    _, key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="ing")
    headers = {"Authorization": f"Bearer {key}"}

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=infra_deps["queue"],
        vector_store=infra_deps["vector_store"],
        embedder=infra_deps["embedder"],
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # 1. L1_WEBHOOK creation + ingest
        wh_src_resp = await client.post(
            "/v1/sources",
            headers=headers,
            json={
                "url": f"https://93.184.216.34/l1-wh/{uuid4().hex}",
                "name": "L1 Webhook Source",
                "l1_mode": "WEBHOOK",
            },
        )
        assert wh_src_resp.status_code == 201
        wh_secret = wh_src_resp.json()["ingest_secret_once"]
        wh_source_id = wh_src_resp.json()["source"]["id"]
        assert wh_secret

        # > 1 MB cap -> 413
        oversized = b'{"title":"x","snippet":"' + (b"a" * 1_048_600) + b'"}'
        too_big_resp = await client.post(
            f"/v1/ingest/webhook/{wh_source_id}",
            content=oversized,
            headers={"Content-Type": "application/json", "X-Inofra-Signature": "sha256=deadbeef"},
        )
        assert too_big_resp.status_code == 413

        # Invalid HMAC -> 401
        wh_payload = json.dumps(
            {
                "url": f"https://93.184.216.34/news/{uuid4().hex}",
                "title": "Breaking fab milestone",
                "snippet": "2nm yield improves",
                "published_at": datetime.now(UTC).isoformat(),
            }
        ).encode("utf-8")
        assert (
            await client.post(
                f"/v1/ingest/webhook/{wh_source_id}",
                content=wh_payload,
                headers={
                    "Content-Type": "application/json",
                    "X-Inofra-Signature": "sha256=" + "0" * 64,
                },
            )
        ).status_code == 401

        # Valid HMAC -> 202 + RawSighting on inofra:raw_sightings
        sig = hmac.new(wh_secret.encode("utf-8"), wh_payload, hashlib.sha256).hexdigest()
        ok_wh = await client.post(
            f"/v1/ingest/webhook/{wh_source_id}",
            content=wh_payload,
            headers={"Content-Type": "application/json", "X-Inofra-Signature": f"sha256={sig}"},
        )
        assert ok_wh.status_code == 202
        sighting_id = ok_wh.json()["sighting_id"]

        stream_entries = await redis_client.xrevrange("inofra:raw_sightings", count=20)
        assert any(sighting_id in str(fields) for _, fields in stream_entries)

        # 2. L1_WEBSUB verification & push ingest
        ws_topic_url = f"https://93.184.216.34/l1-ws/{uuid4().hex}"
        ws_src_resp = await client.post(
            "/v1/sources",
            headers=headers,
            json={
                "url": ws_topic_url,
                "name": "L1 WebSub Source",
                "l1_mode": "WEBSUB",
            },
        )
        assert ws_src_resp.status_code == 201
        ws_secret = ws_src_resp.json()["ingest_secret_once"]
        ws_source_id = UUID(ws_src_resp.json()["source"]["id"])
        assert ws_secret

        verify_token = f"vt-{uuid4().hex}"
        now = datetime.now(UTC)
        await storage.create_websub_intent(
            WebSubPendingIntent(
                id=uuid4(),
                source_id=ws_source_id,
                hub_url="https://93.184.216.34/hub",
                topic_url=ws_topic_url,
                verify_token_hash=hashlib.sha256(verify_token.encode("utf-8")).hexdigest(),
                lease_seconds=86400,
                expires_at=now + timedelta(minutes=10),
                created_at=now,
            )
        )

        # Invalid verify token -> 403/404
        bad_verify = await client.get(
            f"/v1/ingest/websub/{ws_source_id}",
            params={
                "hub.mode": "subscribe",
                "hub.topic": ws_topic_url,
                "hub.challenge": "challenge-123",
                "hub.verify_token": "wrong-token",
            },
        )
        assert bad_verify.status_code in {403, 404}

        # Valid verify token -> 200 challenge + updates lease
        ok_verify = await client.get(
            f"/v1/ingest/websub/{ws_source_id}",
            params={
                "hub.mode": "subscribe",
                "hub.topic": ws_topic_url,
                "hub.challenge": "challenge-xyz",
                "hub.verify_token": verify_token,
                "hub.lease_seconds": "43200",
            },
        )
        assert ok_verify.status_code == 200
        assert ok_verify.text == "challenge-xyz"
        updated_ws = await storage.get_source(ws_source_id)
        assert updated_ws is not None and updated_ws.websub_lease_expires_at is not None

        # Reusing already-verified token -> 403/404
        reuse_verify = await client.get(
            f"/v1/ingest/websub/{ws_source_id}",
            params={
                "hub.mode": "subscribe",
                "hub.topic": ws_topic_url,
                "hub.challenge": "challenge-xyz",
                "hub.verify_token": verify_token,
            },
        )
        assert reuse_verify.status_code in {403, 404}

        # POST WebSub Atom payload with X-Hub-Signature
        atom_body = f"""<?xml version="1.0" encoding="utf-8"?>
        <feed xmlns="http://www.w3.org/2005/Atom">
          <title>Semiconductor Feed</title>
          <entry>
            <title>New 2nm Fab Line</title>
            <link href="https://93.184.216.34/posts/{uuid4().hex}"/>
            <id>urn:uuid:{uuid4()}</id>
            <summary>2nm production ramps ahead of schedule.</summary>
          </entry>
        </feed>""".encode()

        assert (
            await client.post(
                f"/v1/ingest/websub/{ws_source_id}",
                content=atom_body,
                headers={
                    "Content-Type": "application/atom+xml",
                    "X-Hub-Signature": "sha256=" + "0" * 64,
                },
            )
        ).status_code == 401

        hub_sig = hmac.new(ws_secret.encode("utf-8"), atom_body, hashlib.sha256).hexdigest()
        ok_ws_post = await client.post(
            f"/v1/ingest/websub/{ws_source_id}",
            content=atom_body,
            headers={
                "Content-Type": "application/atom+xml",
                "X-Hub-Signature": f"sha256={hub_sig}",
            },
        )
        assert ok_ws_post.status_code == 202
        assert ok_ws_post.json()["accepted"] == 1


async def test_domain_map_endpoint_pack_patch_and_rate_limit(infra_deps) -> None:
    from api.main import create_app

    storage: PostgresStorageAdapter = infra_deps["storage"]
    queue: RedisStreamsQueueAdapter = infra_deps["queue"]
    vector_store: QdrantVectorAdapter = infra_deps["vector_store"]
    embedder: FakeEmbeddingAdapter = infra_deps["embedder"]

    _, key = await _create_tenant(storage, role=TenantRole.TENANT, prefix="rl")
    headers = {"Authorization": f"Bearer {key}"}

    app = create_app(
        infra_deps["settings"],
        storage=storage,
        queue=queue,
        vector_store=vector_store,
        embedder=embedder,
    )

    now = datetime.now(UTC)
    mapped_dom, _ = await storage.get_or_create_domain(f"mapped-{uuid4().hex[:8]}.com")
    mapped_dom = await storage.update_domain(
        mapped_dom.model_copy(
            update={"mapping_status": MappingStatus.MAPPED, "last_mapped_at": now}
        )
    )
    sec = (
        await storage.upsert_domain_sections(
            mapped_dom.id,
            [
                DomainSection(
                    id=uuid4(),
                    domain_id=mapped_dom.id,
                    parent_url=f"https://{mapped_dom.root_domain}/fab",
                    url_prefix="/fab",
                    section_title="Fab Operations",
                    semantic_summary="Fab Operations wafer manufacturing lithography",
                    created_at=now,
                )
            ],
        )
    )[0]
    sec_vec = await embedder.embed_query(sec.semantic_summary)
    await vector_store.upsert_domain_section_vectors(
        [(sec.id, mapped_dom.id, sec_vec, {"section_title": sec.section_title})]
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # POST /v1/domains/map -> 202 for new unmapped domain, 200 for already mapped
        new_dom_name = f"unmapped-{uuid4().hex[:8]}.com"
        m1 = await client.post(
            "/v1/domains/map", headers=headers, json={"root_domain": f"news.{new_dom_name}"}
        )
        assert m1.status_code == 202
        assert m1.json()["queued"] is True
        assert m1.json()["domain"]["root_domain"] == new_dom_name

        m2 = await client.post(
            "/v1/domains/map", headers=headers, json={"root_domain": mapped_dom.root_domain}
        )
        assert m2.status_code == 200
        assert m2.json()["queued"] is False

        # Topic subscribed to pack gets routed when PATCH /v1/packs/{id} adds mapped_dom
        t_resp = await client.post(
            "/v1/topics",
            headers=headers,
            json={
                "name": "Lithography",
                "prompt": "Fab Operations wafer manufacturing lithography",
            },
        )
        assert t_resp.status_code == 201
        topic_id = UUID(t_resp.json()["topic"]["id"])

        p_resp = await client.post(
            "/v1/packs", headers=headers, json={"name": f"DynPack-{uuid4().hex[:6]}"}
        )
        assert p_resp.status_code == 201
        pack_id = UUID(p_resp.json()["pack"]["id"])

        sub_resp = await client.post(
            f"/v1/topics/{topic_id}/subscriptions",
            headers=headers,
            json={"pack_id": str(pack_id)},
        )
        assert sub_resp.status_code == 201
        link_id = sub_resp.json()["links"][0]["id"]

        patch_pack = await client.patch(
            f"/v1/packs/{pack_id}",
            headers=headers,
            json={"domain_ids": [str(mapped_dom.id)]},
        )
        assert patch_pack.status_code == 200
        activated_src = await storage.get_source_by_section_id(sec.id)
        assert activated_src is not None
        assert activated_src.status == SourceStatus.PROBING

        # Unsubscribe link & delete topic cleanly
        assert (
            await client.delete(
                f"/v1/topics/{topic_id}/subscriptions/{link_id}", headers=headers
            )
        ).status_code == 204
        assert (await client.delete(f"/v1/topics/{topic_id}", headers=headers)).status_code == 204

        # Rate-limit check on /v1/sources/probe (30/min per tenant -> 31st returns 429)
        probe_url = f"https://93.184.216.34/rl/{uuid4().hex}"
        statuses = []
        for _ in range(31):
            r = await client.post("/v1/sources/probe", headers=headers, json={"url": probe_url})
            statuses.append(r.status_code)
        assert statuses[:30] == [202] * 30
        assert statuses[30] == 429

