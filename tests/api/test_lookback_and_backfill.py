"""Tests for 24h default lookback, domain propagation, and on-demand backfill."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from cryptography.fernet import Fernet

from api.auth import hash_api_key
from api.bootstrap import bootstrap_admin_if_configured
from api.main import create_app
from core.config import Settings
from core.models.domain import (
    ActivationState,
    DomainSection,
    SourceStatus,
    TenantRole,
    TrackingMode,
)
from core.models.probing import RawItem
from core.normalization.dedup import PollerBaseliner
from tests.fakes.ml import FakeEmbeddingAdapter
from tests.fakes.queue import FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter


def _make_settings(admin_key: str) -> Settings:
    return Settings(
        AUTH_MODE="standalone",
        WEBHOOK_ENCRYPTION_KEYS=Fernet.generate_key().decode("ascii"),
        BOOTSTRAP_ADMIN_API_KEY=admin_key,
    )


async def _make_test_app():
    admin_key = "test-admin-key-lookback"
    settings = _make_settings(admin_key)
    storage = FakeStorageAdapter()
    queue = FakeQueueAdapter()
    vector_store = FakeVectorStoreAdapter()
    embedder = FakeEmbeddingAdapter()

    await bootstrap_admin_if_configured(storage, settings)

    tenant_raw_key = "test-tenant-key-lookback"
    tenant, _ = await storage.create_tenant_with_key(
        name="regular-tenant",
        role=TenantRole.TENANT,
        key_hash=hash_api_key(tenant_raw_key),
        llm_daily_quota=100,
        key_name="tenant-key",
    )

    app = create_app(
        settings=settings,
        storage=storage,
        queue=queue,
        vector_store=vector_store,
        embedder=embedder,
    )
    app.state.settings = settings
    app.state.storage = storage
    app.state.queue = queue
    app.state.vector_store = vector_store
    app.state.embedder = embedder
    return app, storage, admin_key, tenant, tenant_raw_key


@pytest.mark.asyncio
async def test_domain_and_source_default_to_24h_lookback_and_propagate_to_sections() -> None:
    app, storage, admin_key, _, _ = await _make_test_app()
    headers = {"Authorization": f"Bearer {admin_key}"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # 1. POST /v1/domains/map defaults emit_recent_hours to 24
        resp = await client.post(
            "/v1/domains/map",
            headers=headers,
            json={"root_domain": "lookback-default.com"},
        )
        assert resp.status_code == 202
        dom_default = resp.json()["domain"]
        assert dom_default["emit_recent_hours"] == 24

        # 2. POST /v1/domains/map accepts custom emit_recent_hours=72
        resp_custom = await client.post(
            "/v1/domains/map",
            headers=headers,
            json={"root_domain": "lookback-72.com", "emit_recent_hours": 72},
        )
        assert resp_custom.status_code == 202
        dom_72 = resp_custom.json()["domain"]
        assert dom_72["emit_recent_hours"] == 72

        # 3. Activating a section under that domain inherits emit_recent_hours=72
        dom_id = UUID(dom_72["id"])
        section = DomainSection(
            id=uuid4(),
            domain_id=dom_id,
            parent_url="https://lookback-72.com/news",
            url_prefix="/news",
            section_title="Newsroom",
            activation_state=ActivationState.DORMANT,
            created_at=datetime.now(UTC),
        )
        await storage.upsert_domain_sections(dom_id, [section])
        _, section_source, created = await storage.activate_section_and_ensure_source(section.id)
        assert created is True
        assert section_source.emit_recent_hours == 72

        # 4. POST /v1/sources/probe and POST /v1/sources default to 24h
        probe_resp = await client.post(
            "/v1/sources/probe",
            headers=headers,
            json={"url": "https://93.184.216.34/feed.xml"},
        )
        assert probe_resp.status_code == 202
        assert probe_resp.json()["source"]["emit_recent_hours"] == 24

        create_resp = await client.post(
            "/v1/sources",
            headers=headers,
            json={"url": "https://93.184.216.34/blog", "name": "Example Blog"},
        )
        assert create_resp.status_code == 201
        assert create_resp.json()["source"]["emit_recent_hours"] == 24


@pytest.mark.asyncio
async def test_source_and_domain_backfill_reemits_recent_items_and_enforces_auth() -> None:
    app, storage, admin_key, tenant, tenant_key = await _make_test_app()
    admin_headers = {"Authorization": f"Bearer {admin_key}"}
    tenant_headers = {"Authorization": f"Bearer {tenant_key}"}

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        # Map domain & activate a section source
        dom_resp = await client.post(
            "/v1/domains/map",
            headers=admin_headers,
            json={"root_domain": "backfill-demo.com", "emit_recent_hours": 0},
        )
        assert dom_resp.status_code == 202
        domain_id = UUID(dom_resp.json()["domain"]["id"])

        section = DomainSection(
            id=uuid4(),
            domain_id=domain_id,
            parent_url="https://backfill-demo.com/updates",
            url_prefix="/updates",
            section_title="Updates",
            activation_state=ActivationState.DORMANT,
            created_at=datetime.now(UTC),
        )
        await storage.upsert_domain_sections(domain_id, [section])
        _, source, _ = await storage.activate_section_and_ensure_source(section.id)
        assert source.emit_recent_hours == 0

        # Simulate initial Poll #1 with emit_recent_hours=0 (silently baselines items)
        now = datetime.now(UTC)
        recent_item = RawItem(
            raw_url="https://backfill-demo.com/updates/recent",
            canonical_url="https://backfill-demo.com/updates/recent",
            title="Recent 6h Update",
            snippet="Fresh news",
            content_hash="hash-recent",
            published_at=now - timedelta(hours=6),
        )
        old_item = RawItem(
            raw_url="https://backfill-demo.com/updates/old",
            canonical_url="https://backfill-demo.com/updates/old",
            title="Old 72h Update",
            snippet="Old news",
            content_hash="hash-old",
            published_at=now - timedelta(hours=72),
        )
        baseliner = PollerBaseliner(storage)
        poll1_sightings = await baseliner.apply_poll_batch(
            source, [recent_item, old_item], now=now
        )
        assert poll1_sightings == []

        # Mark source healthy with cached ETag to verify backfill clears it
        src_after_p1 = await storage.get_source(source.id)
        assert src_after_p1 is not None
        assert src_after_p1.baselined_at is not None
        await storage.update_source(
            src_after_p1.model_copy(
                update={
                    "status": SourceStatus.HEALTHY,
                    "tracking_mode": TrackingMode.FEED_DISCOVERY,
                    "etag": '"etag-123"',
                    "last_modified": "Wed, 09 Dec 2026 00:00:00 GMT",
                }
            )
        )

        # Non-admin tenant cannot backfill a domain or shared source
        forbidden_dom = await client.post(
            f"/v1/domains/{domain_id}/backfill",
            headers=tenant_headers,
            json={"emit_recent_hours": 24},
        )
        assert forbidden_dom.status_code == 403

        # Admin triggers domain backfill for past 24 hours
        bf_resp = await client.post(
            f"/v1/domains/{domain_id}/backfill",
            headers=admin_headers,
            json={"emit_recent_hours": 24},
        )
        assert bf_resp.status_code == 200
        bf_data = bf_resp.json()
        assert bf_data["domain"]["emit_recent_hours"] == 24
        assert str(source.id) in bf_data["affected_source_ids"]

        # Verify source was reset for immediate lookback re-poll
        reset_src = await storage.get_source(source.id)
        assert reset_src is not None
        assert reset_src.emit_recent_hours == 24
        assert reset_src.baselined_at is None
        assert reset_src.etag is None
        assert reset_src.last_modified is None
        assert reset_src.next_poll_at is not None

        # Next poll now emits ONLY the item published within the past 24 hours
        backfill_sightings = await baseliner.apply_poll_batch(
            reset_src, [recent_item, old_item], now=now
        )
        assert len(backfill_sightings) == 1
        assert backfill_sightings[0].canonical_url == recent_item.canonical_url

        # Source-level backfill endpoint also works and updates emit_recent_hours
        src_bf = await client.post(
            f"/v1/sources/{source.id}/backfill",
            headers=admin_headers,
            json={"emit_recent_hours": 48},
        )
        assert src_bf.status_code == 200
        assert src_bf.json()["source"]["emit_recent_hours"] == 48
        assert src_bf.json()["source"]["baselined_at"] is None

        # PATCH /v1/domains/{id}/scope updates emit_recent_hours
        scope_resp = await client.patch(
            f"/v1/domains/{domain_id}/scope",
            headers=admin_headers,
            json={"emit_recent_hours": 12},
        )
        assert scope_resp.status_code == 200
        assert scope_resp.json()["domain"]["emit_recent_hours"] == 12
