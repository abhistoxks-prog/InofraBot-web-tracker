"""Storage port protocol covering Postgres persistence and MultiFernet secret helpers."""

from __future__ import annotations

from datetime import datetime
from typing import Protocol
from uuid import UUID

from core.models.domain import (
    AlertFeedback,
    ApiKey,
    CrawlFrontierPage,
    Domain,
    DomainSection,
    ScrapeTrigger,
    SeenItem,
    Source,
    SourcePack,
    SourcePackItem,
    StoryCluster,
    StoryEventType,
    Tenant,
    TenantRole,
    Topic,
    TopicSourceLink,
    TrackingMode,
    VerifiedMatchEvent,
    WebhookStatus,
    WebhookSubscription,
    WebSubPendingIntent,
)


class LastAdminKeyError(Exception):
    """Raised when revoking a key would leave the platform with zero active admin keys."""


class StoragePort(Protocol):
    # Health
    async def ping(self) -> None:
        """Raise if the backing database is unreachable (used by ``/ready``)."""
        ...

    # Tenants & Auth
    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None: ...

    async def list_tenants(self, *, limit: int = 500) -> list[Tenant]: ...

    async def create_api_key(
        self, *, tenant_id: UUID, name: str, role: TenantRole, key_hash: str
    ) -> ApiKey: ...

    async def list_api_keys(self, tenant_id: UUID) -> list[ApiKey]: ...

    async def revoke_api_key(self, key_id: UUID) -> ApiKey | None:
        """Idempotently revoke a key; raise ``LastAdminKeyError`` if it is the last admin key."""
        ...

    async def get_tenant(self, tenant_id: UUID) -> Tenant | None: ...

    async def create_tenant_with_key(
        self,
        *,
        name: str,
        role: TenantRole,
        key_hash: str,
        llm_daily_quota: int = 100,
        key_name: str = "default",
    ) -> tuple[Tenant, ApiKey]: ...

    # Topics & Links
    async def create_topic(self, topic: Topic) -> Topic: ...

    async def get_topic(self, topic_id: UUID) -> Topic | None: ...

    async def list_topics(self, tenant_id: UUID) -> list[Topic]: ...

    async def update_topic(self, topic: Topic) -> Topic: ...

    async def delete_topic(self, topic_id: UUID) -> bool: ...

    async def list_active_topics_for_matching(self) -> list[Topic]: ...

    async def get_topics_by_ids(self, topic_ids: list[UUID]) -> list[Topic]: ...

    async def list_keyword_topics_for_scope(
        self,
        *,
        kind: str,
        target_id: UUID,
        section_id: UUID | None = None,
    ) -> dict[UUID, list[str]]: ...

    async def list_topics_subscribed_to_domain(self, domain_id: UUID) -> list[Topic]: ...

    # TopicSourceLinks & Reference Counts
    async def add_topic_source_link(self, link: TopicSourceLink) -> TopicSourceLink: ...

    async def ensure_topic_source_link(
        self, link: TopicSourceLink
    ) -> tuple[TopicSourceLink, bool]: ...

    async def remove_topic_source_link(
        self, topic_id: UUID, link_id: UUID
    ) -> TopicSourceLink | None: ...

    async def list_topic_links(self, topic_id: UUID) -> list[TopicSourceLink]: ...

    async def count_active_links_for_source(self, source_id: UUID) -> int: ...

    async def count_active_links_for_section(self, section_id: UUID) -> int: ...

    async def list_pack_ids_for_target(
        self, *, source_id: UUID | None, domain_id: UUID | None
    ) -> list[UUID]: ...

    # Domains & Sections
    async def get_or_create_domain(self, root_domain: str) -> tuple[Domain, bool]: ...

    async def get_domain(self, domain_id: UUID) -> Domain | None: ...

    async def get_domain_by_root(self, root_domain: str) -> Domain | None: ...

    async def list_domains_for_tenant(self, tenant_id: UUID, is_admin: bool) -> list[Domain]: ...

    async def update_domain(self, domain: Domain) -> Domain: ...

    async def upsert_domain_sections(
        self, domain_id: UUID, sections: list[DomainSection]
    ) -> list[DomainSection]: ...

    async def list_domain_sections(
        self, domain_id: UUID, *, tenant_id: UUID | None, is_admin: bool
    ) -> list[tuple[DomainSection, int]]: ...

    async def activate_section_and_ensure_source(
        self, section_id: UUID
    ) -> tuple[DomainSection, Source, bool]: ...

    async def deactivate_unused_surface(self, source_id: UUID) -> bool: ...

    async def list_domains_due_for_remap(
        self, now: datetime, limit: int = 20
    ) -> list[Domain]: ...

    # Sources & Baselining
    async def create_or_get_source(self, source: Source) -> tuple[Source, bool]: ...

    async def get_source(self, source_id: UUID) -> Source | None: ...

    async def get_source_by_section_id(self, section_id: UUID) -> Source | None: ...

    async def list_sources_for_tenant(self, tenant_id: UUID, is_admin: bool) -> list[Source]: ...

    async def update_source(self, source: Source) -> Source: ...

    async def delete_source(self, source_id: UUID) -> bool: ...

    async def list_sources_due_for_poll(self, now: datetime, limit: int = 100) -> list[Source]: ...

    async def claim_due_sources_batch(
        self,
        now: datetime,
        *,
        limit: int = 100,
        lease_seconds: int = 120,
    ) -> list[Source]: ...

    async def list_stream_sources(self) -> list[Source]: ...

    async def list_websub_sources_due_for_renewal(
        self, before: datetime, limit: int = 50
    ) -> list[Source]: ...

    async def bulk_insert_seen_items(
        self, source_id: UUID, items: list[SeenItem]
    ) -> set[str]: ...

    async def get_seen_item(self, source_id: UUID, canonical_url: str) -> SeenItem | None: ...

    async def mark_source_baselined(
        self,
        source_id: UUID,
        *,
        baselined_at: datetime,
        content_hash: str | None = None,
        text_snapshot: bytes | None = None,
    ) -> None: ...

    # Crawl Frontier
    async def enqueue_frontier_pages(
        self, pages: list[CrawlFrontierPage], *, requeue_existing: bool = False
    ) -> int: ...

    async def claim_frontier_batch(
        self, limit: int = 25, lease_seconds: int = 60
    ) -> list[CrawlFrontierPage]: ...

    async def update_frontier_page_after_fetch(self, page: CrawlFrontierPage) -> None: ...

    # Packs, Webhooks & WebSub
    async def create_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]: ...

    async def get_pack(self, pack_id: UUID) -> SourcePack | None: ...

    async def list_packs(
        self, *, tenant_id: UUID | None, is_admin: bool = False
    ) -> list[SourcePack]: ...

    async def update_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]: ...

    async def delete_pack(self, pack_id: UUID) -> bool: ...

    async def list_pack_items(self, pack_id: UUID) -> list[SourcePackItem]: ...

    async def create_webhook(self, sub: WebhookSubscription) -> WebhookSubscription: ...

    async def list_webhooks(self, tenant_id: UUID) -> list[WebhookSubscription]: ...

    async def get_webhook(self, webhook_id: UUID) -> WebhookSubscription | None: ...

    async def delete_webhook(self, webhook_id: UUID, tenant_id: UUID) -> bool: ...

    async def list_matching_webhooks(
        self, tenant_id: UUID, topic_id: UUID, event_type: StoryEventType
    ) -> list[WebhookSubscription]: ...

    async def update_webhook_circuit(
        self,
        webhook_id: UUID,
        *,
        status: WebhookStatus,
        consecutive_failures: int,
        circuit_opened_at: datetime | None = None,
    ) -> None: ...

    async def create_websub_intent(
        self, intent: WebSubPendingIntent
    ) -> WebSubPendingIntent: ...

    async def verify_and_consume_websub_intent(
        self, source_id: UUID, verify_token_hash: str
    ) -> WebSubPendingIntent | None: ...

    # Story Clustering, Triggers, Events & Feedback
    async def cluster_and_record_match(
        self,
        *,
        topic_id: UUID,
        tracking_mode: TrackingMode,
        canonical_url: str,
        title: str,
        embedding: list[float],
        entities: list[str],
        window_hours: int = 72,
        cosine_threshold: float = 0.88,
    ) -> tuple[StoryCluster, StoryEventType, bool]: ...

    async def record_scrape_trigger(self, trigger: ScrapeTrigger) -> ScrapeTrigger: ...

    async def record_verified_match_event(
        self, event: VerifiedMatchEvent
    ) -> VerifiedMatchEvent: ...

    async def list_events(
        self,
        tenant_id: UUID,
        *,
        topic_id: UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[VerifiedMatchEvent]: ...

    async def get_event(self, event_id: UUID) -> VerifiedMatchEvent | None: ...

    async def record_alert_feedback(self, feedback: AlertFeedback) -> AlertFeedback: ...

    async def record_alert_feedback_idempotent(
        self, feedback: AlertFeedback
    ) -> tuple[AlertFeedback, bool]: ...

    # Secret Encryption Helpers (MultiFernet)
    def encrypt_secret(self, plaintext: str) -> str: ...

    def decrypt_secret(self, ciphertext: str) -> str: ...
