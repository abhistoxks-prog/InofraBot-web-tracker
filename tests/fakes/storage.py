"""In-memory FakeStorageAdapter for pure unit tests."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import numpy as np
from cryptography.fernet import Fernet, MultiFernet

from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    AlertFeedback,
    ApiKey,
    CrawlFrontierPage,
    Domain,
    DomainSection,
    FrontierPageStatus,
    ScrapeTrigger,
    SeenItem,
    Source,
    SourcePack,
    SourcePackItem,
    SourceStatus,
    StoryCluster,
    StoryEventType,
    Tenant,
    TenantRole,
    Topic,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
    VerifiedMatchEvent,
    WebhookStatus,
    WebhookSubscription,
    WebSubPendingIntent,
)
from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.storage import LastAdminKeyError


class FakeStorageAdapter:
    """Pure in-memory implementation of StoragePort for unit tests."""

    def __init__(self, fernet: MultiFernet | None = None) -> None:
        self._fernet = fernet or MultiFernet([Fernet(Fernet.generate_key())])
        self.tenants: dict[UUID, Tenant] = {}
        self.api_keys: dict[str, ApiKey] = {}
        self.topics: dict[UUID, Topic] = {}
        self.topic_links: dict[UUID, TopicSourceLink] = {}
        self.domains: dict[UUID, Domain] = {}
        self.domain_sections: dict[UUID, DomainSection] = {}
        self.sources: dict[UUID, Source] = {}
        self.seen_items: dict[tuple[UUID, str], SeenItem] = {}
        self.frontier_pages: dict[UUID, CrawlFrontierPage] = {}
        self.packs: dict[UUID, SourcePack] = {}
        self.pack_items: dict[UUID, SourcePackItem] = {}
        self.webhooks: dict[UUID, WebhookSubscription] = {}
        self.websub_intents: dict[UUID, WebSubPendingIntent] = {}
        self.story_clusters: dict[UUID, StoryCluster] = {}
        self.scrape_triggers: dict[str, ScrapeTrigger] = {}
        self.events: dict[UUID, VerifiedMatchEvent] = {}
        self.feedbacks: dict[UUID, AlertFeedback] = {}
        self._cluster_locks: dict[UUID, asyncio.Lock] = {}

    # Health
    async def ping(self) -> None:
        return None

    # Tenants & Auth
    async def get_api_key_by_hash(self, key_hash: str) -> ApiKey | None:
        return self.api_keys.get(key_hash)

    async def list_tenants(self, *, limit: int = 500) -> list[Tenant]:
        ordered = sorted(self.tenants.values(), key=lambda t: t.created_at, reverse=True)
        return ordered[:limit]

    async def create_api_key(
        self, *, tenant_id: UUID, name: str, role: TenantRole, key_hash: str
    ) -> ApiKey:
        if tenant_id not in self.tenants:
            raise KeyError(f"Unknown tenant {tenant_id}")
        api_key = ApiKey(
            id=uuid4(),
            tenant_id=tenant_id,
            name=name,
            key_hash=key_hash,
            role=role,
            created_at=datetime.now(UTC),
        )
        self.api_keys[key_hash] = api_key
        return api_key

    async def list_api_keys(self, tenant_id: UUID) -> list[ApiKey]:
        keys = [k for k in self.api_keys.values() if k.tenant_id == tenant_id]
        return sorted(keys, key=lambda k: k.created_at, reverse=True)

    async def revoke_api_key(self, key_id: UUID) -> ApiKey | None:
        target = next((k for k in self.api_keys.values() if k.id == key_id), None)
        if target is None:
            return None
        if target.revoked_at is not None:
            return target
        if target.role == TenantRole.ADMIN:
            active_admins = [
                k
                for k in self.api_keys.values()
                if k.role == TenantRole.ADMIN and k.revoked_at is None
            ]
            if len(active_admins) <= 1:
                raise LastAdminKeyError("Cannot revoke the last active admin API key")
        revoked = target.model_copy(update={"revoked_at": datetime.now(UTC)})
        self.api_keys[revoked.key_hash] = revoked
        return revoked

    async def get_tenant(self, tenant_id: UUID) -> Tenant | None:
        return self.tenants.get(tenant_id)

    async def create_tenant_with_key(
        self,
        *,
        name: str,
        role: TenantRole,
        key_hash: str,
        llm_daily_quota: int = 100,
        key_name: str = "default",
    ) -> tuple[Tenant, ApiKey]:
        now = datetime.now(UTC)
        tenant = Tenant(
            id=uuid4(),
            name=name,
            role=role,
            llm_daily_quota=llm_daily_quota,
            created_at=now,
        )
        api_key = ApiKey(
            id=uuid4(),
            tenant_id=tenant.id,
            name=key_name,
            key_hash=key_hash,
            role=role,
            created_at=now,
        )
        self.tenants[tenant.id] = tenant
        self.api_keys[key_hash] = api_key
        return tenant, api_key

    # Topics & Links
    async def create_topic(self, topic: Topic) -> Topic:
        self.topics[topic.id] = topic
        return topic

    async def get_topic(self, topic_id: UUID) -> Topic | None:
        return self.topics.get(topic_id)

    async def list_topics(self, tenant_id: UUID) -> list[Topic]:
        return [t for t in self.topics.values() if t.tenant_id == tenant_id]

    async def update_topic(self, topic: Topic) -> Topic:
        self.topics[topic.id] = topic
        return topic

    async def delete_topic(self, topic_id: UUID) -> bool:
        removed = self.topics.pop(topic_id, None)
        for link_id in [lid for lid, link in self.topic_links.items() if link.topic_id == topic_id]:
            del self.topic_links[link_id]
        return removed is not None

    async def list_active_topics_for_matching(self) -> list[Topic]:
        return [t for t in self.topics.values() if t.status == TopicStatus.ACTIVE]

    async def get_topics_by_ids(self, topic_ids: list[UUID]) -> list[Topic]:
        id_set = set(topic_ids)
        return [
            t
            for tid, t in self.topics.items()
            if tid in id_set and t.status == TopicStatus.ACTIVE
        ]

    async def list_keyword_topics_for_scope(
        self,
        *,
        kind: str,
        target_id: UUID,
        section_id: UUID | None = None,
    ) -> dict[UUID, list[str]]:
        result: dict[UUID, list[str]] = {}
        for link in self.topic_links.values():
            matched = False
            if kind == "source" and (
                link.source_id == target_id
                or (section_id is not None and link.section_id == section_id)
            ):
                matched = True
            elif kind == "domain" and link.domain_id == target_id:
                matched = True
            elif kind == "pack" and link.pack_id == target_id:
                matched = True
            if not matched:
                continue
            topic = self.topics.get(link.topic_id)
            if topic is not None and topic.status == TopicStatus.ACTIVE and topic.keywords:
                result[topic.id] = list(topic.keywords)
        return result

    async def list_topics_subscribed_to_domain(self, domain_id: UUID) -> list[Topic]:
        pack_ids = {
            item.pack_id for item in self.pack_items.values() if item.domain_id == domain_id
        }
        topic_ids = {
            link.topic_id
            for link in self.topic_links.values()
            if link.domain_id == domain_id or (
                link.pack_id is not None and link.pack_id in pack_ids
            )
        }
        return [
            self.topics[tid]
            for tid in topic_ids
            if tid in self.topics and self.topics[tid].status == TopicStatus.ACTIVE
        ]

    # TopicSourceLinks & Reference Counts
    async def add_topic_source_link(self, link: TopicSourceLink) -> TopicSourceLink:
        self.topic_links[link.id] = link
        return link

    async def ensure_topic_source_link(
        self, link: TopicSourceLink
    ) -> tuple[TopicSourceLink, bool]:
        for existing in self.topic_links.values():
            if existing.topic_id != link.topic_id:
                continue
            if link.source_id is not None and existing.source_id == link.source_id:
                return existing, False
            if (
                link.domain_id is not None
                and link.section_id is not None
                and existing.domain_id == link.domain_id
                and existing.section_id == link.section_id
            ):
                return existing, False
            if (
                link.domain_id is not None
                and link.section_id is None
                and link.pack_id is None
                and existing.domain_id == link.domain_id
                and existing.section_id is None
                and existing.pack_id is None
            ):
                return existing, False
            if (
                link.pack_id is not None
                and link.source_id is None
                and link.domain_id is None
                and link.section_id is None
                and existing.pack_id == link.pack_id
                and existing.source_id is None
                and existing.domain_id is None
                and existing.section_id is None
            ):
                return existing, False

        self.topic_links[link.id] = link
        return link, True

    async def remove_topic_source_link(
        self, topic_id: UUID, link_id: UUID
    ) -> TopicSourceLink | None:
        link = self.topic_links.get(link_id)
        if link is None or link.topic_id != topic_id:
            return None
        return self.topic_links.pop(link_id)

    async def list_topic_links(self, topic_id: UUID) -> list[TopicSourceLink]:
        return [link for link in self.topic_links.values() if link.topic_id == topic_id]

    async def count_active_links_for_source(self, source_id: UUID) -> int:
        src = self.sources.get(source_id)
        pack_ids = set(await self.list_pack_ids_for_target(source_id=source_id, domain_id=None))
        count = 0
        for link in self.topic_links.values():
            if link.source_id == source_id:
                count += 1
            elif src and src.section_id is not None and link.section_id == src.section_id:
                count += 1
            elif link.pack_id is not None and link.pack_id in pack_ids:
                count += 1
        return count

    async def count_active_links_for_section(self, section_id: UUID) -> int:
        src = await self.get_source_by_section_id(section_id)
        if src is not None:
            return await self.count_active_links_for_source(src.id)
        return sum(1 for link in self.topic_links.values() if link.section_id == section_id)

    async def list_pack_ids_for_target(
        self, *, source_id: UUID | None, domain_id: UUID | None
    ) -> list[UUID]:
        result: set[UUID] = set()
        for item in self.pack_items.values():
            if source_id is not None and item.source_id == source_id:
                result.add(item.pack_id)
            if domain_id is not None and item.domain_id == domain_id:
                result.add(item.pack_id)
        return list(result)

    # Domains & Sections
    async def get_or_create_domain(self, root_domain: str) -> tuple[Domain, bool]:
        normalized = registrable_domain(root_domain)
        for domain in self.domains.values():
            if domain.root_domain == normalized:
                return domain, False
        domain = Domain(id=uuid4(), root_domain=normalized, created_at=datetime.now(UTC))
        self.domains[domain.id] = domain
        return domain, True

    async def get_domain(self, domain_id: UUID) -> Domain | None:
        return self.domains.get(domain_id)

    async def get_domain_by_root(self, root_domain: str) -> Domain | None:
        normalized = registrable_domain(root_domain)
        for domain in self.domains.values():
            if domain.root_domain == normalized:
                return domain
        return None

    async def list_domains_for_tenant(self, tenant_id: UUID, is_admin: bool) -> list[Domain]:
        if is_admin:
            return list(self.domains.values())
        tenant_topic_ids = {t.id for t in self.topics.values() if t.tenant_id == tenant_id}
        subscribed_domain_ids: set[UUID] = set()
        for link in self.topic_links.values():
            if link.topic_id not in tenant_topic_ids:
                continue
            if link.domain_id is not None:
                subscribed_domain_ids.add(link.domain_id)
            if link.pack_id is not None:
                for item in self.pack_items.values():
                    if item.pack_id == link.pack_id and item.domain_id is not None:
                        subscribed_domain_ids.add(item.domain_id)
        return [d for d in self.domains.values() if d.id in subscribed_domain_ids]

    async def update_domain(self, domain: Domain) -> Domain:
        self.domains[domain.id] = domain
        return domain

    async def upsert_domain_sections(
        self, domain_id: UUID, sections: list[DomainSection]
    ) -> list[DomainSection]:
        saved: list[DomainSection] = []
        for sec in sections:
            existing = next(
                (
                    s
                    for s in self.domain_sections.values()
                    if s.domain_id == domain_id and s.parent_url == sec.parent_url
                ),
                None,
            )
            if existing is not None:
                updated = sec.model_copy(
                    update={"id": existing.id, "activation_state": existing.activation_state}
                )
                self.domain_sections[existing.id] = updated
                saved.append(updated)
            else:
                self.domain_sections[sec.id] = sec
                saved.append(sec)
        return saved

    async def list_domain_sections(
        self, domain_id: UUID, *, tenant_id: UUID | None, is_admin: bool
    ) -> list[tuple[DomainSection, int]]:
        sections = [s for s in self.domain_sections.values() if s.domain_id == domain_id]
        allowed_topic_ids: set[UUID] | None = None
        if not is_admin and tenant_id is not None:
            allowed_topic_ids = {t.id for t in self.topics.values() if t.tenant_id == tenant_id}

        result: list[tuple[DomainSection, int]] = []
        for sec in sections:
            topic_ids = {
                link.topic_id
                for link in self.topic_links.values()
                if link.section_id == sec.id
                and (allowed_topic_ids is None or link.topic_id in allowed_topic_ids)
            }
            result.append((sec, len(topic_ids)))
        return result

    async def activate_section_and_ensure_source(
        self, section_id: UUID
    ) -> tuple[DomainSection, Source, bool]:
        sec = self.domain_sections[section_id]
        active_sec = sec.model_copy(update={"activation_state": ActivationState.ACTIVE})
        self.domain_sections[section_id] = active_sec

        existing_src = await self.get_source_by_section_id(section_id)
        if existing_src is not None:
            if existing_src.status == SourceStatus.DORMANT:
                existing_src = existing_src.model_copy(update={"status": SourceStatus.PROBING})
                self.sources[existing_src.id] = existing_src
            return active_sec, existing_src, False

        canon = canonicalize_url(sec.parent_url)
        existing_by_url = next(
            (s for s in self.sources.values() if s.canonical_base_url == canon),
            None,
        )
        if existing_by_url is not None:
            updates: dict[str, object] = {}
            if existing_by_url.section_id is None:
                updates["section_id"] = sec.id
                updates["domain_id"] = existing_by_url.domain_id or sec.domain_id
            if existing_by_url.status == SourceStatus.DORMANT:
                updates["status"] = SourceStatus.PROBING
            if updates:
                existing_by_url = existing_by_url.model_copy(update=updates)
                self.sources[existing_by_url.id] = existing_by_url
            return active_sec, existing_by_url, False

        dom = self.domains.get(sec.domain_id)
        default_lookback = dom.emit_recent_hours if dom is not None else 24

        src = Source(
            id=uuid4(),
            domain_id=sec.domain_id,
            section_id=sec.id,
            name=sec.section_title,
            canonical_base_url=canon,
            domain=registrable_domain(canon),
            emit_recent_hours=default_lookback,
            status=SourceStatus.PROBING,
            created_at=datetime.now(UTC),
        )
        self.sources[src.id] = src
        return active_sec, src, True

    async def deactivate_unused_surface(self, source_id: UUID) -> bool:
        src = self.sources.get(source_id)
        if src is None:
            return False
        if await self.count_active_links_for_source(source_id) > 0:
            return False
        self.sources[source_id] = src.model_copy(update={"status": SourceStatus.DORMANT})
        if src.section_id is not None and src.section_id in self.domain_sections:
            sec = self.domain_sections[src.section_id]
            self.domain_sections[src.section_id] = sec.model_copy(
                update={"activation_state": ActivationState.DORMANT}
            )
        return True

    async def list_domains_due_for_remap(self, now: datetime, limit: int = 20) -> list[Domain]:
        due: list[Domain] = []
        for dom in self.domains.values():
            if dom.last_mapped_at is None:
                continue
            if dom.last_mapped_at + timedelta(hours=dom.remap_interval_hours) <= now:
                due.append(dom)
        return due[:limit]

    # Sources & Baselining
    async def create_or_get_source(self, source: Source) -> tuple[Source, bool]:
        for existing in self.sources.values():
            if existing.canonical_base_url == source.canonical_base_url:
                return existing, False
        self.sources[source.id] = source
        return source, True

    async def get_source(self, source_id: UUID) -> Source | None:
        return self.sources.get(source_id)

    async def get_source_by_section_id(self, section_id: UUID) -> Source | None:
        for src in self.sources.values():
            if src.section_id == section_id:
                return src
        return None

    async def list_sources_for_tenant(self, tenant_id: UUID, is_admin: bool) -> list[Source]:
        if is_admin:
            return list(self.sources.values())
        tenant_topic_ids = {t.id for t in self.topics.values() if t.tenant_id == tenant_id}
        linked_source_ids: set[UUID] = set()
        linked_section_ids: set[UUID] = set()
        for link in self.topic_links.values():
            if link.topic_id not in tenant_topic_ids:
                continue
            if link.source_id is not None:
                linked_source_ids.add(link.source_id)
            if link.section_id is not None:
                linked_section_ids.add(link.section_id)
            if link.pack_id is not None:
                for item in self.pack_items.values():
                    if item.pack_id == link.pack_id and item.source_id is not None:
                        linked_source_ids.add(item.source_id)
        return [
            s
            for s in self.sources.values()
            if s.owner_tenant_id == tenant_id
            or s.id in linked_source_ids
            or (s.section_id is not None and s.section_id in linked_section_ids)
        ]

    async def update_source(self, source: Source) -> Source:
        self.sources[source.id] = source
        return source

    async def delete_source(self, source_id: UUID) -> bool:
        removed = self.sources.pop(source_id, None)
        for link_id in [
            lid for lid, link in self.topic_links.items() if link.source_id == source_id
        ]:
            del self.topic_links[link_id]
        return removed is not None

    async def list_sources_due_for_poll(self, now: datetime, limit: int = 100) -> list[Source]:
        due = [
            s
            for s in self.sources.values()
            if s.status in {SourceStatus.HEALTHY, SourceStatus.DEGRADED}
            and (s.next_poll_at is None or s.next_poll_at <= now)
            and (s.leased_until is None or s.leased_until <= now)
        ]
        return due[:limit]

    async def claim_due_sources_batch(
        self,
        now: datetime,
        *,
        limit: int = 100,
        lease_seconds: int = 120,
    ) -> list[Source]:
        due = await self.list_sources_due_for_poll(now, limit=limit)
        lease_until = now + timedelta(seconds=max(10, lease_seconds))
        claimed: list[Source] = []
        for s in due:
            leased = s.model_copy(update={"leased_until": lease_until})
            self.sources[s.id] = leased
            claimed.append(leased)
        return claimed

    async def list_stream_sources(self) -> list[Source]:
        return [
            s
            for s in self.sources.values()
            if s.active_method.value == "L1_STREAM"
            and s.status in {SourceStatus.HEALTHY, SourceStatus.DEGRADED}
        ]

    async def list_websub_sources_due_for_renewal(
        self, before: datetime, limit: int = 50
    ) -> list[Source]:
        due = [
            s
            for s in self.sources.values()
            if s.active_method.value == "L1_WEBSUB"
            and s.websub_lease_expires_at is not None
            and s.websub_lease_expires_at <= before
        ]
        return due[:limit]

    async def bulk_insert_seen_items(
        self, source_id: UUID, items: list[SeenItem]
    ) -> set[str]:
        inserted: set[str] = set()
        for item in items:
            key = (source_id, item.canonical_url)
            if key not in self.seen_items:
                self.seen_items[key] = item
                inserted.add(item.canonical_url)
        return inserted

    async def get_seen_item(self, source_id: UUID, canonical_url: str) -> SeenItem | None:
        return self.seen_items.get((source_id, canonical_url))

    async def mark_source_baselined(
        self,
        source_id: UUID,
        *,
        baselined_at: datetime,
        content_hash: str | None = None,
        text_snapshot: bytes | None = None,
    ) -> None:
        src = self.sources[source_id]
        self.sources[source_id] = src.model_copy(
            update={
                "baselined_at": baselined_at,
                "last_content_hash": content_hash
                if content_hash is not None
                else src.last_content_hash,
                "last_text_snapshot": text_snapshot
                if text_snapshot is not None
                else src.last_text_snapshot,
            }
        )

    # Crawl Frontier
    async def enqueue_frontier_pages(
        self, pages: list[CrawlFrontierPage], *, requeue_existing: bool = False
    ) -> int:
        added = 0
        for page in pages:
            existing = next(
                (
                    p
                    for p in self.frontier_pages.values()
                    if p.domain_id == page.domain_id and p.canonical_url == page.canonical_url
                ),
                None,
            )
            if existing is None:
                self.frontier_pages[page.id] = page
                added += 1
            elif requeue_existing and existing.status != FrontierPageStatus.RESTRICTED:
                self.frontier_pages[existing.id] = existing.model_copy(
                    update={
                        "next_check_at": min(existing.next_check_at, page.next_check_at),
                        "heat_score": max(existing.heat_score, page.heat_score),
                    }
                )
                added += 1
        return added

    async def claim_frontier_batch(
        self, limit: int = 25, lease_seconds: int = 60
    ) -> list[CrawlFrontierPage]:
        now = datetime.now(UTC)
        active_pack_ids = {
            link.pack_id for link in self.topic_links.values() if link.pack_id is not None
        }
        active_domain_ids = {
            link.domain_id for link in self.topic_links.values() if link.domain_id is not None
        } | {
            item.domain_id
            for item in self.pack_items.values()
            if item.domain_id is not None and item.pack_id in active_pack_ids
        }
        candidates = sorted(
            self.frontier_pages.values(),
            key=lambda p: (-p.heat_score, p.next_check_at),
        )
        claimed: list[CrawlFrontierPage] = []
        for page in candidates:
            if len(claimed) >= limit:
                break
            if page.domain_id not in active_domain_ids:
                continue
            if page.status in {FrontierPageStatus.RESTRICTED}:
                continue
            if page.next_check_at > now:
                continue
            if page.leased_until is not None and page.leased_until > now:
                continue
            updated = page.model_copy(
                update={"leased_until": now + timedelta(seconds=lease_seconds)}
            )
            self.frontier_pages[page.id] = updated
            claimed.append(updated)
        return claimed

    async def update_frontier_page_after_fetch(self, page: CrawlFrontierPage) -> None:
        self.frontier_pages[page.id] = page.model_copy(update={"leased_until": None})

    # Packs, Webhooks & WebSub
    async def create_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]:
        self.packs[pack.id] = pack
        items: list[SourcePackItem] = []
        now = datetime.now(UTC)
        for sid in source_ids or []:
            it = SourcePackItem(id=uuid4(), pack_id=pack.id, source_id=sid, created_at=now)
            self.pack_items[it.id] = it
            items.append(it)
        for did in domain_ids or []:
            it = SourcePackItem(id=uuid4(), pack_id=pack.id, domain_id=did, created_at=now)
            self.pack_items[it.id] = it
            items.append(it)
        return pack, items

    async def get_pack(self, pack_id: UUID) -> SourcePack | None:
        return self.packs.get(pack_id)

    async def list_packs(
        self, *, tenant_id: UUID | None, is_admin: bool = False
    ) -> list[SourcePack]:
        if is_admin:
            return list(self.packs.values())
        return [
            p for p in self.packs.values() if p.is_global or p.tenant_id == tenant_id
        ]

    async def update_pack(
        self,
        pack: SourcePack,
        *,
        source_ids: list[UUID] | None = None,
        domain_ids: list[UUID] | None = None,
    ) -> tuple[SourcePack, list[SourcePackItem]]:
        self.packs[pack.id] = pack
        if source_ids is not None or domain_ids is not None:
            for iid in [k for k, v in self.pack_items.items() if v.pack_id == pack.id]:
                del self.pack_items[iid]
            now = datetime.now(UTC)
            for sid in source_ids or []:
                it = SourcePackItem(id=uuid4(), pack_id=pack.id, source_id=sid, created_at=now)
                self.pack_items[it.id] = it
            for did in domain_ids or []:
                it = SourcePackItem(id=uuid4(), pack_id=pack.id, domain_id=did, created_at=now)
                self.pack_items[it.id] = it
        return pack, await self.list_pack_items(pack.id)

    async def delete_pack(self, pack_id: UUID) -> bool:
        removed = self.packs.pop(pack_id, None)
        for iid in [k for k, v in self.pack_items.items() if v.pack_id == pack_id]:
            del self.pack_items[iid]
        return removed is not None

    async def list_pack_items(self, pack_id: UUID) -> list[SourcePackItem]:
        return [it for it in self.pack_items.values() if it.pack_id == pack_id]

    async def create_webhook(self, sub: WebhookSubscription) -> WebhookSubscription:
        self.webhooks[sub.id] = sub
        return sub

    async def list_webhooks(self, tenant_id: UUID) -> list[WebhookSubscription]:
        return [w for w in self.webhooks.values() if w.tenant_id == tenant_id]

    async def get_webhook(self, webhook_id: UUID) -> WebhookSubscription | None:
        return self.webhooks.get(webhook_id)

    async def delete_webhook(self, webhook_id: UUID, tenant_id: UUID) -> bool:
        sub = self.webhooks.get(webhook_id)
        if sub is None or sub.tenant_id != tenant_id:
            return False
        del self.webhooks[webhook_id]
        return True

    async def list_matching_webhooks(
        self, tenant_id: UUID, topic_id: UUID, event_type: StoryEventType
    ) -> list[WebhookSubscription]:
        return [
            w
            for w in self.webhooks.values()
            if w.tenant_id == tenant_id
            and w.status == WebhookStatus.ACTIVE
            and event_type in w.event_types
            and (not w.topic_ids or topic_id in w.topic_ids)
        ]

    async def update_webhook_circuit(
        self,
        webhook_id: UUID,
        *,
        status: WebhookStatus,
        consecutive_failures: int,
        circuit_opened_at: datetime | None = None,
    ) -> None:
        sub = self.webhooks[webhook_id]
        self.webhooks[webhook_id] = sub.model_copy(
            update={
                "status": status,
                "consecutive_failures": consecutive_failures,
                "circuit_opened_at": circuit_opened_at,
            }
        )

    async def create_websub_intent(self, intent: WebSubPendingIntent) -> WebSubPendingIntent:
        self.websub_intents[intent.id] = intent
        return intent

    async def verify_and_consume_websub_intent(
        self, source_id: UUID, verify_token_hash: str
    ) -> WebSubPendingIntent | None:
        now = datetime.now(UTC)
        for iid, intent in self.websub_intents.items():
            if (
                intent.source_id == source_id
                and intent.verify_token_hash == verify_token_hash
                and intent.verified_at is None
                and intent.expires_at > now
            ):
                verified = intent.model_copy(update={"verified_at": now})
                self.websub_intents[iid] = verified
                return verified
        return None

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
    ) -> tuple[StoryCluster, StoryEventType, bool]:
        lock = self._cluster_locks.setdefault(topic_id, asyncio.Lock())
        async with lock:
            now = datetime.now(UTC)
            vec = np.asarray(embedding, dtype=np.float32)
            if vec.shape != (CENTROID_DIM,):
                padded = np.zeros(CENTROID_DIM, dtype=np.float32)
                n = min(len(embedding), CENTROID_DIM)
                padded[:n] = vec[:n]
                vec = padded
            norm = float(np.linalg.norm(vec))
            if norm > 0:
                vec = vec / norm

            if tracking_mode == TrackingMode.PAGE_DIFF:
                existing = next(
                    (
                        c
                        for c in self.story_clusters.values()
                        if c.topic_id == topic_id and c.primary_canonical_url == canonical_url
                    ),
                    None,
                )
                if existing is not None:
                    updated = existing.model_copy(
                        update={
                            "representative_title": title,
                            "centroid_embedding": vec.astype("<f4").tobytes(),
                            "last_seen_at": now,
                        }
                    )
                    self.story_clusters[existing.id] = updated
                    return updated, StoryEventType.PAGE_CHANGED, False
                cluster = StoryCluster(
                    id=uuid4(),
                    topic_id=topic_id,
                    primary_canonical_url=canonical_url,
                    canonical_urls=[canonical_url],
                    representative_title=title,
                    centroid_embedding=vec.astype("<f4").tobytes(),
                    entities=list(entities),
                    source_count=1,
                    first_seen_at=now,
                    last_seen_at=now,
                )
                self.story_clusters[cluster.id] = cluster
                return cluster, StoryEventType.PAGE_CHANGED, True

            cutoff = now - timedelta(hours=window_hours)
            ent_set = {e.lower() for e in entities if e}
            matched_cluster: StoryCluster | None = None
            best_sim = -1.0

            for cluster in self.story_clusters.values():
                if cluster.topic_id != topic_id or cluster.last_seen_at < cutoff:
                    continue
                if canonical_url in cluster.canonical_urls:
                    matched_cluster = cluster
                    break
                c_vec = np.frombuffer(cluster.centroid_embedding, dtype="<f4")
                sim = float(np.dot(vec, c_vec))
                c_ents = {e.lower() for e in cluster.entities if e}
                entity_overlap = len(ent_set & c_ents) >= 2
                if (sim >= cosine_threshold or (entity_overlap and sim >= 0.72)) and sim > best_sim:
                    best_sim = sim
                    matched_cluster = cluster

            if matched_cluster is not None:
                urls = list(dict.fromkeys([*matched_cluster.canonical_urls, canonical_url]))
                merged_ents = list(dict.fromkeys([*matched_cluster.entities, *entities]))
                c_vec = np.frombuffer(matched_cluster.centroid_embedding, dtype="<f4")
                new_centroid = (c_vec * matched_cluster.source_count + vec) / (
                    matched_cluster.source_count + 1
                )
                c_norm = float(np.linalg.norm(new_centroid))
                if c_norm > 0:
                    new_centroid = new_centroid / c_norm
                updated = matched_cluster.model_copy(
                    update={
                        "canonical_urls": urls,
                        "entities": merged_ents,
                        "source_count": len(urls),
                        "centroid_embedding": new_centroid.astype("<f4").tobytes(),
                        "last_seen_at": now,
                    }
                )
                self.story_clusters[matched_cluster.id] = updated
                return updated, StoryEventType.STORY_CORROBORATED, False

            cluster = StoryCluster(
                id=uuid4(),
                topic_id=topic_id,
                primary_canonical_url=canonical_url,
                canonical_urls=[canonical_url],
                representative_title=title,
                centroid_embedding=vec.astype("<f4").tobytes(),
                entities=list(entities),
                source_count=1,
                first_seen_at=now,
                last_seen_at=now,
            )
            self.story_clusters[cluster.id] = cluster
            return cluster, StoryEventType.NEW_STORY, True

    async def record_scrape_trigger(self, trigger: ScrapeTrigger) -> ScrapeTrigger:
        if trigger.dedup_key in self.scrape_triggers:
            return self.scrape_triggers[trigger.dedup_key]
        self.scrape_triggers[trigger.dedup_key] = trigger
        return trigger

    async def record_verified_match_event(
        self, event: VerifiedMatchEvent
    ) -> VerifiedMatchEvent:
        self.events[event.id] = event
        return event

    async def list_events(
        self,
        tenant_id: UUID,
        *,
        topic_id: UUID | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[VerifiedMatchEvent]:
        items = [
            e
            for e in self.events.values()
            if e.tenant_id == tenant_id and (topic_id is None or e.topic_id == topic_id)
        ]
        items.sort(key=lambda e: e.created_at, reverse=True)
        return items[offset : offset + limit]

    async def get_event(self, event_id: UUID) -> VerifiedMatchEvent | None:
        return self.events.get(event_id)

    async def record_alert_feedback(self, feedback: AlertFeedback) -> AlertFeedback:
        saved, _ = await self.record_alert_feedback_idempotent(feedback)
        return saved

    async def record_alert_feedback_idempotent(
        self, feedback: AlertFeedback
    ) -> tuple[AlertFeedback, bool]:
        for existing in self.feedbacks.values():
            if existing.event_id == feedback.event_id and existing.origin == feedback.origin:
                return existing, False
        self.feedbacks[feedback.id] = feedback
        return feedback, True

    # Secret Encryption
    def encrypt_secret(self, plaintext: str) -> str:
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt_secret(self, ciphertext: str) -> str:
        return self._fernet.decrypt(ciphertext.encode("ascii")).decode("utf-8")
