"""Row-to-domain mappers and low-level vector/string helpers for PostgresStorageAdapter."""

from __future__ import annotations

import numpy as np

from core.models.domain import (
    CENTROID_DIM,
    ActivationState,
    AlertFeedback,
    AlertFeedbackType,
    ApiKey,
    CrawlFrontierPage,
    DetectionLayer,
    Domain,
    DomainScope,
    DomainSection,
    FeedbackOrigin,
    FrontierPageStatus,
    MappingStatus,
    RobotsPolicy,
    ScrapeTrigger,
    SeenItem,
    SiteDnaType,
    Source,
    SourcePack,
    SourcePackItem,
    SourceStatus,
    StoryCluster,
    StoryEventType,
    Tenant,
    TenantRole,
    Topic,
    TopicSensitivity,
    TopicSourceLink,
    TopicStatus,
    TrackingMode,
    TrackingModeHint,
    VerifiedMatchEvent,
    WebhookStatus,
    WebhookSubscription,
    WebSubPendingIntent,
)
from integrations.storage.models import (
    AlertFeedbackRow,
    ApiKeyRow,
    CrawlFrontierPageRow,
    DomainRow,
    DomainSectionRow,
    ScrapeTriggerRow,
    SeenItemRow,
    SourcePackItemRow,
    SourcePackRow,
    SourceRow,
    StoryClusterRow,
    TenantRow,
    TopicRow,
    TopicSourceLinkRow,
    VerifiedMatchEventRow,
    WebhookSubscriptionRow,
    WebSubPendingIntentRow,
)


def _strip_bpchar(value: str | None) -> str | None:
    return value.rstrip() if value is not None else None


def _normalize_embedding(embedding: list[float]) -> np.ndarray:
    vec = np.asarray(embedding, dtype=np.float32)
    if vec.shape != (CENTROID_DIM,):
        padded = np.zeros(CENTROID_DIM, dtype=np.float32)
        n = min(len(embedding), CENTROID_DIM)
        padded[:n] = vec[:n]
        vec = padded
    norm = float(np.linalg.norm(vec))
    if norm > 0.0:
        vec = vec / norm
    return vec


def _row_to_tenant(row: TenantRow) -> Tenant:
    return Tenant(
        id=row.id,
        name=row.name,
        role=TenantRole(row.role),
        llm_daily_quota=row.llm_daily_quota,
        created_at=row.created_at,
    )


def _row_to_api_key(row: ApiKeyRow) -> ApiKey:
    return ApiKey(
        id=row.id,
        tenant_id=row.tenant_id,
        name=row.name,
        key_hash=row.key_hash.rstrip(),
        role=TenantRole(row.role),
        created_at=row.created_at,
        revoked_at=row.revoked_at,
    )


def _row_to_topic(row: TopicRow) -> Topic:
    return Topic(
        id=row.id,
        tenant_id=row.tenant_id,
        name=row.name,
        prompt=row.prompt,
        keywords=list(row.keywords),
        must_contain=list(row.must_contain),
        negative_keywords=list(row.negative_keywords),
        complex_rule=row.complex_rule,
        intent_hypothesis=row.intent_hypothesis,
        positive_centroid=bytes(row.positive_centroid)
        if row.positive_centroid is not None
        else None,
        negative_centroid=bytes(row.negative_centroid)
        if row.negative_centroid is not None
        else None,
        positive_feedback_count=row.positive_feedback_count,
        negative_feedback_count=row.negative_feedback_count,
        sensitivity=TopicSensitivity(row.sensitivity),
        status=TopicStatus(row.status),
        created_at=row.created_at,
    )


def _row_to_domain(row: DomainRow) -> Domain:
    return Domain(
        id=row.id,
        root_domain=row.root_domain,
        scope=DomainScope(row.scope),
        mapping_status=MappingStatus(row.mapping_status),
        max_depth=row.max_depth,
        max_pages=row.max_pages,
        allow_patterns=list(row.allow_patterns),
        deny_patterns=list(row.deny_patterns),
        discovered_subdomains=list(row.discovered_subdomains),
        robots_policy=RobotsPolicy(row.robots_policy),
        politeness_rpm=row.politeness_rpm,
        reliability_score=row.reliability_score,
        last_mapped_at=row.last_mapped_at,
        remap_interval_hours=row.remap_interval_hours,
        emit_recent_hours=row.emit_recent_hours,
        created_at=row.created_at,
    )


def _row_to_domain_section(row: DomainSectionRow) -> DomainSection:
    return DomainSection(
        id=row.id,
        domain_id=row.domain_id,
        parent_url=row.parent_url,
        url_prefix=row.url_prefix,
        section_title=row.section_title,
        category=row.category,
        discovery_origin=row.discovery_origin,
        sample_child_titles=list(row.sample_child_titles),
        semantic_summary=row.semantic_summary,
        activation_state=ActivationState(row.activation_state),
        created_at=row.created_at,
    )


def _row_to_source(row: SourceRow) -> Source:
    return Source(
        id=row.id,
        domain_id=row.domain_id,
        section_id=row.section_id,
        owner_tenant_id=row.owner_tenant_id,
        name=row.name,
        canonical_base_url=row.canonical_base_url,
        domain=row.domain,
        surface_type=row.surface_type,
        site_dna=SiteDnaType(row.site_dna),
        bandit_alpha=row.bandit_alpha,
        bandit_beta=row.bandit_beta,
        useful_events_count=row.useful_events_count,
        noise_events_count=row.noise_events_count,
        publish_hour_histogram=dict(row.publish_hour_histogram or {}),
        tracking_mode=TrackingMode(row.tracking_mode),
        tracking_mode_hint=TrackingModeHint(row.tracking_mode_hint),
        active_method=DetectionLayer(row.active_method),
        method_config=dict(row.method_config or {}),
        discovered_methods_history=list(row.discovered_methods_history or []),
        etag=row.etag,
        last_modified=row.last_modified,
        last_content_hash=_strip_bpchar(row.last_content_hash),
        last_text_snapshot=bytes(row.last_text_snapshot)
        if row.last_text_snapshot is not None
        else None,
        emit_recent_hours=row.emit_recent_hours,
        websub_hub_url=row.websub_hub_url,
        websub_lease_expires_at=row.websub_lease_expires_at,
        ingest_secret_encrypted=row.ingest_secret_encrypted,
        stream_cursor=row.stream_cursor,
        avg_update_cadence_sec=row.avg_update_cadence_sec,
        cache_304_ratio=row.cache_304_ratio,
        heat_score=row.heat_score,
        poll_interval_sec=row.poll_interval_sec,
        min_interval_sec=row.min_interval_sec,
        max_interval_sec=row.max_interval_sec,
        next_poll_at=row.next_poll_at,
        leased_until=row.leased_until,
        status=SourceStatus(row.status),
        consecutive_failures=row.consecutive_failures,
        baselined_at=row.baselined_at,
        created_at=row.created_at,
    )


def _row_to_frontier_page(row: CrawlFrontierPageRow) -> CrawlFrontierPage:
    return CrawlFrontierPage(
        id=row.id,
        domain_id=row.domain_id,
        canonical_url=row.canonical_url,
        depth=row.depth,
        discovered_from_url=row.discovered_from_url,
        etag=row.etag,
        last_modified=row.last_modified,
        content_hash=_strip_bpchar(row.content_hash),
        last_text_snapshot=bytes(row.last_text_snapshot)
        if row.last_text_snapshot is not None
        else None,
        heat_score=row.heat_score,
        change_count=row.change_count,
        leased_until=row.leased_until,
        next_check_at=row.next_check_at,
        status=FrontierPageStatus(row.status),
        created_at=row.created_at,
    )


def _row_to_pack(row: SourcePackRow) -> SourcePack:
    return SourcePack(
        id=row.id,
        name=row.name,
        description=row.description,
        is_global=row.is_global,
        tenant_id=row.tenant_id,
        created_at=row.created_at,
    )


def _row_to_pack_item(row: SourcePackItemRow) -> SourcePackItem:
    return SourcePackItem(
        id=row.id,
        pack_id=row.pack_id,
        domain_id=row.domain_id,
        source_id=row.source_id,
        created_at=row.created_at,
    )


def _row_to_link(row: TopicSourceLinkRow) -> TopicSourceLink:
    return TopicSourceLink(
        id=row.id,
        topic_id=row.topic_id,
        source_id=row.source_id,
        domain_id=row.domain_id,
        section_id=row.section_id,
        pack_id=row.pack_id,
        created_at=row.created_at,
    )


def _row_to_seen_item(row: SeenItemRow) -> SeenItem:
    return SeenItem(
        source_id=row.source_id,
        canonical_url=row.canonical_url,
        content_hash=row.content_hash.rstrip(),
        last_lastmod_at=row.last_lastmod_at,
        last_text_snapshot=bytes(row.last_text_snapshot)
        if row.last_text_snapshot is not None
        else None,
        first_seen_at=row.first_seen_at,
    )


def _row_to_cluster(row: StoryClusterRow) -> StoryCluster:
    return StoryCluster(
        id=row.id,
        topic_id=row.topic_id,
        primary_canonical_url=row.primary_canonical_url,
        canonical_urls=list(row.canonical_urls),
        representative_title=row.representative_title,
        centroid_embedding=bytes(row.centroid_embedding),
        entities=list(row.entities),
        source_count=row.source_count,
        first_seen_at=row.first_seen_at,
        last_seen_at=row.last_seen_at,
    )


def _row_to_websub_intent(row: WebSubPendingIntentRow) -> WebSubPendingIntent:
    return WebSubPendingIntent(
        id=row.id,
        source_id=row.source_id,
        hub_url=row.hub_url,
        topic_url=row.topic_url,
        verify_token_hash=row.verify_token_hash.rstrip(),
        secret_encrypted=row.secret_encrypted,
        lease_seconds=row.lease_seconds,
        expires_at=row.expires_at,
        verified_at=row.verified_at,
        created_at=row.created_at,
    )


def _row_to_webhook(row: WebhookSubscriptionRow) -> WebhookSubscription:
    return WebhookSubscription(
        id=row.id,
        tenant_id=row.tenant_id,
        target_url=row.target_url,
        secret_encrypted=row.secret_encrypted,
        event_types=[StoryEventType(et) for et in row.event_types],
        topic_ids=list(row.topic_ids),
        status=WebhookStatus(row.status),
        consecutive_failures=row.consecutive_failures,
        circuit_opened_at=row.circuit_opened_at,
        created_at=row.created_at,
    )


def _row_to_scrape_trigger(row: ScrapeTriggerRow) -> ScrapeTrigger:
    return ScrapeTrigger(
        id=row.id,
        dedup_key=row.dedup_key.rstrip(),
        canonical_url=row.canonical_url,
        trigger_reason=row.trigger_reason,  # type: ignore[arg-type]
        content_hash=_strip_bpchar(row.content_hash),
        diff_summary=row.diff_summary,
        source_id=row.source_id,
        domain_id=row.domain_id,
        created_at=row.created_at,
    )


def _row_to_event(row: VerifiedMatchEventRow) -> VerifiedMatchEvent:
    return VerifiedMatchEvent(
        id=row.id,
        tenant_id=row.tenant_id,
        topic_id=row.topic_id,
        source_id=row.source_id,
        domain_id=row.domain_id,
        section_id=row.section_id,
        story_cluster_id=row.story_cluster_id,
        scrape_trigger_id=row.scrape_trigger_id,
        event_type=StoryEventType(row.event_type),
        canonical_url=row.canonical_url,
        title=row.title,
        snippet=row.snippet,
        diff_summary=row.diff_summary,
        confidence=row.confidence,
        matched_tier=row.matched_tier,
        matched_keywords=list(row.matched_keywords),
        created_at=row.created_at,
    )


def _row_to_feedback(row: AlertFeedbackRow) -> AlertFeedback:
    return AlertFeedback(
        id=row.id,
        event_id=row.event_id,
        tenant_id=row.tenant_id,
        topic_id=row.topic_id,
        feedback_type=AlertFeedbackType(row.feedback_type),
        origin=FeedbackOrigin(row.origin),
        reason=row.reason,
        added_negative_keyword=row.added_negative_keyword,
        created_at=row.created_at,
    )
