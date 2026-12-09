"""Topics & subscription management routes (/v1/topics/*)."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Response, status
from pydantic import Field

from api.auth import AuthDep
from api.deps import (
    PROBE_JOBS_STREAM,
    EmbedderDep,
    QueueDep,
    SectionRouterDep,
    SettingsDep,
    StorageDep,
    VectorStoreDep,
    enforce_rate_limit,
    invalidate_kw_scopes,
    scope_keys_from_links,
    sync_topic_vector,
)
from core.config import Settings
from core.models.domain import (
    InofraModel,
    MappingStatus,
    Source,
    SourceStatus,
    TenantRole,
    Topic,
    TopicSensitivity,
    TopicSourceLink,
    TopicStatus,
    TrackingModeHint,
)
from core.models.events import ProbeJobEvent
from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from integrations.http.ssrf import SSRFError, async_validate_safe_url

router = APIRouter(prefix="/v1/topics", tags=["topics"])


class CreateTopicRequest(InofraModel):
    name: str = Field(min_length=1, max_length=256)
    prompt: str = Field(min_length=1, max_length=4000)
    keywords: list[str] = Field(default_factory=list)
    must_contain: list[str] = Field(default_factory=list)
    negative_keywords: list[str] = Field(default_factory=list)
    complex_rule: str | None = None
    sensitivity: TopicSensitivity = TopicSensitivity.BALANCED


class UpdateTopicRequest(InofraModel):
    name: str | None = Field(default=None, min_length=1, max_length=256)
    prompt: str | None = Field(default=None, min_length=1, max_length=4000)
    keywords: list[str] | None = None
    must_contain: list[str] | None = None
    negative_keywords: list[str] | None = None
    complex_rule: str | None = None
    sensitivity: TopicSensitivity | None = None
    status: TopicStatus | None = None


class TopicResponse(InofraModel):
    topic: Topic


class TopicListResponse(InofraModel):
    items: list[Topic]


class TopicDetailResponse(InofraModel):
    topic: Topic
    subscriptions: list[TopicSourceLink]


class AddSubscriptionRequest(InofraModel):
    source_id: UUID | None = None
    domain_id: UUID | None = None
    pack_id: UUID | None = None
    url: str | None = None
    tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO


class AddSubscriptionResponse(InofraModel):
    links: list[TopicSourceLink]
    activated_section_ids: list[UUID]


def _validate_complex_rule(complex_rule: str | None, settings: Settings) -> str | None:
    if complex_rule is None:
        return None
    cleaned = complex_rule.strip()
    if not cleaned:
        return None
    if not settings.GEMINI_API_KEY.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="complex_rule requires GEMINI_API_KEY to be configured",
        )
    return cleaned


async def _reactivate_source_if_dormant(
    source: Source,
    *,
    requested_by_tenant_id: UUID,
    storage: StoragePort,
    queue: QueuePort,
    activated_section_ids: list[UUID],
    now: datetime,
) -> Source:
    if source.status != SourceStatus.DORMANT:
        return source
    updated = await storage.update_source(
        source.model_copy(update={"status": SourceStatus.PROBING})
    )
    if updated.section_id is not None:
        sec, _, _ = await storage.activate_section_and_ensure_source(updated.section_id)
        if sec.id not in activated_section_ids:
            activated_section_ids.append(sec.id)
    job = ProbeJobEvent(
        job_id=uuid4(),
        job_type="PROBE_SOURCE",
        source_id=updated.id,
        domain_id=updated.domain_id,
        target_url=updated.canonical_base_url,
        tracking_mode_hint=updated.tracking_mode_hint,
        requested_by_tenant_id=requested_by_tenant_id,
        created_at=now,
    )
    await queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))
    return updated


async def _collect_candidate_source_ids_for_links(
    links: list[TopicSourceLink],
    storage: StoragePort,
) -> list[UUID]:
    source_ids: list[UUID] = []
    for link in links:
        if link.source_id is not None:
            source_ids.append(link.source_id)
        if link.section_id is not None:
            sec_src = await storage.get_source_by_section_id(link.section_id)
            if sec_src is not None:
                source_ids.append(sec_src.id)
        if link.domain_id is not None and link.section_id is None:
            sections = await storage.list_domain_sections(
                link.domain_id, tenant_id=None, is_admin=True
            )
            for sec, _ in sections:
                sec_src = await storage.get_source_by_section_id(sec.id)
                if sec_src is not None:
                    source_ids.append(sec_src.id)
        if link.pack_id is not None:
            pack_items = await storage.list_pack_items(link.pack_id)
            for item in pack_items:
                if item.source_id is not None:
                    source_ids.append(item.source_id)
                if item.domain_id is not None:
                    sections = await storage.list_domain_sections(
                        item.domain_id, tenant_id=None, is_admin=True
                    )
                    for sec, _ in sections:
                        sec_src = await storage.get_source_by_section_id(sec.id)
                        if sec_src is not None:
                            source_ids.append(sec_src.id)
    return list(dict.fromkeys(source_ids))


@router.post("", status_code=status.HTTP_201_CREATED, response_model=TopicResponse)
async def create_topic(
    body: CreateTopicRequest,
    auth: AuthDep,
    settings: SettingsDep,
    storage: StorageDep,
    queue: QueueDep,
    vector_store: VectorStoreDep,
    embedder: EmbedderDep,
) -> TopicResponse:
    await enforce_rate_limit(
        queue, bucket="topics_create", tenant_id=auth.tenant_id, limit=30, window_sec=60
    )
    name = body.name.strip()
    prompt = body.prompt.strip()
    if not name or not prompt:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Topic name and prompt must be non-empty",
        )
    complex_rule = _validate_complex_rule(body.complex_rule, settings)

    topic = Topic(
        id=uuid4(),
        tenant_id=auth.tenant_id,
        name=name,
        prompt=prompt,
        keywords=[k.strip() for k in body.keywords if k and k.strip()],
        must_contain=[k.strip() for k in body.must_contain if k and k.strip()],
        negative_keywords=[k.strip() for k in body.negative_keywords if k and k.strip()],
        complex_rule=complex_rule,
        sensitivity=body.sensitivity,
        status=TopicStatus.ACTIVE,
        created_at=datetime.now(UTC),
    )
    created = await storage.create_topic(topic)
    await sync_topic_vector(
        created,
        storage=storage,
        vector_store=vector_store,
        embedder=embedder,
        links=[],
    )
    return TopicResponse(topic=created)


@router.get("", response_model=TopicListResponse)
async def list_topics(auth: AuthDep, storage: StorageDep) -> TopicListResponse:
    items = await storage.list_topics(auth.tenant_id)
    return TopicListResponse(items=items)


@router.get("/{topic_id}", response_model=TopicDetailResponse)
async def get_topic(
    topic_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
) -> TopicDetailResponse:
    topic = await storage.get_topic(topic_id)
    if topic is None or topic.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Topic not found")
    subscriptions = await storage.list_topic_links(topic_id)
    return TopicDetailResponse(topic=topic, subscriptions=subscriptions)


@router.patch("/{topic_id}", response_model=TopicResponse)
async def update_topic(
    topic_id: UUID,
    body: UpdateTopicRequest,
    auth: AuthDep,
    settings: SettingsDep,
    storage: StorageDep,
    queue: QueueDep,
    vector_store: VectorStoreDep,
    embedder: EmbedderDep,
) -> TopicResponse:
    existing = await storage.get_topic(topic_id)
    if existing is None or existing.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Topic not found")

    updates: dict[str, object] = {}
    if "name" in body.model_fields_set and body.name is not None:
        cleaned_name = body.name.strip()
        if not cleaned_name:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Topic name must be non-empty",
            )
        updates["name"] = cleaned_name
    if "prompt" in body.model_fields_set and body.prompt is not None:
        cleaned_prompt = body.prompt.strip()
        if not cleaned_prompt:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Topic prompt must be non-empty",
            )
        updates["prompt"] = cleaned_prompt
    if "keywords" in body.model_fields_set and body.keywords is not None:
        updates["keywords"] = [k.strip() for k in body.keywords if k and k.strip()]
    if "must_contain" in body.model_fields_set and body.must_contain is not None:
        updates["must_contain"] = [k.strip() for k in body.must_contain if k and k.strip()]
    if "negative_keywords" in body.model_fields_set and body.negative_keywords is not None:
        updates["negative_keywords"] = [
            k.strip() for k in body.negative_keywords if k and k.strip()
        ]
    if "complex_rule" in body.model_fields_set:
        updates["complex_rule"] = _validate_complex_rule(body.complex_rule, settings)
    else:
        _validate_complex_rule(existing.complex_rule, settings)
    if "sensitivity" in body.model_fields_set and body.sensitivity is not None:
        updates["sensitivity"] = body.sensitivity
    if "status" in body.model_fields_set and body.status is not None:
        updates["status"] = body.status

    updated_topic = await storage.update_topic(existing.model_copy(update=updates))
    links = await sync_topic_vector(
        updated_topic,
        storage=storage,
        vector_store=vector_store,
        embedder=embedder,
    )
    await invalidate_kw_scopes(queue, scope_keys_from_links(links))
    return TopicResponse(topic=updated_topic)


@router.delete("/{topic_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_topic(
    topic_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
    vector_store: VectorStoreDep,
) -> Response:
    existing = await storage.get_topic(topic_id)
    if existing is None or existing.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Topic not found")

    links = await storage.list_topic_links(topic_id)
    candidate_source_ids = await _collect_candidate_source_ids_for_links(links, storage)
    scope_keys = scope_keys_from_links(links)

    await storage.delete_topic(topic_id)
    for sid in candidate_source_ids:
        if await storage.deactivate_unused_surface(sid):
            await queue.purge_stream(PROBE_JOBS_STREAM, source_id=sid)
            await queue.purge_stream("inofra:raw_sightings", source_id=sid)
    await vector_store.delete_topic_vector(topic_id)
    await invalidate_kw_scopes(queue, scope_keys)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/{topic_id}/subscriptions",
    status_code=status.HTTP_201_CREATED,
    response_model=AddSubscriptionResponse,
)
async def add_topic_subscription(
    topic_id: UUID,
    body: AddSubscriptionRequest,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
    vector_store: VectorStoreDep,
    embedder: EmbedderDep,
    section_router: SectionRouterDep,
) -> AddSubscriptionResponse:
    await enforce_rate_limit(
        queue, bucket="topics_subscribe", tenant_id=auth.tenant_id, limit=60, window_sec=60
    )
    topic = await storage.get_topic(topic_id)
    if topic is None or topic.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Topic not found")

    if (
        body.source_id is None
        and body.domain_id is None
        and body.pack_id is None
        and (body.url is None or not body.url.strip())
    ):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Must specify source_id, domain_id, pack_id, or url",
        )

    now = datetime.now(UTC)
    existing_links = await storage.list_topic_links(topic.id)
    prev_link_ids = {link.id for link in existing_links}
    touched_links: list[TopicSourceLink] = []
    activated_section_ids: list[UUID] = []

    target_source: Source | None = None
    if body.source_id is not None:
        target_source = await storage.get_source(body.source_id)
        if target_source is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Source not found")
        if (
            target_source.owner_tenant_id is not None
            and target_source.owner_tenant_id != auth.tenant_id
            and auth.role != TenantRole.ADMIN
        ):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cannot subscribe to another tenant's private source",
            )
    elif body.url is not None and body.url.strip():
        try:
            await async_validate_safe_url(body.url.strip(), allowed_schemes=("http", "https"))
        except SSRFError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Unsafe subscription URL: {exc}",
            ) from exc
        try:
            canon_url = canonicalize_url(body.url)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"Invalid URL: {exc}",
            ) from exc
        dom = registrable_domain(canon_url)
        target_source, src_created = await storage.create_or_get_source(
            Source(
                id=uuid4(),
                name=dom or canon_url,
                canonical_base_url=canon_url,
                domain=dom,
                tracking_mode_hint=body.tracking_mode_hint,
                status=SourceStatus.PROBING,
                created_at=now,
            )
        )
        if (
            target_source.owner_tenant_id is not None
            and target_source.owner_tenant_id != auth.tenant_id
            and auth.role != TenantRole.ADMIN
        ):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cannot subscribe to another tenant's private source",
            )
        if src_created:
            probe_job = ProbeJobEvent(
                job_id=uuid4(),
                job_type="PROBE_SOURCE",
                source_id=target_source.id,
                domain_id=target_source.domain_id,
                target_url=target_source.canonical_base_url,
                tracking_mode_hint=target_source.tracking_mode_hint,
                requested_by_tenant_id=auth.tenant_id,
                created_at=now,
            )
            await queue.publish(PROBE_JOBS_STREAM, probe_job.model_dump(mode="json"))

    if target_source is not None:
        target_source = await _reactivate_source_if_dormant(
            target_source,
            requested_by_tenant_id=auth.tenant_id,
            storage=storage,
            queue=queue,
            activated_section_ids=activated_section_ids,
            now=now,
        )
        existing_src_link = next(
            (link for link in existing_links if link.source_id == target_source.id),
            None,
        )
        if existing_src_link is not None:
            touched_links.append(existing_src_link)
        else:
            new_link, _ = await storage.ensure_topic_source_link(
                TopicSourceLink(
                    id=uuid4(),
                    topic_id=topic.id,
                    source_id=target_source.id,
                    created_at=now,
                )
            )
            touched_links.append(new_link)

    if body.domain_id is not None:
        domain = await storage.get_domain(body.domain_id)
        if domain is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Domain not found")
        existing_dom_link = next(
            (
                link
                for link in existing_links
                if link.domain_id == domain.id and link.section_id is None and link.pack_id is None
            ),
            None,
        )
        if existing_dom_link is not None:
            touched_links.append(existing_dom_link)
        else:
            new_dom_link, _ = await storage.ensure_topic_source_link(
                TopicSourceLink(
                    id=uuid4(),
                    topic_id=topic.id,
                    domain_id=domain.id,
                    created_at=now,
                )
            )
            touched_links.append(new_dom_link)

        if domain.mapping_status == MappingStatus.MAPPED:
            activated = await section_router.route_and_activate_topic(topic, domain)
            for sec in activated:
                if sec.id not in activated_section_ids:
                    activated_section_ids.append(sec.id)
        elif domain.mapping_status in {MappingStatus.UNMAPPED, MappingStatus.FAILED}:
            map_job = ProbeJobEvent(
                job_id=uuid4(),
                job_type="MAP_DOMAIN",
                domain_id=domain.id,
                target_url=f"https://{domain.root_domain}/",
                requested_by_tenant_id=auth.tenant_id,
                created_at=now,
            )
            await queue.publish(PROBE_JOBS_STREAM, map_job.model_dump(mode="json"))

    if body.pack_id is not None:
        pack = await storage.get_pack(body.pack_id)
        if pack is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Pack not found")
        if (
            not pack.is_global
            and pack.tenant_id != auth.tenant_id
            and auth.role != TenantRole.ADMIN
        ):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Cannot subscribe to another tenant's private pack",
            )

        existing_pack_link = next(
            (
                link
                for link in existing_links
                if link.pack_id == pack.id
                and link.source_id is None
                and link.domain_id is None
                and link.section_id is None
            ),
            None,
        )
        if existing_pack_link is not None:
            touched_links.append(existing_pack_link)
        else:
            new_pack_link, _ = await storage.ensure_topic_source_link(
                TopicSourceLink(
                    id=uuid4(),
                    topic_id=topic.id,
                    pack_id=pack.id,
                    created_at=now,
                )
            )
            touched_links.append(new_pack_link)

        pack_items = await storage.list_pack_items(pack.id)
        for item in pack_items:
            if item.source_id is not None:
                p_src = await storage.get_source(item.source_id)
                if p_src is not None:
                    await _reactivate_source_if_dormant(
                        p_src,
                        requested_by_tenant_id=auth.tenant_id,
                        storage=storage,
                        queue=queue,
                        activated_section_ids=activated_section_ids,
                        now=now,
                    )
            if item.domain_id is not None:
                p_dom = await storage.get_domain(item.domain_id)
                if p_dom is not None:
                    if p_dom.mapping_status == MappingStatus.MAPPED:
                        activated = await section_router.route_and_activate_topic(topic, p_dom)
                        for sec in activated:
                            if sec.id not in activated_section_ids:
                                activated_section_ids.append(sec.id)
                    elif p_dom.mapping_status in {MappingStatus.UNMAPPED, MappingStatus.FAILED}:
                        map_job = ProbeJobEvent(
                            job_id=uuid4(),
                            job_type="MAP_DOMAIN",
                            domain_id=p_dom.id,
                            target_url=f"https://{p_dom.root_domain}/",
                            requested_by_tenant_id=auth.tenant_id,
                            created_at=now,
                        )
                        await queue.publish(PROBE_JOBS_STREAM, map_job.model_dump(mode="json"))

    all_links = await sync_topic_vector(
        topic,
        storage=storage,
        vector_store=vector_store,
        embedder=embedder,
    )
    newly_created_links = [link for link in all_links if link.id not in prev_link_ids]
    result_links = newly_created_links or touched_links

    await invalidate_kw_scopes(queue, scope_keys_from_links(result_links))
    return AddSubscriptionResponse(
        links=result_links,
        activated_section_ids=activated_section_ids,
    )


@router.delete("/{topic_id}/subscriptions/{link_id}", status_code=status.HTTP_204_NO_CONTENT)
async def remove_topic_subscription(
    topic_id: UUID,
    link_id: UUID,
    auth: AuthDep,
    storage: StorageDep,
    queue: QueueDep,
    vector_store: VectorStoreDep,
    embedder: EmbedderDep,
) -> Response:
    topic = await storage.get_topic(topic_id)
    if topic is None or topic.tenant_id != auth.tenant_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Topic not found")

    removed = await storage.remove_topic_source_link(topic_id, link_id)
    if removed is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Subscription link not found"
        )

    candidate_source_ids = await _collect_candidate_source_ids_for_links([removed], storage)
    for sid in candidate_source_ids:
        if await storage.deactivate_unused_surface(sid):
            await queue.purge_stream(PROBE_JOBS_STREAM, source_id=sid)
            await queue.purge_stream("inofra:raw_sightings", source_id=sid)

    await sync_topic_vector(
        topic,
        storage=storage,
        vector_store=vector_store,
        embedder=embedder,
    )
    await invalidate_kw_scopes(queue, scope_keys_from_links([removed]))
    return Response(status_code=status.HTTP_204_NO_CONTENT)
