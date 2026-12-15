"""Capability probing, domain mapping, and WebSub lease maintenance worker."""

from __future__ import annotations

import asyncio
import hashlib
import secrets
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode
from uuid import uuid4

from pydantic import ValidationError

from core.config import get_settings
from core.domain_mapping.mapper import SemanticDomainMapper
from core.domain_mapping.section_router import DomainSectionRouter
from core.models.domain import (
    DetectionLayer,
    MappingStatus,
    Source,
    SourceStatus,
    TrackingMode,
    TrackingModeHint,
    WebSubPendingIntent,
)
from core.models.events import ProbeJobEvent
from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.http import HttpClientPort
from core.ports.queue import QueuePort, StreamMessage
from core.ports.storage import StoragePort
from core.probing.engine import CapabilityProbeEngine
from core.probing.site_dna import classify_site_dna
from core.scheduling.rhythm import compute_next_poll_interval
from core.telemetry import get_logger

logger = get_logger(__name__)

PROBE_JOBS_STREAM = "inofra:probe_jobs"
PROBE_CONSUMER_GROUP = "probe_workers"
DEFAULT_WEBSUB_LEASE_SECONDS = 86_400
DEFAULT_WEBSUB_INTENT_TTL_SECONDS = 600


def _resolve_public_base_url(public_base_url: str | None) -> str:
    if public_base_url:
        return public_base_url.strip().rstrip("/")
    try:
        return get_settings().PUBLIC_BASE_URL.rstrip("/")
    except Exception:  # noqa: BLE001
        return "http://localhost:8000"


class ProbeWorker:
    """Consumes `inofra:probe_jobs`, runs 7-layer probes & domain mapping, and renews WebSub."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        http_client: HttpClientPort,
        probe_engine: CapabilityProbeEngine,
        domain_mapper: SemanticDomainMapper,
        section_router: DomainSectionRouter,
        public_base_url: str | None = None,
        consumer_name: str | None = None,
        visibility_timeout_ms: int = 60_000,
        max_stream_retries: int = 5,
        batch_size: int = 20,
        block_ms: int = 500,
        reaper_interval_sec: float = 15.0,
        maintenance_interval_sec: float = 300.0,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._http_client = http_client
        self._probe_engine = probe_engine
        self._domain_mapper = domain_mapper
        self._section_router = section_router
        self._public_base_url = _resolve_public_base_url(public_base_url)
        self._group = PROBE_CONSUMER_GROUP
        self._consumer_name = consumer_name or f"probe-{uuid4().hex[:8]}"
        self._visibility_timeout_ms = visibility_timeout_ms
        self._max_stream_retries = max_stream_retries
        self._batch_size = batch_size
        self._block_ms = block_ms
        self._reaper_interval_sec = reaper_interval_sec
        self._maintenance_interval_sec = maintenance_interval_sec

    async def _subscribe_websub(
        self,
        source: Source,
        *,
        hub_url: str,
        topic_url: str,
        now: datetime,
    ) -> Source:
        verify_token = secrets.token_urlsafe(24)
        verify_token_hash = hashlib.sha256(verify_token.encode("utf-8")).hexdigest()

        if source.ingest_secret_encrypted:
            secret_encrypted = source.ingest_secret_encrypted
            try:
                plaintext_secret = self._storage.decrypt_secret(secret_encrypted)
            except Exception:  # noqa: BLE001
                plaintext_secret = secrets.token_urlsafe(32)
                secret_encrypted = self._storage.encrypt_secret(plaintext_secret)
        else:
            plaintext_secret = secrets.token_urlsafe(32)
            secret_encrypted = self._storage.encrypt_secret(plaintext_secret)

        intent = WebSubPendingIntent(
            id=uuid4(),
            source_id=source.id,
            hub_url=hub_url,
            topic_url=topic_url,
            verify_token_hash=verify_token_hash,
            secret_encrypted=secret_encrypted,
            lease_seconds=DEFAULT_WEBSUB_LEASE_SECONDS,
            expires_at=now + timedelta(seconds=DEFAULT_WEBSUB_INTENT_TTL_SECONDS),
            verified_at=None,
            created_at=now,
        )
        await self._storage.create_websub_intent(intent)

        callback_url = f"{self._public_base_url}/v1/ingest/websub/{source.id}"
        form_body = urlencode(
            {
                "hub.callback": callback_url,
                "hub.mode": "subscribe",
                "hub.topic": topic_url,
                "hub.verify": "async",
                "hub.lease_seconds": str(DEFAULT_WEBSUB_LEASE_SECONDS),
                "hub.verify_token": verify_token,
                "hub.secret": plaintext_secret,
            }
        ).encode("utf-8")

        try:
            resp = await self._http_client.request(
                "POST",
                hub_url,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                raw_body=form_body,
                timeout_sec=10.0,
            )
            if resp.status_code >= 400:
                logger.warning(
                    "websub_subscribe_rejected",
                    source_id=str(source.id),
                    hub_url=hub_url,
                    status_code=resp.status_code,
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "websub_subscribe_failed",
                source_id=str(source.id),
                hub_url=hub_url,
                error=str(exc),
            )

        return source.model_copy(
            update={
                "websub_hub_url": hub_url,
                "ingest_secret_encrypted": secret_encrypted,
                "baselined_at": source.baselined_at or now,
            }
        )

    async def _handle_probe_source(self, job: ProbeJobEvent) -> None:
        source: Source | None = None
        if job.source_id is not None:
            source = await self._storage.get_source(job.source_id)
            if source is None:
                logger.warning("probe_job_source_missing", source_id=str(job.source_id))
                return
        elif job.target_url:
            canon = canonicalize_url(job.target_url)
            now = datetime.now(UTC)
            source, _created = await self._storage.create_or_get_source(
                Source(
                    id=uuid4(),
                    domain_id=job.domain_id,
                    owner_tenant_id=job.requested_by_tenant_id,
                    name=registrable_domain(canon) or canon,
                    canonical_base_url=canon,
                    domain=registrable_domain(canon),
                    tracking_mode=TrackingMode.FEED_DISCOVERY,
                    tracking_mode_hint=job.tracking_mode_hint,
                    status=SourceStatus.PROBING,
                    created_at=now,
                )
            )
        else:
            raise ValueError("PROBE_SOURCE job missing both source_id and target_url")

        target_url = job.target_url or source.canonical_base_url
        hint = (
            job.tracking_mode_hint
            if job.tracking_mode_hint != TrackingModeHint.AUTO
            else source.tracking_mode_hint
        )
        result = await self._probe_engine.probe(target_url, tracking_mode_hint=hint)

        now = datetime.now(UTC)
        attempts_history = [attempt.model_dump(mode="json") for attempt in result.attempts]
        selected_layer = result.selected_layer or source.active_method

        is_push_or_stream = result.selected_layer in {
            DetectionLayer.L1_WEBHOOK,
            DetectionLayer.L1_WEBSUB,
            DetectionLayer.L1_STREAM,
        }
        tracking_mode = (
            result.tracking_mode if result.selected_layer is not None else source.tracking_mode
        )
        method_config = (
            dict(result.method_config)
            if result.selected_layer is not None
            else dict(source.method_config)
        )
        poll_interval_sec = source.poll_interval_sec
        next_poll_at = source.next_poll_at
        consecutive_failures = source.consecutive_failures
        if result.status == SourceStatus.HEALTHY:
            if is_push_or_stream:
                next_poll_at = None
            elif (
                job.job_type == "REPROBE_SOURCE"
                or next_poll_at is None
                or source.status != SourceStatus.HEALTHY
            ):
                next_poll_at = now
            consecutive_failures = 0
        elif result.status == SourceStatus.DEGRADED:
            consecutive_failures = source.consecutive_failures + 1
            poll_interval_sec = compute_next_poll_interval(
                source.avg_update_cadence_sec,
                source.heat_score,
                source.cache_304_ratio,
                source.min_interval_sec,
                source.max_interval_sec,
                current_interval_sec=source.poll_interval_sec,
                consecutive_failures=consecutive_failures,
                now=now,
            )
            next_poll_at = now + timedelta(seconds=poll_interval_sec)
        elif result.status == SourceStatus.RESTRICTED:
            next_poll_at = None
            consecutive_failures = source.consecutive_failures + 1
        else:
            next_poll_at = None
            consecutive_failures = source.consecutive_failures + 1

        site_dna = classify_site_dna(
            source.canonical_base_url,
            active_method=selected_layer,
        )
        updated = source.model_copy(
            update={
                "active_method": selected_layer,
                "site_dna": site_dna,
                "tracking_mode": tracking_mode,
                "method_config": method_config,
                "discovered_methods_history": attempts_history,
                "status": result.status,
                "consecutive_failures": consecutive_failures,
                "poll_interval_sec": poll_interval_sec,
                "next_poll_at": next_poll_at,
                "baselined_at": (
                    (source.baselined_at or now)
                    if result.selected_layer
                    in {DetectionLayer.L1_WEBHOOK, DetectionLayer.L1_STREAM}
                    else source.baselined_at
                ),
            }
        )

        if result.selected_layer == DetectionLayer.L1_WEBSUB:
            hub_url = result.method_config.get("hub_url")
            if isinstance(hub_url, str) and hub_url.strip():
                topic_url = str(
                    result.method_config.get("topic_url") or updated.canonical_base_url
                )
                updated = await self._subscribe_websub(
                    updated,
                    hub_url=hub_url.strip(),
                    topic_url=topic_url,
                    now=now,
                )

        await self._storage.update_source(updated)

    async def _handle_map_domain(self, job: ProbeJobEvent) -> None:
        domain = None
        if job.domain_id is not None:
            domain = await self._storage.get_domain(job.domain_id)
            if domain is None:
                logger.warning("map_domain_missing", domain_id=str(job.domain_id))
                return
        elif job.target_url:
            domain, _ = await self._storage.get_or_create_domain(job.target_url)
        else:
            raise ValueError("MAP_DOMAIN job missing both domain_id and target_url")

        mapped = await self._domain_mapper.map_domain_once(domain)
        if mapped.mapping_status == MappingStatus.MAPPED:
            topics = await self._storage.list_topics_subscribed_to_domain(mapped.id)
            for topic in topics:
                await self._section_router.route_and_activate_topic(topic, mapped)

    async def _handle_message(self, message: StreamMessage) -> None:
        try:
            job = ProbeJobEvent.model_validate(message.payload)
        except ValidationError as exc:
            await self._queue.move_to_dlq(
                PROBE_JOBS_STREAM,
                self._group,
                message,
                error=f"invalid_probe_job_payload: {exc}",
            )
            return

        try:
            if job.job_type in {"PROBE_SOURCE", "REPROBE_SOURCE"}:
                await self._handle_probe_source(job)
            elif job.job_type == "MAP_DOMAIN":
                await self._handle_map_domain(job)
            else:
                raise ValueError(f"Unsupported probe job_type: {job.job_type!r}")
        except ValueError as exc:
            await self._queue.move_to_dlq(
                PROBE_JOBS_STREAM,
                self._group,
                message,
                error=str(exc),
            )
            return

        await self._queue.ack(PROBE_JOBS_STREAM, self._group, message.message_id)

    async def renew_due_websub_leases(
        self,
        *,
        ahead_seconds: int = 3600,
        limit: int = 50,
    ) -> int:
        """Send renewal WebSub subscriptions for expiring L1_WEBSUB sources."""
        now = datetime.now(UTC)
        before = now + timedelta(seconds=ahead_seconds)
        due_sources = await self._storage.list_websub_sources_due_for_renewal(
            before, limit=limit
        )
        renewed = 0
        for src in due_sources:
            hub_url = src.websub_hub_url or src.method_config.get("hub_url")
            if not isinstance(hub_url, str) or not hub_url.strip():
                continue
            topic_url = str(src.method_config.get("topic_url") or src.canonical_base_url)
            updated = await self._subscribe_websub(
                src,
                hub_url=hub_url.strip(),
                topic_url=topic_url,
                now=now,
            )
            await self._storage.update_source(updated)
            renewed += 1
        return renewed

    async def remap_due_domains(self, *, limit: int = 20) -> int:
        """Re-map domains whose remap_interval_hours has elapsed and activate new sections."""
        now = datetime.now(UTC)
        due_domains = await self._storage.list_domains_due_for_remap(now, limit=limit)
        remapped = 0
        for dom in due_domains:
            mapped = await self._domain_mapper.map_domain_once(dom)
            if mapped.mapping_status == MappingStatus.MAPPED:
                topics = await self._storage.list_topics_subscribed_to_domain(mapped.id)
                for topic in topics:
                    await self._section_router.route_and_activate_topic(topic, mapped)
            remapped += 1
        return remapped

    async def process_once(self, *, block_ms: int | None = None) -> int:
        """Consume one batch from `inofra:probe_jobs`."""
        effective_block = self._block_ms if block_ms is None else block_ms
        messages = await self._queue.consume_group(
            PROBE_JOBS_STREAM,
            self._group,
            self._consumer_name,
            count=self._batch_size,
            block_ms=effective_block,
        )
        processed = 0
        for msg in messages:
            try:
                await self._handle_message(msg)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "probe_job_processing_error",
                    message_id=msg.message_id,
                    error=str(exc),
                )
            processed += 1
        return processed

    async def reap_stalled_once(self) -> int:
        """Run XAUTOCLAIM on `inofra:probe_jobs`; route poisoned jobs to DLQ."""
        stalled = await self._queue.reclaim_stalled(
            PROBE_JOBS_STREAM,
            self._group,
            self._consumer_name,
            min_idle_ms=self._visibility_timeout_ms,
            count=self._batch_size,
        )
        reclaimed = 0
        for msg in stalled:
            reclaimed += 1
            if msg.delivery_count > self._max_stream_retries:
                logger.warning(
                    "probe_poisoned_message_dlq",
                    message_id=msg.message_id,
                    delivery_count=msg.delivery_count,
                )
                await self._queue.move_to_dlq(
                    PROBE_JOBS_STREAM,
                    self._group,
                    msg,
                    error=(
                        f"max_stream_retries_exceeded: "
                        f"{msg.delivery_count} > {self._max_stream_retries}"
                    ),
                )
            else:
                try:
                    await self._handle_message(msg)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "probe_reclaimed_job_error",
                        message_id=msg.message_id,
                        error=str(exc),
                    )
        return reclaimed

    async def _reaper_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.reap_stalled_once()
            except Exception as exc:  # noqa: BLE001
                logger.warning("probe_reaper_error", error=str(exc))
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=self._reaper_interval_sec)

    async def _maintenance_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.renew_due_websub_leases()
                await self.remap_due_domains()
            except Exception as exc:  # noqa: BLE001
                logger.warning("probe_maintenance_error", error=str(exc))
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    stop_event.wait(), timeout=self._maintenance_interval_sec
                )

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run probe consumer loop alongside periodic XAUTOCLAIM reaper and maintenance ticks."""
        stop = stop_event or asyncio.Event()
        reaper_task = asyncio.create_task(self._reaper_loop(stop))
        maintenance_task = asyncio.create_task(self._maintenance_loop(stop))
        try:
            while not stop.is_set():
                try:
                    processed = await self.process_once()
                    if processed == 0 and not stop.is_set():
                        with suppress(TimeoutError):
                            await asyncio.wait_for(stop.wait(), timeout=0.01)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("probe_loop_error", error=str(exc))
                    with suppress(TimeoutError):
                        await asyncio.wait_for(stop.wait(), timeout=0.5)
        finally:
            stop.set()
            reaper_task.cancel()
            maintenance_task.cancel()
            with suppress(asyncio.CancelledError):
                await reaper_task
            with suppress(asyncio.CancelledError):
                await maintenance_task
