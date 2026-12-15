"""Adaptive source poller and Change-Graph crawl frontier worker."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Sequence
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from bs4 import BeautifulSoup

from core.domain_mapping.frontier import (
    MAX_LASTMOD_DIFFS_PER_POLL,
    ChangeGraphFrontier,
    SitemapLastmodDiffTrigger,
)
from core.learning.bandit import compute_bandit_multiplier
from core.models.domain import (
    CrawlFrontierPage,
    DetectionLayer,
    Domain,
    FrontierPageStatus,
    RobotsPolicy,
    SelfHealAction,
    Source,
    SourceStatus,
    TrackingMode,
)
from core.models.events import ProbeJobEvent, RawSighting
from core.normalization.dedup import PollerBaseliner
from core.ports.discovery import SitemapEntry, SourceAdapterProtocol
from core.ports.http import HttpClientPort
from core.ports.politeness import PolitenessLimiterPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.probing.engine import SelfHealingPolicy, SourceFetchError, detect_captcha
from core.scheduling.rhythm import compute_next_poll_interval
from core.telemetry import POLLS_TOTAL, STAGE_LATENCY_SECONDS, get_logger

logger = get_logger(__name__)

RAW_SIGHTINGS_STREAM = "inofra:raw_sightings"
PROBE_JOBS_STREAM = "inofra:probe_jobs"
_PUSH_ONLY_LAYERS = frozenset(
    {
        DetectionLayer.L1_WEBHOOK,
        DetectionLayer.L1_WEBSUB,
        DetectionLayer.L1_STREAM,
    }
)
_WHITESPACE_RE = re.compile(r"\s+")


def _poll_target_url(source: Source) -> str:
    cfg = source.method_config
    for key in ("feed_url", "sitemap_url", "api_url"):
        val = cfg.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return source.canonical_base_url


def _extract_html_title_sync(html: str, fallback_url: str) -> str:
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")
    title_tag = soup.find("title")
    if title_tag is not None:
        cleaned = _WHITESPACE_RE.sub(" ", title_tag.get_text(" ", strip=True)).strip()
        if cleaned:
            return cleaned
    h1 = soup.find("h1")
    if h1 is not None:
        cleaned = _WHITESPACE_RE.sub(" ", h1.get_text(" ", strip=True)).strip()
        if cleaned:
            return cleaned
    return fallback_url


class PollerWorker:
    """Executes adaptive due-source polls, Poll #1 baselining, and frontier diff sweeps."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        http_client: HttpClientPort,
        politeness: PolitenessLimiterPort,
        adapters: Sequence[SourceAdapterProtocol],
        self_healing: SelfHealingPolicy | None = None,
        baseliner: PollerBaseliner | None = None,
        frontier: ChangeGraphFrontier | None = None,
        lastmod_trigger: SitemapLastmodDiffTrigger | None = None,
        max_lastmod_diffs_per_poll: int = MAX_LASTMOD_DIFFS_PER_POLL,
        lease_ttl_ms: int = 60_000,
        poll_interval_tick_sec: float = 5.0,
        frontier_interval_tick_sec: float = 10.0,
        max_concurrency: int = 12,
        frontier_max_concurrency: int = 8,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._http_client = http_client
        self._politeness = politeness
        self._adapters: dict[DetectionLayer, SourceAdapterProtocol] = {
            adapter.layer: adapter for adapter in adapters
        }
        self._self_healing = self_healing or SelfHealingPolicy()
        self._baseliner = baseliner or PollerBaseliner(storage)
        self._frontier = frontier or ChangeGraphFrontier()
        self._lastmod_trigger = lastmod_trigger or SitemapLastmodDiffTrigger(
            storage, max_diffs_per_poll=max_lastmod_diffs_per_poll
        )
        self._lease_ttl_ms = lease_ttl_ms
        self._poll_interval_tick_sec = poll_interval_tick_sec
        self._frontier_interval_tick_sec = frontier_interval_tick_sec
        self._max_concurrency = max(1, max_concurrency)
        self._frontier_max_concurrency = max(1, frontier_max_concurrency)

    async def _get_domain_cached(
        self, domain_id: UUID | None, cache: dict[UUID, Domain | None]
    ) -> Domain | None:
        if domain_id is None:
            return None
        if domain_id not in cache:
            cache[domain_id] = await self._storage.get_domain(domain_id)
        return cache[domain_id]

    async def _handle_poll_failure(
        self,
        source: Source,
        exc: BaseException,
        *,
        now: datetime,
    ) -> None:
        new_failures = source.consecutive_failures + 1
        err_headers = exc.headers if isinstance(exc, SourceFetchError) else None
        decision = self._self_healing.evaluate_with_details(
            consecutive_failures=new_failures,
            error=exc,
        )
        POLLS_TOTAL.labels(layer=source.active_method.value, status="error").inc()

        if decision.action == SelfHealAction.RESTRICTED:
            await self._storage.update_source(
                source.model_copy(
                    update={
                        "status": SourceStatus.RESTRICTED,
                        "consecutive_failures": new_failures,
                        "next_poll_at": None,
                    }
                )
            )
            return

        if decision.action == SelfHealAction.REPROBE:
            await self._storage.update_source(
                source.model_copy(
                    update={
                        "status": SourceStatus.PROBING,
                        "consecutive_failures": new_failures,
                        "next_poll_at": None,
                    }
                )
            )
            job = ProbeJobEvent(
                job_id=uuid4(),
                job_type="REPROBE_SOURCE",
                source_id=source.id,
                domain_id=source.domain_id,
                target_url=source.canonical_base_url,
                tracking_mode_hint=source.tracking_mode_hint,
                created_at=now,
            )
            await self._queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))
            return

        # RETRY_BACKOFF (including HTTP 429; never marks RESTRICTED)
        interval = compute_next_poll_interval(
            source.avg_update_cadence_sec,
            source.heat_score,
            source.cache_304_ratio,
            source.min_interval_sec,
            source.max_interval_sec,
            current_interval_sec=source.poll_interval_sec,
            consecutive_failures=new_failures,
            headers=err_headers,
            now=now,
        )
        if decision.retry_after_sec is not None and decision.retry_after_sec > 0:
            interval = max(interval, decision.retry_after_sec)

        await self._storage.update_source(
            source.model_copy(
                update={
                    "status": SourceStatus.DEGRADED,
                    "consecutive_failures": new_failures,
                    "poll_interval_sec": interval,
                    "next_poll_at": now + timedelta(seconds=interval),
                    "leased_until": None,
                }
            )
        )

    async def _poll_single_source(
        self,
        source: Source,
        *,
        domain_cache: dict[UUID, Domain | None],
        now: datetime,
    ) -> None:
        if (
            source.status == SourceStatus.DEGRADED
            and source.discovered_methods_history
            and not any(
                bool(a.get("succeeded"))
                for a in source.discovered_methods_history
                if isinstance(a, dict)
            )
        ):
            await self._storage.update_source(
                source.model_copy(
                    update={
                        "status": SourceStatus.PROBING,
                        "next_poll_at": None,
                        "leased_until": None,
                    }
                )
            )
            job = ProbeJobEvent(
                job_id=uuid4(),
                job_type="REPROBE_SOURCE",
                source_id=source.id,
                domain_id=source.domain_id,
                target_url=source.canonical_base_url,
                tracking_mode_hint=source.tracking_mode_hint,
                created_at=now,
            )
            await self._queue.publish(PROBE_JOBS_STREAM, job.model_dump(mode="json"))
            return

        if source.active_method in _PUSH_ONLY_LAYERS:
            return
        adapter = self._adapters.get(source.active_method)
        if adapter is None:
            logger.warning(
                "poller_missing_adapter",
                source_id=str(source.id),
                layer=source.active_method.value,
            )
            return

        domain = await self._get_domain_cached(source.domain_id, domain_cache)
        rpm = domain.politeness_rpm if domain is not None else 30
        robots_policy = (
            domain.robots_policy if domain is not None else RobotsPolicy.RESPECT
        )
        target_url = _poll_target_url(source)

        decision, slot_token = await self._politeness.check_and_acquire(
            target_url,
            rpm=rpm,
            robots_policy=robots_policy,
        )
        if not decision.allowed:
            if decision.reason == "robots_disallow":
                await self._storage.update_source(
                    source.model_copy(
                        update={
                            "status": SourceStatus.RESTRICTED,
                            "next_poll_at": None,
                            "leased_until": None,
                        }
                    )
                )
            else:
                delay = max(1, decision.retry_after_sec or 30)
                await self._storage.update_source(
                    source.model_copy(
                        update={
                            "next_poll_at": now + timedelta(seconds=delay),
                            "leased_until": None,
                        }
                    )
                )
            return

        try:
            with STAGE_LATENCY_SECONDS.labels(
                layer=source.active_method.value, method="poll"
            ).time():
                try:
                    items, meta = await adapter.fetch_items(source)
                except Exception as exc:  # noqa: BLE001
                    if isinstance(exc, SourceFetchError) and exc.status_code is not None:
                        await self._politeness.record_response(
                            target_url, exc.status_code, exc.headers
                        )
                    await self._handle_poll_failure(source, exc, now=now)
                    return
        finally:
            await self._politeness.release(target_url, slot_token)

        raw_headers = meta.get("headers")
        resp_headers: dict[str, str] = (
            dict(raw_headers) if isinstance(raw_headers, dict) else {}
        )
        raw_status = meta.get("status_code")
        if isinstance(raw_status, int):
            await self._politeness.record_response(target_url, raw_status, resp_headers)

        not_modified = bool(meta.get("not_modified", False))
        new_304_ratio = round(
            0.8 * source.cache_304_ratio + 0.2 * (1.0 if not_modified else 0.0), 4
        )

        current_source = source
        if not_modified:
            POLLS_TOTAL.labels(layer=source.active_method.value, status="not_modified").inc()
        else:
            POLLS_TOTAL.labels(layer=source.active_method.value, status="ok").inc()
            sightings: list[RawSighting] = []
            if current_source.baselined_at is None:
                lease = self._queue.make_lease(
                    f"lease:poll:{current_source.id}", ttl_ms=self._lease_ttl_ms
                )
                if not await lease.acquire():
                    return
                try:
                    fresh = await self._storage.get_source(current_source.id)
                    if fresh is None:
                        return
                    sightings = await self._baseliner.apply_poll_batch(
                        fresh, items, now=now
                    )
                    current_source = await self._storage.get_source(fresh.id) or fresh
                finally:
                    await lease.release()
            else:
                sightings = await self._baseliner.apply_poll_batch(
                    current_source, items, now=now
                )
                current_source = (
                    await self._storage.get_source(current_source.id) or current_source
                )

            raw_lastmod = meta.get("lastmod_entries")
            if isinstance(raw_lastmod, list) and raw_lastmod and domain is not None:
                entries = [e for e in raw_lastmod if isinstance(e, SitemapEntry)]
                if entries:
                    await self._lastmod_trigger.enqueue_lastmod_diffs(
                        domain, current_source.id, entries, now=now
                    )

            for sighting in sightings:
                await self._queue.publish(
                    RAW_SIGHTINGS_STREAM, sighting.model_dump(mode="json")
                )

        bandit_mult = compute_bandit_multiplier(
            current_source.bandit_alpha,
            current_source.bandit_beta,
            publish_hour_histogram=current_source.publish_hour_histogram,
            now_utc_hour=now.hour,
        )
        next_interval = compute_next_poll_interval(
            current_source.avg_update_cadence_sec,
            current_source.heat_score,
            new_304_ratio,
            current_source.min_interval_sec,
            current_source.max_interval_sec,
            current_interval_sec=current_source.poll_interval_sec,
            consecutive_failures=0,
            bandit_multiplier=bandit_mult,
            headers=resp_headers,
            now=now,
        )

        new_etag = meta.get("etag") if meta.get("etag") is not None else current_source.etag
        new_lm = (
            meta.get("last_modified")
            if meta.get("last_modified") is not None
            else current_source.last_modified
        )
        new_hash = (
            meta.get("last_content_hash")
            if meta.get("last_content_hash") is not None
            else current_source.last_content_hash
        )
        new_snap = (
            meta.get("last_text_snapshot")
            if meta.get("last_text_snapshot") is not None
            else current_source.last_text_snapshot
        )

        await self._storage.update_source(
            current_source.model_copy(
                update={
                    "etag": new_etag,
                    "last_modified": new_lm,
                    "last_content_hash": new_hash,
                    "last_text_snapshot": new_snap,
                    "cache_304_ratio": new_304_ratio,
                    "poll_interval_sec": next_interval,
                    "next_poll_at": now + timedelta(seconds=next_interval),
                    "leased_until": None,
                    "status": SourceStatus.HEALTHY,
                    "consecutive_failures": 0,
                }
            )
        )

    async def poll_due_sources_once(
        self,
        *,
        now: datetime | None = None,
        limit: int = 100,
        lease_seconds: int = 120,
    ) -> int:
        """Claim due sources with row leases and poll them with bounded concurrency."""
        ref_now = now or datetime.now(UTC)
        due_sources = await self._storage.claim_due_sources_batch(
            ref_now, limit=limit, lease_seconds=lease_seconds
        )
        if not due_sources:
            return 0

        domain_cache: dict[UUID, Domain | None] = {}
        sem = asyncio.Semaphore(self._max_concurrency)

        async def _run_one(src: Source) -> None:
            async with sem:
                try:
                    await self._poll_single_source(
                        src, domain_cache=domain_cache, now=ref_now
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "poller_unexpected_source_error",
                        source_id=str(src.id),
                        error=str(exc),
                    )
                    with suppress(Exception):
                        await self._storage.update_source(
                            src.model_copy(update={"leased_until": None})
                        )

        await asyncio.gather(*(_run_one(s) for s in due_sources))
        return len(due_sources)

    async def _sweep_single_frontier_page(
        self,
        page: CrawlFrontierPage,
        *,
        domain_cache: dict[UUID, Domain | None],
        now: datetime,
    ) -> None:
        domain = await self._get_domain_cached(page.domain_id, domain_cache)
        if domain is None:
            await self._storage.update_frontier_page_after_fetch(
                page.model_copy(
                    update={
                        "status": FrontierPageStatus.FAILED,
                        "next_check_at": now + timedelta(hours=1),
                        "leased_until": None,
                    }
                )
            )
            return

        decision, slot_token = await self._politeness.check_and_acquire(
            page.canonical_url,
            rpm=domain.politeness_rpm,
            robots_policy=domain.robots_policy,
        )
        if not decision.allowed:
            delay = max(1, decision.retry_after_sec or 30)
            new_status = (
                FrontierPageStatus.RESTRICTED
                if decision.reason == "robots_disallow"
                else page.status
            )
            await self._storage.update_frontier_page_after_fetch(
                page.model_copy(
                    update={
                        "status": new_status,
                        "next_check_at": now + timedelta(seconds=delay),
                        "leased_until": None,
                    }
                )
            )
            return

        try:
            try:
                resp = await self._http_client.request(
                    "GET",
                    page.canonical_url,
                    etag=page.etag,
                    last_modified=page.last_modified,
                    timeout_sec=15.0,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "frontier_fetch_error",
                    page_id=str(page.id),
                    url=page.canonical_url,
                    error=str(exc),
                )
                await self._storage.update_frontier_page_after_fetch(
                    page.model_copy(
                        update={
                            "status": FrontierPageStatus.FAILED,
                            "next_check_at": now + timedelta(minutes=15),
                            "leased_until": None,
                        }
                    )
                )
                return

            await self._politeness.record_response(
                page.canonical_url, resp.status_code, resp.headers
            )
        finally:
            await self._politeness.release(page.canonical_url, slot_token)

        if resp.not_modified:
            updated_heat, next_sec = self._frontier._compute_schedule(  # noqa: SLF001
                page.heat_score, False
            )
            await self._storage.update_frontier_page_after_fetch(
                page.model_copy(
                    update={
                        "etag": resp.etag or page.etag,
                        "last_modified": resp.last_modified or page.last_modified,
                        "heat_score": updated_heat,
                        "next_check_at": now + timedelta(seconds=next_sec),
                        "status": FrontierPageStatus.FETCHED,
                        "leased_until": None,
                    }
                )
            )
            return

        if resp.status_code in {401, 403, 451} or detect_captcha(resp.body, resp.headers):
            await self._storage.update_frontier_page_after_fetch(
                page.model_copy(
                    update={
                        "status": FrontierPageStatus.RESTRICTED,
                        "next_check_at": now + timedelta(hours=24),
                        "leased_until": None,
                    }
                )
            )
            return

        if resp.status_code >= 400:
            delay_sec = 900
            if resp.status_code == 429:
                delay_sec = max(60, self._self_healing.evaluate_with_details(
                    status_code=429, headers=resp.headers
                ).retry_after_sec or 60)
            await self._storage.update_frontier_page_after_fetch(
                page.model_copy(
                    update={
                        "status": FrontierPageStatus.FAILED,
                        "next_check_at": now + timedelta(seconds=delay_sec),
                        "leased_until": None,
                    }
                )
            )
            return

        html = resp.body.decode("utf-8", errors="replace")
        step_res = await self._frontier.step(
            domain,
            page.canonical_url,
            html,
            prev_hash=page.content_hash,
            prev_text=page.last_text_snapshot,
            current_heat_score=page.heat_score,
        )

        if step_res.new_linked_urls and page.depth + 1 <= domain.max_depth:
            child_pages = [
                CrawlFrontierPage(
                    id=uuid4(),
                    domain_id=domain.id,
                    canonical_url=child_url,
                    depth=page.depth + 1,
                    discovered_from_url=page.canonical_url,
                    heat_score=0.5,
                    next_check_at=now,
                    status=FrontierPageStatus.PENDING,
                    created_at=now,
                )
                for child_url in step_res.new_linked_urls[: domain.max_pages]
            ]
            if child_pages:
                await self._storage.enqueue_frontier_pages(child_pages)

        await self._storage.update_frontier_page_after_fetch(
            page.model_copy(
                update={
                    "etag": resp.etag or page.etag,
                    "last_modified": resp.last_modified or page.last_modified,
                    "content_hash": step_res.new_hash,
                    "last_text_snapshot": step_res.new_text_snapshot,
                    "heat_score": step_res.updated_heat_score,
                    "change_count": page.change_count + (1 if step_res.page_changed else 0),
                    "next_check_at": now + timedelta(seconds=step_res.next_check_sec),
                    "status": FrontierPageStatus.FETCHED,
                    "leased_until": None,
                }
            )
        )

        if step_res.page_changed:
            page_title = await asyncio.to_thread(
                _extract_html_title_sync, html, page.canonical_url
            )
            snippet = step_res.new_text_snapshot.decode("utf-8", errors="replace")[:300]
            sighting = RawSighting(
                sighting_id=uuid4(),
                source_id=None,
                domain_id=domain.id,
                section_id=None,
                tracking_mode=TrackingMode.PAGE_DIFF,
                canonical_url=page.canonical_url,
                raw_url=resp.url,
                title=page_title,
                snippet=snippet,
                content_hash=step_res.new_hash,
                diff_summary=step_res.diff_summary,
                sighted_at=now,
                is_frontier_page=True,
            )
            await self._queue.publish(
                RAW_SIGHTINGS_STREAM, sighting.model_dump(mode="json")
            )

    async def frontier_sweep_tick(
        self,
        *,
        batch_limit: int = 25,
        lease_seconds: int = 60,
        now: datetime | None = None,
    ) -> int:
        """Claim leased frontier batch, fetch, diff, discover links, and emit sightings."""
        ref_now = now or datetime.now(UTC)
        pages = await self._storage.claim_frontier_batch(
            limit=batch_limit, lease_seconds=lease_seconds
        )
        if not pages:
            return 0

        domain_cache: dict[UUID, Domain | None] = {}
        sem = asyncio.Semaphore(self._frontier_max_concurrency)

        async def _sweep_one(page: CrawlFrontierPage) -> None:
            async with sem:
                try:
                    await self._sweep_single_frontier_page(
                        page, domain_cache=domain_cache, now=ref_now
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "frontier_sweep_page_error",
                        page_id=str(page.id),
                        error=str(exc),
                    )
                    with suppress(Exception):
                        await self._storage.update_frontier_page_after_fetch(
                            page.model_copy(
                                update={
                                    "status": FrontierPageStatus.FAILED,
                                    "next_check_at": ref_now + timedelta(minutes=15),
                                    "leased_until": None,
                                }
                            )
                        )

        await asyncio.gather(*(_sweep_one(p) for p in pages))
        return len(pages)

    async def _frontier_loop(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await self.frontier_sweep_tick()
            except Exception as exc:  # noqa: BLE001
                logger.warning("poller_frontier_loop_error", error=str(exc))
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    stop_event.wait(), timeout=self._frontier_interval_tick_sec
                )

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Run due-source polling loop alongside periodic frontier sweep ticks."""
        stop = stop_event or asyncio.Event()
        frontier_task = asyncio.create_task(self._frontier_loop(stop))
        try:
            while not stop.is_set():
                try:
                    await self.poll_due_sources_once()
                except Exception as exc:  # noqa: BLE001
                    logger.warning("poller_loop_error", error=str(exc))
                with suppress(TimeoutError):
                    await asyncio.wait_for(
                        stop.wait(), timeout=self._poll_interval_tick_sec
                    )
        finally:
            stop.set()
            frontier_task.cancel()
            with suppress(asyncio.CancelledError):
                await frontier_task
