"""Unified worker CLI entrypoint (`python -m workers.runner <role>`).

Wires production Postgres, Redis Streams, Qdrant, SSRF HTTP, Politeness,
Playwright Chromium, ONNX Embedder/Reranker, Aho-Corasick Keyword Index,
Gemini Tier-3 Verifier, and Webhook Dispatcher adapters with graceful
SIGINT/SIGTERM shutdown.
"""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import os
import signal
import sys
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

import redis.asyncio as aioredis

from core.clustering.engine import StoryClusterEngine
from core.config import Settings, get_settings
from core.domain_mapping.mapper import SemanticDomainMapper
from core.domain_mapping.section_router import DomainSectionRouter
from core.matching.router import SemanticRouter
from core.normalization.dedup import CrossSourceDedupChecker
from core.normalization.peek import SmartPeekService
from core.telemetry import configure_logging, get_logger
from integrations.delivery.webhook import WebhookDispatcher
from integrations.discovery.ct_subdomains import CTSubdomainAdapter
from integrations.http.browser import PlaywrightBrowserAdapter
from integrations.http.client import SSRFHttpClient
from integrations.http.politeness import DomainPolitenessLimiter
from integrations.llm.gemini import GeminiVerifierAdapter
from integrations.ml.keyword_index import ScopedKeywordEntityIndex
from integrations.ml.onnx_embedder import OnnxEmbeddingAdapter
from integrations.ml.onnx_reranker import OnnxRerankerAdapter
from integrations.queue.redis_streams import (
    RedisPolitenessStore,
    RedisStreamsQueueAdapter,
)
from integrations.source_adapters.registry import (
    build_default_adapters,
    build_default_probe_engine,
)
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter
from workers.delivery_worker import DeliveryWorker
from workers.manager_worker import ManagerWorker
from workers.matcher_worker import MatcherWorker, build_scope_loader
from workers.poller_worker import PollerWorker
from workers.probe_worker import ProbeWorker
from workers.stream_worker import StreamListenerWorker

logger = get_logger(__name__)

WorkerRole = Literal["probe", "poller", "matcher", "stream", "delivery", "manager"]
VALID_ROLES: tuple[WorkerRole, ...] = (
    "probe",
    "poller",
    "matcher",
    "stream",
    "delivery",
    "manager",
)


@dataclass
class WorkerRuntime:
    """Wired production worker instance with deterministic resource teardown."""

    role: WorkerRole
    worker: Any
    settings: Settings
    queue: RedisStreamsQueueAdapter | None = None
    consumer_name: str | None = None
    vector_store: QdrantVectorAdapter | None = None
    embedder: OnnxEmbeddingAdapter | None = None
    closers: list[Callable[[], Any]] = field(default_factory=list)

    async def _heartbeat_loop(self, stop: asyncio.Event) -> None:
        if self.queue is None:
            return
        ttl = max(15, self.settings.WORKER_HEARTBEAT_TTL_SEC)
        interval = max(5.0, ttl / 3.0)
        key = f"inofra:worker:heartbeat:{self.role}"
        while not stop.is_set():
            payload = json.dumps(
                {
                    "role": self.role,
                    "consumer": self.consumer_name or f"{self.role}-{os.getpid()}",
                    "pid": os.getpid(),
                    "updated_at": datetime.now(UTC).isoformat(),
                }
            )
            with suppress(Exception):
                await self.queue.cache_set(key, payload, ttl_sec=ttl)
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=interval)

    async def prepare(self) -> None:
        """Run lightweight startup preparation (e.g. Qdrant collection setup)."""
        if self.vector_store is not None and self.embedder is not None:
            await self.vector_store.ensure_collections(self.embedder.dimension)

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        """Run the wired worker until `stop_event` is set."""
        stop = stop_event or asyncio.Event()
        await self.prepare()
        logger.info("worker_starting", role=self.role)
        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(stop), name=f"{self.role}-heartbeat"
        )
        try:
            if isinstance(self.worker, StreamListenerWorker):
                async def _watch_stop() -> None:
                    await stop.wait()
                    await self.worker.stop()

                stopper = asyncio.create_task(_watch_stop(), name="stream-stop-watcher")
                try:
                    await self.worker.run()
                finally:
                    stop.set()
                    stopper.cancel()
                    with suppress(asyncio.CancelledError):
                        await stopper
            else:
                await self.worker.run_forever(stop)
        finally:
            stop.set()
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task
            logger.info("worker_stopped", role=self.role)

    async def close(self) -> None:
        """Close all adapters and thread pools in reverse creation order."""
        for closer in reversed(self.closers):
            try:
                res = closer()
                if inspect.isawaitable(res):
                    await res
            except Exception as exc:  # noqa: BLE001
                logger.warning("worker_closer_error", role=self.role, error=str(exc))


def _build_browser(settings: Settings) -> PlaywrightBrowserAdapter:
    return PlaywrightBrowserAdapter(
        user_agent=settings.user_agent,
        max_concurrent_pages=settings.PLAYWRIGHT_MAX_CONCURRENT_PAGES,
        max_pages_before_recycle=settings.PLAYWRIGHT_MAX_PAGES_BEFORE_RECYCLE,
        block_heavy_assets=settings.PLAYWRIGHT_BLOCK_HEAVY_ASSETS,
    )


def build_worker_runtime(
    role: WorkerRole,
    *,
    settings: Settings | None = None,
    consumer_name: str | None = None,
) -> WorkerRuntime:
    """Instantiate all real production adapters and the requested worker role."""
    if role not in VALID_ROLES:
        raise ValueError(f"Unknown worker role: {role!r}. Expected one of {VALID_ROLES}")

    resolved_settings = settings or get_settings()
    closers: list[Callable[[], Any]] = []

    storage = PostgresStorageAdapter(
        resolved_settings.DATABASE_URL,
        encryption_keys=resolved_settings.WEBHOOK_ENCRYPTION_KEYS,
    )
    closers.append(storage.close)

    redis_client = aioredis.from_url(resolved_settings.REDIS_URL, decode_responses=True)
    closers.append(redis_client.aclose)

    queue = RedisStreamsQueueAdapter(redis_client)

    http_client = SSRFHttpClient(user_agent=resolved_settings.user_agent)
    closers.append(http_client.aclose)

    if role == "probe":
        vector_store = QdrantVectorAdapter(resolved_settings.QDRANT_URL)
        closers.append(vector_store.close)

        embedder = OnnxEmbeddingAdapter(
            model_id=resolved_settings.EMBEDDING_MODEL_ID,
            cache_dir=resolved_settings.FASTEMBED_CACHE_PATH,
            max_workers=resolved_settings.ONNX_EXECUTOR_WORKERS,
        )
        closers.append(embedder.close)

        browser = _build_browser(resolved_settings)
        closers.append(browser.aclose)

        probe_engine = build_default_probe_engine(
            http_client=http_client,
            browser=browser,
            settings=resolved_settings,
        )
        ct_adapter = CTSubdomainAdapter(http_client=http_client, queue=queue)
        domain_mapper = SemanticDomainMapper(
            storage=storage,
            queue=queue,
            http_client=http_client,
            embedder=embedder,
            vector_store=vector_store,
            ct_adapter=ct_adapter,
        )
        section_router = DomainSectionRouter(
            storage=storage,
            queue=queue,
            embedder=embedder,
            vector_store=vector_store,
            score_threshold=resolved_settings.SECTION_ROUTE_THRESHOLD,
        )
        worker: Any = ProbeWorker(
            storage=storage,
            queue=queue,
            http_client=http_client,
            probe_engine=probe_engine,
            domain_mapper=domain_mapper,
            section_router=section_router,
            public_base_url=resolved_settings.PUBLIC_BASE_URL,
            consumer_name=consumer_name,
        )
        return WorkerRuntime(
            role=role,
            worker=worker,
            settings=resolved_settings,
            queue=queue,
            consumer_name=consumer_name,
            vector_store=vector_store,
            embedder=embedder,
            closers=closers,
        )

    if role == "poller":
        politeness_store = RedisPolitenessStore(redis_client)
        politeness = DomainPolitenessLimiter(
            store=politeness_store,
            http_client=http_client,
            user_agent=resolved_settings.user_agent,
        )
        browser = _build_browser(resolved_settings)
        closers.append(browser.aclose)

        adapters = build_default_adapters(
            http_client=http_client,
            browser=browser,
            settings=resolved_settings,
        )
        worker = PollerWorker(
            storage=storage,
            queue=queue,
            http_client=http_client,
            politeness=politeness,
            adapters=adapters,
            max_lastmod_diffs_per_poll=resolved_settings.MAX_LASTMOD_DIFFS_PER_POLL,
            max_concurrency=resolved_settings.POLLER_MAX_CONCURRENCY,
            frontier_max_concurrency=resolved_settings.FRONTIER_MAX_CONCURRENCY,
        )
        return WorkerRuntime(
            role=role,
            worker=worker,
            settings=resolved_settings,
            queue=queue,
            consumer_name=consumer_name,
            closers=closers,
        )

    if role == "matcher":
        vector_store = QdrantVectorAdapter(resolved_settings.QDRANT_URL)
        closers.append(vector_store.close)

        embedder = OnnxEmbeddingAdapter(
            model_id=resolved_settings.EMBEDDING_MODEL_ID,
            cache_dir=resolved_settings.FASTEMBED_CACHE_PATH,
            max_workers=resolved_settings.ONNX_EXECUTOR_WORKERS,
        )
        closers.append(embedder.close)

        reranker = OnnxRerankerAdapter(
            model_id=resolved_settings.RERANKER_MODEL_ID,
            cache_dir=resolved_settings.FASTEMBED_CACHE_PATH,
            max_workers=resolved_settings.ONNX_EXECUTOR_WORKERS,
        )
        closers.append(reranker.close)

        politeness_store = RedisPolitenessStore(redis_client)
        politeness = DomainPolitenessLimiter(
            store=politeness_store,
            http_client=http_client,
            user_agent=resolved_settings.user_agent,
        )
        smart_peek = SmartPeekService(
            http_client=http_client,
            queue=queue,
            politeness=politeness,
        )
        keyword_index = ScopedKeywordEntityIndex(
            queue=queue,
            scope_loader=build_scope_loader(storage),
        )
        llm_verifier = GeminiVerifierAdapter(
            api_key=resolved_settings.GEMINI_API_KEY,
            model_id=resolved_settings.GEMINI_MODEL_ID,
            queue=queue,
        )
        semantic_router = SemanticRouter(
            storage=storage,
            queue=queue,
            vector_store=vector_store,
            embedder=embedder,
            reranker=reranker,
            keyword_index=keyword_index,
            llm_verifier=llm_verifier,
            smart_peek=smart_peek,
            tier1_cosine_threshold=resolved_settings.TIER1_COSINE_THRESHOLD,
            tier1_query_limit=resolved_settings.TIER1_QUERY_LIMIT,
            tier1_hnsw_ef=resolved_settings.TIER1_HNSW_EF,
            tier2_pass_threshold=resolved_settings.TIER2_PASS_THRESHOLD,
            tier2_ambiguous_low=resolved_settings.TIER2_AMBIGUOUS_LOW,
        )
        cluster_engine = StoryClusterEngine(
            storage=storage,
            queue=queue,
            window_hours=resolved_settings.STORY_CLUSTER_WINDOW_HOURS,
            cosine_threshold=resolved_settings.STORY_CLUSTER_COSINE_THRESHOLD,
        )
        dedup_checker = CrossSourceDedupChecker(queue)
        worker = MatcherWorker(
            storage=storage,
            queue=queue,
            dedup_checker=dedup_checker,
            semantic_router=semantic_router,
            cluster_engine=cluster_engine,
            keyword_index=keyword_index,
            consumer_name=consumer_name,
        )
        return WorkerRuntime(
            role=role,
            worker=worker,
            settings=resolved_settings,
            queue=queue,
            consumer_name=consumer_name,
            vector_store=vector_store,
            embedder=embedder,
            closers=closers,
        )

    if role == "stream":
        worker = StreamListenerWorker(
            storage=storage,
            queue=queue,
            http_client=http_client,
        )
        closers.append(worker.close)
        return WorkerRuntime(
            role=role,
            worker=worker,
            settings=resolved_settings,
            queue=queue,
            consumer_name=consumer_name,
            closers=closers,
        )

    if role == "manager":
        worker = ManagerWorker(storage=storage, queue=queue)
        return WorkerRuntime(
            role=role,
            worker=worker,
            settings=resolved_settings,
            queue=queue,
            consumer_name=consumer_name,
            closers=closers,
        )

    # role == "delivery"
    webhook_http_client = SSRFHttpClient(
        user_agent=resolved_settings.user_agent,
        max_redirects=0,
        allowed_internal_hosts=resolved_settings.webhook_allowed_internal_hosts_set or None,
    )
    closers.append(webhook_http_client.aclose)
    dispatcher = WebhookDispatcher(
        http_client=webhook_http_client,
        storage=storage,
        circuit_cooldown_sec=resolved_settings.WEBHOOK_CIRCUIT_COOLDOWN_SEC,
    )
    worker = DeliveryWorker(
        queue=queue,
        storage=storage,
        dispatcher=dispatcher,
        consumer_name=consumer_name,
        max_concurrency=resolved_settings.DELIVERY_MAX_CONCURRENCY,
        circuit_cooldown_sec=resolved_settings.WEBHOOK_CIRCUIT_COOLDOWN_SEC,
    )
    return WorkerRuntime(
        role=role,
        worker=worker,
        settings=resolved_settings,
        queue=queue,
        consumer_name=consumer_name,
        closers=closers,
    )


@dataclass
class MultiWorkerRuntime:
    """Runs multiple worker roles concurrently in one process with shared infra pools."""

    runtimes: list[WorkerRuntime]
    closers: list[Callable[[], Any]] = field(default_factory=list)

    async def prepare(self) -> None:
        prepared_vector = False
        for rt in self.runtimes:
            if not prepared_vector and rt.vector_store is not None and rt.embedder is not None:
                await rt.prepare()
                prepared_vector = True

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        stop = stop_event or asyncio.Event()
        await self.prepare()
        logger.info("multi_worker_starting", roles=[rt.role for rt in self.runtimes])
        tasks = [
            asyncio.create_task(rt.run(stop), name=f"worker-{rt.role}")
            for rt in self.runtimes
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            stop.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self) -> None:
        for closer in reversed(self.closers):
            try:
                res = closer()
                if inspect.isawaitable(res):
                    await res
            except Exception as exc:  # noqa: BLE001
                logger.warning("multi_worker_close_error", error=str(exc))


def build_all_workers_runtime(
    *,
    roles: Sequence[WorkerRole] = VALID_ROLES,
    settings: Settings | None = None,
    consumer_prefix: str | None = None,
) -> MultiWorkerRuntime:
    """Wire all (or a selected subset of) worker roles sharing one DB/Redis/HTTP/ONNX pool."""
    resolved_settings = settings or get_settings()
    selected = tuple(dict.fromkeys(roles))
    for role in selected:
        if role not in VALID_ROLES:
            raise ValueError(f"Unsupported worker role: {role!r}")

    closers: list[Callable[[], Any]] = []
    storage = PostgresStorageAdapter(
        resolved_settings.DATABASE_URL,
        encryption_keys=resolved_settings.WEBHOOK_ENCRYPTION_KEYS,
    )
    closers.append(storage.close)

    redis_client = aioredis.from_url(resolved_settings.REDIS_URL, decode_responses=True)
    closers.append(redis_client.aclose)
    queue = RedisStreamsQueueAdapter(redis_client)

    http_client = SSRFHttpClient(user_agent=resolved_settings.user_agent)
    closers.append(http_client.aclose)

    vector_store: QdrantVectorAdapter | None = None
    embedder: OnnxEmbeddingAdapter | None = None
    browser: PlaywrightBrowserAdapter | None = None
    politeness: DomainPolitenessLimiter | None = None

    if any(r in {"probe", "matcher"} for r in selected):
        vector_store = QdrantVectorAdapter(resolved_settings.QDRANT_URL)
        closers.append(vector_store.close)
        embedder = OnnxEmbeddingAdapter(
            model_id=resolved_settings.EMBEDDING_MODEL_ID,
            cache_dir=resolved_settings.FASTEMBED_CACHE_PATH,
            max_workers=resolved_settings.ONNX_EXECUTOR_WORKERS,
        )
        closers.append(embedder.close)

    if any(r in {"probe", "poller"} for r in selected):
        browser = _build_browser(resolved_settings)
        closers.append(browser.aclose)

    if any(r in {"poller", "matcher"} for r in selected):
        politeness = DomainPolitenessLimiter(
            store=RedisPolitenessStore(redis_client),
            http_client=http_client,
            user_agent=resolved_settings.user_agent,
        )

    runtimes: list[WorkerRuntime] = []
    for role in selected:
        cname = f"{consumer_prefix}-{role}" if consumer_prefix else None
        if role == "probe":
            assert vector_store is not None and embedder is not None and browser is not None
            probe_engine = build_default_probe_engine(
                http_client=http_client, browser=browser, settings=resolved_settings
            )
            ct_adapter = CTSubdomainAdapter(http_client=http_client, queue=queue)
            domain_mapper = SemanticDomainMapper(
                storage=storage,
                queue=queue,
                http_client=http_client,
                embedder=embedder,
                vector_store=vector_store,
                ct_adapter=ct_adapter,
            )
            section_router = DomainSectionRouter(
                storage=storage,
                queue=queue,
                embedder=embedder,
                vector_store=vector_store,
                score_threshold=resolved_settings.SECTION_ROUTE_THRESHOLD,
            )
            worker: Any = ProbeWorker(
                storage=storage,
                queue=queue,
                http_client=http_client,
                probe_engine=probe_engine,
                domain_mapper=domain_mapper,
                section_router=section_router,
                public_base_url=resolved_settings.PUBLIC_BASE_URL,
                consumer_name=cname,
            )
            runtimes.append(
                WorkerRuntime(
                    role=role,
                    worker=worker,
                    settings=resolved_settings,
                    queue=queue,
                    consumer_name=cname,
                    vector_store=vector_store,
                    embedder=embedder,
                )
            )
        elif role == "poller":
            assert politeness is not None and browser is not None
            adapters = build_default_adapters(
                http_client=http_client, browser=browser, settings=resolved_settings
            )
            worker = PollerWorker(
                storage=storage,
                queue=queue,
                http_client=http_client,
                politeness=politeness,
                adapters=adapters,
                max_lastmod_diffs_per_poll=resolved_settings.MAX_LASTMOD_DIFFS_PER_POLL,
                max_concurrency=resolved_settings.POLLER_MAX_CONCURRENCY,
                frontier_max_concurrency=resolved_settings.FRONTIER_MAX_CONCURRENCY,
            )
            runtimes.append(
                WorkerRuntime(
                    role=role,
                    worker=worker,
                    settings=resolved_settings,
                    queue=queue,
                    consumer_name=cname,
                )
            )
        elif role == "matcher":
            assert vector_store is not None and embedder is not None and politeness is not None
            reranker = OnnxRerankerAdapter(
                model_id=resolved_settings.RERANKER_MODEL_ID,
                cache_dir=resolved_settings.FASTEMBED_CACHE_PATH,
                max_workers=resolved_settings.ONNX_EXECUTOR_WORKERS,
            )
            closers.append(reranker.close)
            smart_peek = SmartPeekService(
                http_client=http_client, queue=queue, politeness=politeness
            )
            keyword_index = ScopedKeywordEntityIndex(
                queue=queue, scope_loader=build_scope_loader(storage)
            )
            llm_verifier = GeminiVerifierAdapter(
                api_key=resolved_settings.GEMINI_API_KEY,
                model_id=resolved_settings.GEMINI_MODEL_ID,
                queue=queue,
            )
            semantic_router = SemanticRouter(
                storage=storage,
                queue=queue,
                vector_store=vector_store,
                embedder=embedder,
                reranker=reranker,
                keyword_index=keyword_index,
                llm_verifier=llm_verifier,
                smart_peek=smart_peek,
                tier1_cosine_threshold=resolved_settings.TIER1_COSINE_THRESHOLD,
                tier1_query_limit=resolved_settings.TIER1_QUERY_LIMIT,
                tier1_hnsw_ef=resolved_settings.TIER1_HNSW_EF,
                tier2_pass_threshold=resolved_settings.TIER2_PASS_THRESHOLD,
                tier2_ambiguous_low=resolved_settings.TIER2_AMBIGUOUS_LOW,
            )
            cluster_engine = StoryClusterEngine(
                storage=storage,
                queue=queue,
                window_hours=resolved_settings.STORY_CLUSTER_WINDOW_HOURS,
                cosine_threshold=resolved_settings.STORY_CLUSTER_COSINE_THRESHOLD,
            )
            worker = MatcherWorker(
                storage=storage,
                queue=queue,
                dedup_checker=CrossSourceDedupChecker(queue),
                semantic_router=semantic_router,
                cluster_engine=cluster_engine,
                keyword_index=keyword_index,
                consumer_name=cname,
            )
            runtimes.append(
                WorkerRuntime(
                    role=role,
                    worker=worker,
                    settings=resolved_settings,
                    queue=queue,
                    consumer_name=cname,
                    vector_store=vector_store,
                    embedder=embedder,
                )
            )
        elif role == "stream":
            worker = StreamListenerWorker(
                storage=storage, queue=queue, http_client=http_client
            )
            closers.append(worker.close)
            runtimes.append(
                WorkerRuntime(
                    role=role,
                    worker=worker,
                    settings=resolved_settings,
                    queue=queue,
                    consumer_name=cname,
                )
            )
        elif role == "manager":
            worker = ManagerWorker(storage=storage, queue=queue)
            runtimes.append(
                WorkerRuntime(
                    role=role,
                    worker=worker,
                    settings=resolved_settings,
                    queue=queue,
                    consumer_name=cname,
                )
            )
        elif role == "delivery":
            webhook_http_client = SSRFHttpClient(
                user_agent=resolved_settings.user_agent,
                max_redirects=0,
                allowed_internal_hosts=(
                    resolved_settings.webhook_allowed_internal_hosts_set or None
                ),
            )
            closers.append(webhook_http_client.aclose)
            dispatcher = WebhookDispatcher(
                http_client=webhook_http_client,
                storage=storage,
                circuit_cooldown_sec=resolved_settings.WEBHOOK_CIRCUIT_COOLDOWN_SEC,
            )
            worker = DeliveryWorker(
                queue=queue,
                storage=storage,
                dispatcher=dispatcher,
                consumer_name=cname,
                max_concurrency=resolved_settings.DELIVERY_MAX_CONCURRENCY,
                circuit_cooldown_sec=resolved_settings.WEBHOOK_CIRCUIT_COOLDOWN_SEC,
            )
            runtimes.append(
                WorkerRuntime(
                    role=role,
                    worker=worker,
                    settings=resolved_settings,
                    queue=queue,
                    consumer_name=cname,
                )
            )

    return MultiWorkerRuntime(runtimes=runtimes, closers=closers)


def build_arg_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for `python -m workers.runner`."""
    parser = argparse.ArgumentParser(
        prog="python -m workers.runner",
        description="Run an Inofra Web-Tracker production worker.",
    )
    parser.add_argument(
        "role",
        choices=[*VALID_ROLES, "all"],
        help="Worker role to run (or 'all' for unified single-process plug-in mode).",
    )
    parser.add_argument(
        "--roles",
        default=None,
        help="Optional comma-separated subset of roles when running 'all'.",
    )
    parser.add_argument(
        "--consumer-name",
        default=None,
        help="Optional Redis Streams consumer name override.",
    )
    parser.add_argument(
        "--json-logs",
        action="store_true",
        help="Emit structured JSON logs instead of console logs.",
    )
    return parser


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    stop_event: asyncio.Event,
    role: str,
) -> None:
    def _trigger_stop(signum: int) -> None:
        logger.info("worker_shutdown_signal", role=role, signum=signum)
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _trigger_stop, int(sig))
        except NotImplementedError:
            # Windows ProactorEventLoop does not support loop.add_signal_handler
            signal.signal(
                sig,
                lambda s, _frame: loop.call_soon_threadsafe(_trigger_stop, int(s)),
            )


async def _run_role(
    role: str,
    *,
    consumer_name: str | None = None,
    roles_override: Sequence[WorkerRole] | None = None,
) -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop, stop_event, role)

    if role == "all":
        multi = build_all_workers_runtime(
            roles=roles_override or VALID_ROLES,
            consumer_prefix=consumer_name,
        )
        try:
            await multi.run(stop_event)
        finally:
            await multi.close()
        return

    runtime = build_worker_runtime(role, consumer_name=consumer_name)  # type: ignore[arg-type]
    try:
        await runtime.run(stop_event)
    finally:
        await runtime.close()


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    configure_logging(json_output=bool(args.json_logs))

    roles_override: list[WorkerRole] | None = None
    if args.roles:
        parsed_roles = [r.strip() for r in str(args.roles).split(",") if r.strip()]
        invalid = [r for r in parsed_roles if r not in VALID_ROLES]
        if invalid:
            parser.error(f"Invalid role(s) in --roles: {', '.join(invalid)}")
        roles_override = parsed_roles  # type: ignore[assignment]

    try:
        asyncio.run(
            _run_role(
                args.role,
                consumer_name=args.consumer_name,
                roles_override=roles_override,
            )
        )
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
