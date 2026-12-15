"""FastAPI Control Plane application factory, lifespan wiring, health, metrics & CORS."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

import structlog
from fastapi import Depends, FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from api.auth import verify_metrics_bearer
from api.bootstrap import bootstrap_admin_if_configured
from api.deps import ControlPlaneServices, SettingsDep, get_services
from api.routes import (
    admin,
    domains,
    events,
    ingest,
    manager,
    packs,
    sources,
    tenants,
    topics,
    webhooks,
)
from core.config import Settings, get_settings
from core.domain_mapping.section_router import DomainSectionRouter
from core.ports.ml import EmbeddingPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.ports.vector import VectorStorePort
from core.telemetry import configure_logging, get_logger, get_metrics_bytes
from integrations.ml.onnx_embedder import OnnxEmbeddingAdapter
from integrations.queue.redis_streams import RedisStreamsQueueAdapter
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter

logger = get_logger(__name__)

REQUEST_ID_HEADER = "X-Request-ID"
_SAFE_REQUEST_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


class RequestIdMiddleware:
    """Pure-ASGI middleware: propagate/generate ``X-Request-ID`` and bind it to every log line.

    Implemented as raw ASGI (not ``BaseHTTPMiddleware``) so long-lived SSE streams are never
    buffered or wrapped in an extra task.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        incoming = ""
        for raw_name, raw_value in scope.get("headers", []):
            if raw_name.lower() == b"x-request-id":
                incoming = raw_value.decode("latin-1").strip()
                break
        # Never trust arbitrary client input in logs: accept only short, safe identifiers.
        request_id = incoming if _SAFE_REQUEST_ID.match(incoming) else uuid4().hex

        async def _send(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", []))
                headers.append((b"x-request-id", request_id.encode("latin-1")))
                message = {**message, "headers": headers}
            await send(message)

        with structlog.contextvars.bound_contextvars(request_id=request_id):
            await self.app(scope, receive, _send)


async def _check_dependency(
    name: str, probe: Callable[[], Awaitable[None]], timeout_sec: float
) -> tuple[str, bool]:
    try:
        await asyncio.wait_for(probe(), timeout=timeout_sec)
        return name, True
    except Exception as exc:  # noqa: BLE001 - readiness must never raise
        logger.warning("readiness_check_failed", dependency=name, error=type(exc).__name__)
        return name, False


def create_app(
    settings: Settings | None = None,
    *,
    storage: StoragePort | None = None,
    queue: QueuePort | None = None,
    vector_store: VectorStorePort | None = None,
    embedder: EmbeddingPort | None = None,
) -> FastAPI:
    """Create the Inofra Control Plane FastAPI application."""
    resolved_settings = settings or get_settings()
    configure_logging(
        json_output=resolved_settings.LOG_FORMAT == "json",
        level=logging.getLevelNamesMapping()[resolved_settings.LOG_LEVEL],
    )

    owns_storage = storage is None
    owns_queue = queue is None
    owns_vector = vector_store is None
    owns_embedder = embedder is None

    @asynccontextmanager
    async def _lifespan(fastapi_app: FastAPI) -> AsyncIterator[None]:
        active_storage: StoragePort = (
            storage
            if storage is not None
            else PostgresStorageAdapter(
                resolved_settings.DATABASE_URL,
                encryption_keys=resolved_settings.WEBHOOK_ENCRYPTION_KEYS,
            )
        )
        active_queue: QueuePort = (
            queue if queue is not None else RedisStreamsQueueAdapter(resolved_settings.REDIS_URL)
        )
        active_vector: VectorStorePort = (
            vector_store
            if vector_store is not None
            else QdrantVectorAdapter(resolved_settings.QDRANT_URL)
        )
        active_embedder: EmbeddingPort = (
            embedder
            if embedder is not None
            else OnnxEmbeddingAdapter(
                model_id=resolved_settings.EMBEDDING_MODEL_ID,
                cache_dir=resolved_settings.FASTEMBED_CACHE_PATH,
                max_workers=resolved_settings.ONNX_EXECUTOR_WORKERS,
            )
        )

        await active_vector.ensure_collections(active_embedder.dimension)
        await bootstrap_admin_if_configured(active_storage, resolved_settings)

        section_router = DomainSectionRouter(
            storage=active_storage,
            queue=active_queue,
            embedder=active_embedder,
            vector_store=active_vector,
            score_threshold=resolved_settings.SECTION_ROUTE_THRESHOLD,
        )
        fastapi_app.state.services = ControlPlaneServices(
            settings=resolved_settings,
            storage=active_storage,
            queue=active_queue,
            vector_store=active_vector,
            embedder=active_embedder,
            section_router=section_router,
        )
        try:
            yield
        finally:
            if owns_embedder and hasattr(active_embedder, "close"):
                active_embedder.close()
            if owns_vector and hasattr(active_vector, "close"):
                await active_vector.close()
            if owns_queue and hasattr(active_queue, "close"):
                await active_queue.close()
            if owns_storage and hasattr(active_storage, "close"):
                await active_storage.close()

    fastapi_app = FastAPI(
        title="Inofra Web-Tracker Control Plane",
        version="0.1.0",
        lifespan=_lifespan,
    )

    if (
        storage is not None
        and queue is not None
        and vector_store is not None
        and embedder is not None
    ):
        fastapi_app.state.services = ControlPlaneServices(
            settings=resolved_settings,
            storage=storage,
            queue=queue,
            vector_store=vector_store,
            embedder=embedder,
            section_router=DomainSectionRouter(
                storage=storage,
                queue=queue,
                embedder=embedder,
                vector_store=vector_store,
                score_threshold=resolved_settings.SECTION_ROUTE_THRESHOLD,
            ),
        )

    fastapi_app.add_middleware(
        CORSMiddleware,
        allow_origins=resolved_settings.cors_origins_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=[
            "Authorization",
            "Content-Type",
            "X-Tenant-Id",
            "X-Tenant-Role",
            "X-Gateway-Timestamp",
            "X-Gateway-Signature",
            REQUEST_ID_HEADER,
        ],
        expose_headers=[REQUEST_ID_HEADER],
    )
    # Added last => outermost, so CORS preflights and errors also carry a request id.
    fastapi_app.add_middleware(RequestIdMiddleware)

    @fastapi_app.get("/health")
    async def health(app_settings: SettingsDep) -> dict[str, str]:
        """Liveness: the process is up. Does NOT touch dependencies (never restart on DB blip)."""
        return {"status": "ok", "auth_mode": app_settings.AUTH_MODE}

    @fastapi_app.get("/ready")
    async def ready(request: Request) -> JSONResponse:
        """Readiness: Postgres, Redis and Qdrant all answer within the timeout, else 503."""
        services = get_services(request)
        timeout = services.settings.READINESS_TIMEOUT_SEC
        results = await asyncio.gather(
            _check_dependency("postgres", services.storage.ping, timeout),
            _check_dependency("redis", services.queue.ping, timeout),
            _check_dependency("qdrant", services.vector_store.ping, timeout),
        )
        checks = {name: ("ok" if ok else "fail") for name, ok in results}
        all_ok = all(ok for _, ok in results)
        return JSONResponse(
            status_code=200 if all_ok else 503,
            content={"status": "ready" if all_ok else "not_ready", "checks": checks},
        )

    @fastapi_app.get("/metrics", dependencies=[Depends(verify_metrics_bearer)])
    async def metrics() -> Response:
        return Response(
            content=get_metrics_bytes(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    fastapi_app.include_router(domains.router)
    fastapi_app.include_router(topics.router)
    fastapi_app.include_router(sources.router)
    fastapi_app.include_router(packs.router)
    fastapi_app.include_router(webhooks.router)
    fastapi_app.include_router(events.router)
    fastapi_app.include_router(ingest.router)
    fastapi_app.include_router(admin.router)
    fastapi_app.include_router(tenants.router)
    fastapi_app.include_router(manager.router)

    return fastapi_app


try:
    app: FastAPI | None = create_app()
except ValidationError:
    app = None
