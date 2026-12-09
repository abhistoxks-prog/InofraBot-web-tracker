"""FastAPI Control Plane application factory, lifespan wiring, health, metrics & CORS."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import ValidationError

from api.auth import verify_metrics_bearer
from api.bootstrap import bootstrap_admin_if_configured
from api.deps import ControlPlaneServices, SettingsDep
from api.routes import admin, domains, events, ingest, manager, packs, sources, topics, webhooks
from core.config import Settings, get_settings
from core.domain_mapping.section_router import DomainSectionRouter
from core.ports.ml import EmbeddingPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.ports.vector import VectorStorePort
from core.telemetry import configure_logging, get_metrics_bytes
from integrations.ml.onnx_embedder import OnnxEmbeddingAdapter
from integrations.queue.redis_streams import RedisStreamsQueueAdapter
from integrations.storage.postgres import PostgresStorageAdapter
from integrations.vector.qdrant import QdrantVectorAdapter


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
    configure_logging()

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
        ],
    )

    @fastapi_app.get("/health")
    async def health(app_settings: SettingsDep) -> dict[str, str]:
        return {"status": "ok", "auth_mode": app_settings.AUTH_MODE}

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
    fastapi_app.include_router(manager.router)

    return fastapi_app


try:
    app: FastAPI | None = create_app()
except ValidationError:
    app = None
