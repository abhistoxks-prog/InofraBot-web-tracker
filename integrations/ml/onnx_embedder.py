"""Production local ONNX bi-encoder embedding adapter via fastembed."""

from __future__ import annotations

import asyncio
import os
import threading
from concurrent.futures import Executor, ThreadPoolExecutor

import numpy as np
from fastembed import TextEmbedding
from pydantic import ValidationError

from core.config import Settings, get_settings
from core.models.domain import CENTROID_DIM


class OnnxEmbeddingAdapter:
    """Real ONNX bi-encoder (BAAI/bge-small-en-v1.5) running on a bounded thread pool."""

    def __init__(
        self,
        *,
        model_id: str | None = None,
        cache_dir: str | None = None,
        threads: int = 2,
        dimension: int = CENTROID_DIM,
        executor: Executor | None = None,
        max_workers: int | None = None,
    ) -> None:
        try:
            settings: Settings | None = (
                get_settings() if (model_id is None or cache_dir is None) else None
            )
        except ValidationError:
            settings = None
        self._model_id = model_id or (
            settings.EMBEDDING_MODEL_ID if settings is not None else "BAAI/bge-small-en-v1.5"
        )
        self._cache_dir = cache_dir or (
            settings.FASTEMBED_CACHE_PATH
            if settings is not None
            else os.environ.get("FASTEMBED_CACHE_PATH", r"D:\web-tracker\.cache\fastembed")
        )
        self._threads = max(1, threads)
        self._dimension = dimension

        workers = max_workers or (
            settings.ONNX_EXECUTOR_WORKERS if settings is not None else 2
        )
        if executor is not None:
            self._executor = executor
            self._owns_executor = False
        else:
            self._executor = ThreadPoolExecutor(
                max_workers=max(1, workers), thread_name_prefix="onnx-embed"
            )
            self._owns_executor = True

        self._model_lock = threading.Lock()
        self._model: TextEmbedding | None = None

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def dimension(self) -> int:
        return self._dimension

    def close(self) -> None:
        if self._owns_executor:
            self._executor.shutdown(wait=False)

    def _get_model(self) -> TextEmbedding:
        if self._model is not None:
            return self._model
        with self._model_lock:
            if self._model is None:
                os.environ.setdefault("FASTEMBED_CACHE_PATH", self._cache_dir)
                os.environ.setdefault("HF_HUB_DOWNLOAD_TIMEOUT", "120")
                self._model = TextEmbedding(
                    model_name=self._model_id,
                    cache_dir=self._cache_dir,
                    threads=self._threads,
                )
            return self._model

    def _embed_sync(self, texts: list[str]) -> list[list[float]]:
        model = self._get_model()
        raw_vectors = list(model.embed(texts))
        normalized: list[list[float]] = []
        for raw in raw_vectors:
            arr = np.asarray(raw, dtype=np.float32)
            norm = float(np.linalg.norm(arr))
            if norm > 0.0:
                arr = arr / norm
            normalized.append([float(x) for x in arr])
        return normalized

    async def embed_texts(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self._embed_sync, list(texts))

    async def embed_query(self, text: str) -> list[float]:
        vectors = await self.embed_texts([text])
        return vectors[0]
