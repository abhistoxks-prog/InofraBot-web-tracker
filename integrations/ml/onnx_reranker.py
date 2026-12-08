"""Production local ONNX cross-encoder reranker adapter via fastembed."""

from __future__ import annotations

import asyncio
import math
import os
import threading
from concurrent.futures import Executor, ThreadPoolExecutor

from fastembed.rerank.cross_encoder import TextCrossEncoder
from pydantic import ValidationError

from core.config import Settings, get_settings


def sigmoid(logit: float) -> float:
    """Numerically stable logistic sigmoid converting cross-encoder logits to (0, 1)."""
    if logit >= 0.0:
        return 1.0 / (1.0 + math.exp(-logit))
    exp_x = math.exp(logit)
    return exp_x / (1.0 + exp_x)


class OnnxRerankerAdapter:
    """Real ONNX cross-encoder (Xenova/ms-marco-MiniLM-L-6-v2) with sigmoid normalization."""

    def __init__(
        self,
        *,
        model_id: str | None = None,
        cache_dir: str | None = None,
        threads: int = 2,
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
            settings.RERANKER_MODEL_ID
            if settings is not None
            else "Xenova/ms-marco-MiniLM-L-6-v2"
        )
        self._cache_dir = cache_dir or (
            settings.FASTEMBED_CACHE_PATH
            if settings is not None
            else os.environ.get("FASTEMBED_CACHE_PATH", r"D:\web-tracker\.cache\fastembed")
        )
        self._threads = max(1, threads)

        workers = max_workers or (
            settings.ONNX_EXECUTOR_WORKERS if settings is not None else 2
        )
        if executor is not None:
            self._executor = executor
            self._owns_executor = False
        else:
            self._executor = ThreadPoolExecutor(
                max_workers=max(1, workers), thread_name_prefix="onnx-rerank"
            )
            self._owns_executor = True

        self._model_lock = threading.Lock()
        self._model: TextCrossEncoder | None = None

    @property
    def model_id(self) -> str:
        return self._model_id

    def close(self) -> None:
        if self._owns_executor:
            self._executor.shutdown(wait=False)

    def _get_model(self) -> TextCrossEncoder:
        if self._model is not None:
            return self._model
        with self._model_lock:
            if self._model is None:
                os.environ.setdefault("FASTEMBED_CACHE_PATH", self._cache_dir)
                os.environ.setdefault("HF_HUB_DOWNLOAD_TIMEOUT", "120")
                self._model = TextCrossEncoder(
                    model_name=self._model_id,
                    cache_dir=self._cache_dir,
                    threads=self._threads,
                )
            return self._model

    def _rerank_sync(self, pairs: list[tuple[str, str]]) -> list[float]:
        model = self._get_model()
        logits = list(model.rerank_pairs(pairs))
        return [sigmoid(float(logit)) for logit in logits]

    async def rerank_pairs(self, pairs: list[tuple[str, str]]) -> list[float]:
        if not pairs:
            return []
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self._rerank_sync, list(pairs))
