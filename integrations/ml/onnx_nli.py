"""Local ONNX NLI entailment adapter (quantized DeBERTa-v3-xsmall) with fail-open safety."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
from tokenizers import Tokenizer

from core.ports.ml import NliVerdict
from core.telemetry import get_logger

logger = get_logger(__name__)


def _softmax(logits: np.ndarray) -> np.ndarray:
    shifted = logits - np.max(logits, axis=-1, keepdims=True)
    exp = np.exp(shifted)
    return exp / np.sum(exp, axis=-1, keepdims=True)


class OnnxNliIntentAdapter:
    """Lazy-loading local ONNX NLI verifier (contradiction/entailment/neutral).

    Fails open with ``available=False`` if model files are absent so minimal hosts
    never crash.
    """

    def __init__(
        self,
        *,
        model_dir: str = "",
        max_workers: int = 1,
        max_length: int = 384,
    ) -> None:
        self._model_dir = Path(model_dir) if model_dir.strip() else None
        self._max_length = max(64, int(max_length))
        self._executor = ThreadPoolExecutor(max_workers=max(1, int(max_workers)))
        self._session: ort.InferenceSession | None = None
        self._tokenizer: Any = None
        self._unavailable = False

    def _ensure_loaded_sync(self) -> bool:
        if self._session is not None and self._tokenizer is not None:
            return True
        if self._unavailable or self._model_dir is None:
            return False
        model_path = self._model_dir / "model_quantized.onnx"
        if not model_path.is_file():
            model_path = self._model_dir / "model.onnx"
        tok_path = self._model_dir / "tokenizer.json"
        if not model_path.is_file() or not tok_path.is_file():
            self._unavailable = True
            logger.warning(
                "nli_onnx_model_missing_fail_open",
                model_dir=str(self._model_dir),
            )
            return False
        try:
            self._tokenizer = Tokenizer.from_file(str(tok_path))
            self._tokenizer.enable_truncation(max_length=self._max_length)
            self._session = ort.InferenceSession(
                str(model_path), providers=["CPUExecutionProvider"]
            )
            logger.info("nli_onnx_model_loaded", model_path=str(model_path))
            return True
        except Exception as exc:  # noqa: BLE001
            self._unavailable = True
            logger.warning("nli_onnx_model_load_failed_fail_open", error=str(exc))
            return False

    def _infer_sync(self, premise: str, hypothesis: str) -> NliVerdict:
        if not self._ensure_loaded_sync():
            return NliVerdict(entailment=None, contradiction=None, available=False)
        assert self._session is not None and self._tokenizer is not None
        enc = self._tokenizer.encode(premise[:2000], hypothesis[:500])
        input_ids = np.asarray([enc.ids], dtype=np.int64)
        attention_mask = np.asarray([enc.attention_mask], dtype=np.int64)
        inputs: dict[str, Any] = {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
        }
        input_names = {inp.name for inp in self._session.get_inputs()}
        if "token_type_ids" in input_names:
            inputs["token_type_ids"] = np.asarray([enc.type_ids], dtype=np.int64)

        logits = self._session.run(None, inputs)[0]
        probs = _softmax(np.asarray(logits, dtype=np.float32))[0]
        # DeBERTa-v3 NLI label order: [0]=contradiction, [1]=entailment, [2]=neutral
        contradiction = float(probs[0]) if len(probs) >= 1 else 0.0
        entailment = float(probs[1]) if len(probs) >= 2 else float(probs[0])
        return NliVerdict(entailment=entailment, contradiction=contradiction, available=True)

    async def verify_entailment(self, premise: str, hypothesis: str) -> NliVerdict:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self._infer_sync, premise, hypothesis)

    def close(self) -> None:
        self._executor.shutdown(wait=False)
