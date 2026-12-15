"""Rocchio online topic prototype centroids (384-dim float32, <1ms CPU, zero GPU)."""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np

from core.models.domain import CENTROID_BYTES_LEN, CENTROID_DIM
from core.telemetry import get_logger

logger = get_logger(__name__)

MAX_PROTOTYPE_MARGIN = 0.12


def _to_unit_vector(embedding: Sequence[float]) -> np.ndarray:
    vec = np.asarray(embedding, dtype=np.float32)
    if vec.shape != (CENTROID_DIM,):
        padded = np.zeros(CENTROID_DIM, dtype=np.float32)
        n = min(len(embedding), CENTROID_DIM)
        padded[:n] = vec[:n]
        vec = padded
    norm = float(np.linalg.norm(vec))
    return (vec / norm) if norm > 0.0 else vec


def _decode_centroid(raw: bytes | None) -> np.ndarray | None:
    if raw is None or len(raw) != CENTROID_BYTES_LEN:
        return None
    vec = np.frombuffer(raw, dtype="<f4").copy()
    norm = float(np.linalg.norm(vec))
    return (vec / norm) if norm > 0.0 else None


def update_prototype_centroid(
    existing_bytes: bytes | None,
    existing_count: int,
    new_embedding: Sequence[float],
) -> tuple[bytes, int]:
    """Update an L2-normalized running mean centroid in O(D) (<0.1ms)."""
    new_vec = _to_unit_vector(new_embedding)
    prev = _decode_centroid(existing_bytes)
    safe_count = max(0, int(existing_count))
    if prev is None or safe_count == 0:
        updated = new_vec
        new_count = 1
    else:
        # Cap effective inertia at 50 samples so topic adapts to recent shifts without forgetting.
        weight = min(safe_count, 50)
        blended = (prev * weight + new_vec) / float(weight + 1)
        norm = float(np.linalg.norm(blended))
        updated = (blended / norm) if norm > 0.0 else new_vec
        new_count = safe_count + 1
    return updated.astype("<f4").tobytes(), new_count


def compute_prototype_margin(
    embedding: Sequence[float],
    positive_centroid: bytes | None,
    negative_centroid: bytes | None,
    *,
    max_delta: float = MAX_PROTOTYPE_MARGIN,
) -> float:
    """Compute bounded Rocchio score adjustment in [-max_delta, +max_delta]."""
    pos = _decode_centroid(positive_centroid)
    neg = _decode_centroid(negative_centroid)
    if pos is None and neg is None:
        return 0.0

    vec = _to_unit_vector(embedding)
    pos_sim = float(np.dot(vec, pos)) if pos is not None else 0.0
    neg_sim = float(np.dot(vec, neg)) if neg is not None else 0.0

    # Scaled margin: positive pulls up, negative pushes down, strictly bounded.
    raw_margin = (pos_sim - neg_sim) * max_delta
    bounded = max(-max_delta, min(max_delta, raw_margin))
    logger.debug(
        "topic_prototype_margin_computed",
        pos_sim=round(pos_sim, 4),
        neg_sim=round(neg_sim, 4),
        margin=round(bounded, 4),
    )
    return bounded
