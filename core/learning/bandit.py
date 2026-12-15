"""Bayesian Beta-Bernoulli bandit for adaptive source polling and peak-hour scheduling."""

from __future__ import annotations

from collections.abc import Mapping

from core.models.domain import AlertFeedbackType
from core.telemetry import get_logger

logger = get_logger(__name__)

MIN_BANDIT_MULTIPLIER = 0.65
MAX_BANDIT_MULTIPLIER = 1.85


def update_bandit_stats(
    alpha: float,
    beta: float,
    *,
    verdict: AlertFeedbackType,
    decay: float = 0.995,
) -> tuple[float, float]:
    """Update Beta(alpha, beta) parameters with gentle exponential forgetting."""
    a = max(1.0, float(alpha) * decay)
    b = max(1.0, float(beta) * decay)
    if verdict == AlertFeedbackType.USEFUL:
        a += 1.0
    elif verdict in {AlertFeedbackType.NOISE, AlertFeedbackType.FALSE_ALARM}:
        b += 1.0
    elif verdict == AlertFeedbackType.DUPLICATE:
        b += 0.25
    logger.debug(
        "source_bandit_updated",
        verdict=verdict.value,
        alpha=round(a, 3),
        beta=round(b, 3),
    )
    return round(a, 4), round(b, 4)


def compute_bandit_multiplier(
    alpha: float,
    beta: float,
    *,
    publish_hour_histogram: Mapping[str, int] | None = None,
    now_utc_hour: int | None = None,
) -> float:
    """Map Beta(alpha, beta) posterior precision + UTC peak hour into [0.65, 1.85].

    - High precision (p -> 1.0) speeds polling up (multiplier -> 0.70).
    - Noisy sources (p -> 0.0) cool down (multiplier -> 1.85).
    - Neutral prior (alpha=2, beta=2 => p=0.5) returns 1.0 (zero change).
    - Quiet clean sources (p >= 0.5) are NEVER penalized above 1.0.
    """
    a = max(0.5, float(alpha))
    b = max(0.5, float(beta))
    precision = a / (a + b)

    if precision >= 0.5:
        # Linearly map [0.5, 1.0] -> [1.0, 0.70]
        base = 1.0 - (precision - 0.5) * 0.60
    else:
        # Linearly map [0.0, 0.5) -> [1.85, 1.0)
        base = 1.0 + (0.5 - precision) * 1.70

    # Peak UTC hour boost (up to 15% faster when this hour accounts for >= 15% of observed matches)
    if publish_hour_histogram and now_utc_hour is not None:
        total = sum(max(0, int(v)) for v in publish_hour_histogram.values())
        if total >= 5:
            hour_key = f"{int(now_utc_hour) % 24:02d}"
            hour_share = max(0, int(publish_hour_histogram.get(hour_key, 0))) / float(total)
            if hour_share >= 0.15:
                base *= 0.85

    return round(max(MIN_BANDIT_MULTIPLIER, min(MAX_BANDIT_MULTIPLIER, base)), 4)
