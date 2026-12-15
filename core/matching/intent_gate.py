"""Tier-2.5 local NLI intent entailment gate (zero external API cost)."""

from __future__ import annotations

from core.models.domain import TopicSensitivity
from core.ports.ml import NliVerdict
from core.telemetry import get_logger

logger = get_logger(__name__)

_ENTAILMENT_THRESHOLDS: dict[TopicSensitivity, float] = {
    TopicSensitivity.STRICT: 0.68,
    TopicSensitivity.BALANCED: 0.52,
    TopicSensitivity.BROAD: 0.35,
}


def derive_intent_hypothesis(
    topic_prompt: str,
    explicit_hypothesis: str | None = None,
) -> str:
    """Return an explicit NLI hypothesis or deterministically derive one from the topic prompt."""
    if explicit_hypothesis and explicit_hypothesis.strip():
        return explicit_hypothesis.strip()
    cleaned = " ".join(topic_prompt.strip().split())
    return f"This article directly reports a concrete update about: {cleaned}."


def evaluate_intent_gate(
    verdict: NliVerdict,
    *,
    sensitivity: TopicSensitivity = TopicSensitivity.BALANCED,
) -> tuple[bool, float | None, str]:
    """Evaluate a local NLI verdict; fail-open when the local NLI model is unavailable."""
    if not verdict.available or verdict.entailment is None:
        logger.debug("nli_intent_gate_fail_open", reason="nli_unavailable")
        return True, None, "nli_unavailable_fail_open"

    threshold = _ENTAILMENT_THRESHOLDS.get(sensitivity, 0.52)
    passed = verdict.entailment >= threshold
    reason = "nli_entailed" if passed else "nli_entailment_below_threshold"
    logger.info(
        "nli_intent_gate_evaluated",
        entailment=round(verdict.entailment, 4),
        contradiction=round(verdict.contradiction, 4)
        if verdict.contradiction is not None
        else None,
        threshold=threshold,
        passed=passed,
        reason=reason,
    )
    return passed, verdict.entailment, reason
