"""Task 3 TDD: Local ONNX NLI Intent Gate with fail-open safety."""

from __future__ import annotations

from core.matching.intent_gate import derive_intent_hypothesis, evaluate_intent_gate
from core.models.domain import TopicSensitivity
from core.ports.ml import NliVerdict
from integrations.ml.onnx_nli import OnnxNliIntentAdapter


async def test_intent_gate_rejects_commentary_and_fails_open_when_unavailable() -> None:
    hyp = derive_intent_hypothesis("New AI model releases")
    assert "New AI model releases" in hyp

    explicit = derive_intent_hypothesis(
        "New AI model releases",
        explicit_hypothesis="This article announces a newly released model.",
    )
    assert explicit == "This article announces a newly released model."

    # Strong entailment passes
    ok, score, reason = evaluate_intent_gate(
        NliVerdict(entailment=0.88, contradiction=0.05, available=True),
        sensitivity=TopicSensitivity.BALANCED,
    )
    assert ok is True
    assert score == 0.88
    assert reason == "nli_entailed"

    # Opinion / commentary with low entailment rejected
    rejected, score2, reason2 = evaluate_intent_gate(
        NliVerdict(entailment=0.14, contradiction=0.72, available=True),
        sensitivity=TopicSensitivity.BALANCED,
    )
    assert rejected is False
    assert score2 == 0.14
    assert reason2 == "nli_entailment_below_threshold"

    # Missing model fails open cleanly without crashing
    fb_ok, fb_score, fb_reason = evaluate_intent_gate(
        NliVerdict(entailment=None, contradiction=None, available=False),
        sensitivity=TopicSensitivity.BALANCED,
    )
    assert fb_ok is True
    assert fb_score is None
    assert fb_reason == "nli_unavailable_fail_open"

    # Real adapter with nonexistent local model path fails open gracefully
    adapter = OnnxNliIntentAdapter(model_dir="__nonexistent_nli_model_dir__")
    verdict = await adapter.verify_entailment("Some article", hyp)
    assert verdict.available is False
    assert verdict.entailment is None
