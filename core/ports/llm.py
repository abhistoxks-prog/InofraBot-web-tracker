"""Tier-3 LLM verification port protocol."""

from __future__ import annotations

from typing import Protocol
from uuid import UUID

from core.models.domain import InofraModel


class LLMVerificationResult(InofraModel):
    matched: bool
    confidence: float
    reason: str = ""
    quota_exceeded: bool = False
    failed_closed: bool = False


class LLMVerifierPort(Protocol):
    async def verify_complex_rule(
        self,
        *,
        tenant_id: UUID,
        daily_quota: int,
        topic_prompt: str,
        complex_rule: str,
        item_title: str,
        item_text: str,
    ) -> LLMVerificationResult: ...
