"""Fail-closed Gemini Tier-3 complex rule verifier with Redis daily quota."""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from google import genai
from google.genai import types
from pydantic import BaseModel, Field, ValidationError

from core.config import Settings, get_settings
from core.ports.llm import LLMVerificationResult
from core.ports.queue import QueuePort
from core.telemetry import get_logger

_LOG = get_logger(__name__)
_QUOTA_TTL_SEC = 86_400


class _GeminiVerdictSchema(BaseModel):
    matched: bool
    confidence: float = Field(ge=0.0, le=1.0)
    reason: str = ""


class GeminiVerifierAdapter:
    """Tier-3 LLM complex-rule verifier using google-genai structured JSON output."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        model_id: str | None = None,
        queue: QueuePort | None = None,
        timeout_sec: float = 10.0,
        max_retries: int = 2,
        client: Any | None = None,
    ) -> None:
        try:
            settings: Settings | None = (
                get_settings() if (api_key is None or model_id is None) else None
            )
        except ValidationError:
            settings = None
        fallback_key = os.environ.get("GEMINI_API_KEY", "")
        self._api_key = (
            api_key
            if api_key is not None
            else (settings.GEMINI_API_KEY if settings is not None else fallback_key)
        ).strip()
        self._model_id = model_id or (
            settings.GEMINI_MODEL_ID
            if settings is not None
            else os.environ.get("GEMINI_MODEL_ID", "gemini-2.5-flash")
        )
        self._queue = queue
        self._timeout_sec = max(1.0, timeout_sec)
        self._max_retries = max(0, max_retries)
        self._client = client

    def _get_client(self) -> Any:
        if self._client is None:
            self._client = genai.Client(
                api_key=self._api_key,
                http_options=types.HttpOptions(timeout=int(self._timeout_sec * 1000)),
            )
        return self._client

    @staticmethod
    def quota_key(tenant_id: UUID, now: datetime | None = None) -> str:
        day = (now or datetime.now(UTC)).strftime("%Y-%m-%d")
        return f"inofra:llm_quota:{tenant_id}:{day}"

    async def verify_complex_rule(
        self,
        *,
        tenant_id: UUID,
        daily_quota: int,
        topic_prompt: str,
        complex_rule: str,
        item_title: str,
        item_text: str,
    ) -> LLMVerificationResult:
        """Verify an ambiguous or complex-rule match, failing closed on errors or quota."""
        if not self._api_key:
            return LLMVerificationResult(
                matched=False,
                confidence=0.0,
                reason="GEMINI_API_KEY is not configured",
                quota_exceeded=False,
                failed_closed=True,
            )

        if daily_quota <= 0:
            return LLMVerificationResult(
                matched=False,
                confidence=0.0,
                reason="Tenant LLM daily quota is zero",
                quota_exceeded=True,
                failed_closed=True,
            )

        if self._queue is not None:
            key = self.quota_key(tenant_id)
            used = await self._queue.incr_with_ttl(key, ttl_sec=_QUOTA_TTL_SEC)
            if used > daily_quota:
                return LLMVerificationResult(
                    matched=False,
                    confidence=0.0,
                    reason="Daily LLM verification quota exceeded",
                    quota_exceeded=True,
                    failed_closed=True,
                )

        prompt = (
            "Evaluate whether the following news/change item satisfies BOTH the topic intent "
            "and the complex rule. Respond strictly with JSON matching the schema.\n\n"
            f"Topic Intent: {topic_prompt}\n"
            f"Complex Rule: {complex_rule}\n"
            f"Item Title: {item_title}\n"
            f"Item Text: {item_text[:3000]}\n"
        )
        config = types.GenerateContentConfig(
            temperature=0.0,
            response_mime_type="application/json",
            response_schema=_GeminiVerdictSchema,
        )

        last_exc: Exception | None = None
        client = self._get_client()
        for attempt in range(self._max_retries + 1):
            try:
                response = await asyncio.wait_for(
                    client.aio.models.generate_content(
                        model=self._model_id,
                        contents=prompt,
                        config=config,
                    ),
                    timeout=self._timeout_sec,
                )
                raw_text = getattr(response, "text", None) or ""
                verdict = _GeminiVerdictSchema.model_validate_json(raw_text)
                confidence = max(0.0, min(1.0, float(verdict.confidence)))
                return LLMVerificationResult(
                    matched=verdict.matched,
                    confidence=confidence,
                    reason=verdict.reason,
                    quota_exceeded=False,
                    failed_closed=False,
                )
            except Exception as exc:
                last_exc = exc
                if attempt < self._max_retries:
                    await asyncio.sleep(0.25 * (2**attempt))

        _LOG.warning(
            "gemini_verification_failed_closed",
            tenant_id=str(tenant_id),
            model_id=self._model_id,
            error_type=type(last_exc).__name__ if last_exc is not None else "UnknownError",
        )
        return LLMVerificationResult(
            matched=False,
            confidence=0.0,
            reason=f"LLM verification failed closed: {type(last_exc).__name__}",
            quota_exceeded=False,
            failed_closed=True,
        )
