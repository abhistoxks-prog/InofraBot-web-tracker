"""7-layer capability probing engine and self-healing classification policy."""

from __future__ import annotations

import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from core.models.domain import (
    DetectionLayer,
    SelfHealAction,
    SourceStatus,
    TrackingMode,
    TrackingModeHint,
)
from core.models.probing import ProbeAttempt, ProbeResult
from core.normalization.url import canonicalize_url
from core.ports.discovery import SourceAdapterProtocol
from core.scheduling.rhythm import parse_retry_after
from core.telemetry import PROBE_ATTEMPTS_TOTAL, STAGE_LATENCY_SECONDS, get_logger

logger = get_logger(__name__)

DEFAULT_WATERFALL_ORDER: tuple[DetectionLayer, ...] = (
    DetectionLayer.L1_WEBHOOK,
    DetectionLayer.L1_WEBSUB,
    DetectionLayer.L1_STREAM,
    DetectionLayer.L2_PUBLIC_API,
    DetectionLayer.L3_FEED,
    DetectionLayer.L4_SITEMAP,
    DetectionLayer.L5_HIDDEN_API,
    DetectionLayer.L6_HTML_DIFF,
    DetectionLayer.L7_BROWSER,
)

PAGE_DIFF_WATERFALL_ORDER: tuple[DetectionLayer, ...] = (
    DetectionLayer.L6_HTML_DIFF,
    DetectionLayer.L7_BROWSER,
)

_RESTRICTED_STATUS_CODES: frozenset[int] = frozenset({401, 403, 451})
_CAPTCHA_RE = re.compile(
    r"(?:cf-chl|challenge-platform|g-recaptcha|hcaptcha|turnstile|"
    r"please\s+verify\s+you\s+are\s+(?:a\s+)?human|solve\s+(?:the\s+)?captcha|"
    r"captcha-delivery|px-captcha)",
    re.IGNORECASE,
)


class SourceFetchError(Exception):
    """Structured error raised by source adapters when fetching or parsing fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        headers: Mapping[str, str] | None = None,
        body_sample: str = "",
        parse_failed: bool = False,
        captcha_detected: bool = False,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.headers = dict(headers) if headers else {}
        self.body_sample = body_sample
        self.parse_failed = parse_failed
        self.captcha_detected = captcha_detected


def detect_captcha(
    body_sample: str | bytes = b"",
    headers: Mapping[str, str] | None = None,
) -> bool:
    """Return True if HTTP headers or body sample indicate a CAPTCHA/anti-bot wall."""
    if headers:
        for k, v in headers.items():
            kl = k.lower()
            if kl in {"cf-mitigated", "x-captcha", "x-datadome"} and "challenge" in v.lower():
                return True
            if kl == "cf-mitigated":
                return True
    if not body_sample:
        return False
    text = (
        body_sample.decode("utf-8", errors="replace")
        if isinstance(body_sample, bytes)
        else body_sample
    )
    return _CAPTCHA_RE.search(text[:16_384]) is not None


@dataclass(frozen=True)
class SelfHealDecision:
    """Detailed self-healing classification for a poll or probe failure."""

    action: SelfHealAction
    reason: str = ""
    retry_after_sec: int | None = None


class SelfHealingPolicy:
    """Classifies HTTP status codes, CAPTCHA walls, and parse failures into recovery actions."""

    def __init__(self, *, reprobe_threshold: int = 3) -> None:
        self._reprobe_threshold = max(1, int(reprobe_threshold))

    def evaluate_with_details(
        self,
        *,
        status_code: int | None = None,
        consecutive_failures: int = 0,
        parse_failed: bool = False,
        captcha_detected: bool = False,
        body_sample: str | bytes = b"",
        headers: Mapping[str, str] | None = None,
        error: BaseException | None = None,
    ) -> SelfHealDecision:
        if isinstance(error, SourceFetchError):
            status_code = error.status_code if status_code is None else status_code
            headers = error.headers or headers
            body_sample = error.body_sample or body_sample
            parse_failed = parse_failed or error.parse_failed
            captcha_detected = captcha_detected or error.captcha_detected

        retry_after_raw: str | None = None
        if headers:
            for k, v in headers.items():
                if k.lower() == "retry-after":
                    retry_after_raw = v
                    break
        retry_after_sec = parse_retry_after(retry_after_raw)

        # Rate-limiting (429) MUST NEVER be marked RESTRICTED.
        if status_code == 429:
            return SelfHealDecision(
                action=SelfHealAction.RETRY_BACKOFF,
                reason="HTTP 429 rate limited",
                retry_after_sec=retry_after_sec,
            )

        if captcha_detected or detect_captcha(body_sample, headers):
            return SelfHealDecision(
                action=SelfHealAction.RESTRICTED,
                reason="CAPTCHA / anti-bot challenge detected",
            )

        if status_code in _RESTRICTED_STATUS_CODES:
            return SelfHealDecision(
                action=SelfHealAction.RESTRICTED,
                reason=f"HTTP {status_code} access restricted",
            )

        if parse_failed:
            if consecutive_failures >= self._reprobe_threshold:
                return SelfHealDecision(
                    action=SelfHealAction.REPROBE,
                    reason=(
                        f"{consecutive_failures} consecutive parse failures "
                        f"(threshold={self._reprobe_threshold})"
                    ),
                )
            return SelfHealDecision(
                action=SelfHealAction.RETRY_BACKOFF,
                reason=f"Parse failure ({consecutive_failures}/{self._reprobe_threshold})",
            )

        if status_code in {404, 410}:
            if consecutive_failures >= self._reprobe_threshold:
                return SelfHealDecision(
                    action=SelfHealAction.REPROBE,
                    reason=f"HTTP {status_code} persistent missing endpoint",
                )
            return SelfHealDecision(
                action=SelfHealAction.RETRY_BACKOFF,
                reason=f"HTTP {status_code} transient missing endpoint",
            )

        if status_code is not None and status_code >= 400:
            return SelfHealDecision(
                action=SelfHealAction.RETRY_BACKOFF,
                reason=f"HTTP {status_code} error",
                retry_after_sec=retry_after_sec,
            )

        if error is not None or consecutive_failures > 0:
            return SelfHealDecision(
                action=SelfHealAction.RETRY_BACKOFF,
                reason=str(error) if error is not None else "Transient poll failure",
                retry_after_sec=retry_after_sec,
            )

        return SelfHealDecision(action=SelfHealAction.HEALTHY, reason="ok")

    def evaluate(
        self,
        *,
        status_code: int | None = None,
        consecutive_failures: int = 0,
        parse_failed: bool = False,
        captcha_detected: bool = False,
        body_sample: str | bytes = b"",
        headers: Mapping[str, str] | None = None,
        error: BaseException | None = None,
    ) -> SelfHealAction:
        return self.evaluate_with_details(
            status_code=status_code,
            consecutive_failures=consecutive_failures,
            parse_failed=parse_failed,
            captcha_detected=captcha_detected,
            body_sample=body_sample,
            headers=headers,
            error=error,
        ).action


class CapabilityProbeEngine:
    """Runs the 7-layer source capability waterfall using injected adapters."""

    def __init__(self, adapters: Sequence[SourceAdapterProtocol]) -> None:
        self._adapters_by_layer: dict[DetectionLayer, SourceAdapterProtocol] = {
            adapter.layer: adapter for adapter in adapters
        }

    def get_adapter(self, layer: DetectionLayer) -> SourceAdapterProtocol | None:
        return self._adapters_by_layer.get(layer)

    def _ordered_adapters(
        self, tracking_mode_hint: TrackingModeHint
    ) -> list[SourceAdapterProtocol]:
        order = (
            PAGE_DIFF_WATERFALL_ORDER
            if tracking_mode_hint == TrackingModeHint.PAGE_DIFF
            else DEFAULT_WATERFALL_ORDER
        )
        return [
            self._adapters_by_layer[layer]
            for layer in order
            if layer in self._adapters_by_layer
        ]

    @staticmethod
    def _resolve_tracking_mode(
        tracking_mode_hint: TrackingModeHint,
        winning_attempt: ProbeAttempt | None,
    ) -> TrackingMode:
        if tracking_mode_hint == TrackingModeHint.PAGE_DIFF:
            return TrackingMode.PAGE_DIFF
        if tracking_mode_hint == TrackingModeHint.FEED_DISCOVERY:
            return TrackingMode.FEED_DISCOVERY
        if winning_attempt is not None:
            raw_mode = winning_attempt.candidate_config.get("tracking_mode")
            if raw_mode == TrackingMode.PAGE_DIFF.value:
                return TrackingMode.PAGE_DIFF
        return TrackingMode.FEED_DISCOVERY

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeResult:
        try:
            canonical_base_url = canonicalize_url(url)
        except ValueError:
            canonical_base_url = url.strip()

        shared_context: dict[str, Any] = dict(extra_context) if extra_context else {}
        attempts: list[ProbeAttempt] = []
        winning_attempt: ProbeAttempt | None = None

        for adapter in self._ordered_adapters(tracking_mode_hint):
            start = time.monotonic()
            try:
                attempt = await adapter.probe(
                    url,
                    tracking_mode_hint=tracking_mode_hint,
                    extra_context=shared_context,
                )
            except Exception as exc:  # noqa: BLE001
                elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
                attempt = ProbeAttempt(
                    layer=adapter.layer,
                    succeeded=False,
                    latency_ms=elapsed_ms,
                    status_code=getattr(exc, "status_code", None),
                    reason=f"Adapter probe exception: {exc}",
                )
                PROBE_ATTEMPTS_TOTAL.labels(layer=adapter.layer.value, status="error").inc()
            else:
                PROBE_ATTEMPTS_TOTAL.labels(
                    layer=adapter.layer.value,
                    status="succeeded" if attempt.succeeded else "failed",
                ).inc()
                STAGE_LATENCY_SECONDS.labels(
                    layer=adapter.layer.value, method="probe"
                ).observe(max(0.0, attempt.latency_ms / 1000.0))

            attempts.append(attempt)
            if attempt.succeeded:
                winning_attempt = attempt
                break

        if winning_attempt is not None:
            tracking_mode = self._resolve_tracking_mode(tracking_mode_hint, winning_attempt)
            sample_count = int(winning_attempt.candidate_config.get("sample_items_count", 0))
            return ProbeResult(
                canonical_base_url=canonical_base_url,
                selected_layer=winning_attempt.layer,
                tracking_mode=tracking_mode,
                method_config=dict(winning_attempt.candidate_config),
                status=SourceStatus.HEALTHY,
                attempts=attempts,
                sample_items_count=sample_count,
            )

        # Determine failure status: RESTRICTED only if non-L5 page probes saw 401/403/451/CAPTCHA
        terminal_attempts = [
            a
            for a in attempts
            if a.layer != DetectionLayer.L5_HIDDEN_API
        ]
        saw_restricted = any(
            (a.status_code in _RESTRICTED_STATUS_CODES)
            or ("captcha" in a.reason.lower())
            for a in terminal_attempts
        )
        return ProbeResult(
            canonical_base_url=canonical_base_url,
            selected_layer=None,
            tracking_mode=self._resolve_tracking_mode(tracking_mode_hint, None),
            method_config={},
            status=SourceStatus.RESTRICTED if saw_restricted else SourceStatus.DEGRADED,
            attempts=attempts,
            sample_items_count=0,
        )
