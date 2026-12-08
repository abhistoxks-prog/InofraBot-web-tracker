"""Structured logging and low-cardinality Prometheus telemetry."""

from __future__ import annotations

import logging
from typing import Any

import structlog
from prometheus_client import Counter, Histogram, generate_latest

_SENSITIVE_KEYS = frozenset(
    {
        "api_key",
        "authorization",
        "bootstrap_admin_api_key",
        "gateway_shared_secret",
        "gemini_api_key",
        "ingest_secret",
        "ingest_secret_encrypted",
        "key_hash",
        "metrics_bearer_token",
        "password",
        "secret",
        "secret_encrypted",
        "token",
        "webhook_encryption_keys",
    }
)


def _redact_sensitive_fields(
    _logger: Any, _method_name: str, event_dict: dict[str, Any]
) -> dict[str, Any]:
    for key in list(event_dict.keys()):
        if key.lower() in _SENSITIVE_KEYS:
            event_dict[key] = "[REDACTED]"
    return event_dict


def configure_logging(*, json_output: bool = False, level: int = logging.INFO) -> None:
    """Configure structlog with automatic secret redaction."""
    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _redact_sensitive_fields,
    ]
    if json_output:
        processors.append(structlog.processors.JSONRenderer())
    else:
        processors.append(structlog.dev.ConsoleRenderer())

    structlog.configure(
        processors=processors,
        wrapper_class=structlog.make_filtering_bound_logger(level),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    return structlog.get_logger(name)


# Strictly low-cardinality Prometheus metrics (enum labels only).
POLLS_TOTAL = Counter(
    "inofra_polls_total",
    "Total number of source poll executions.",
    ["layer", "status"],
)

PROBE_ATTEMPTS_TOTAL = Counter(
    "inofra_probe_attempts_total",
    "Total number of 7-layer probe attempts.",
    ["layer", "status"],
)

MATCH_TIER_TOTAL = Counter(
    "inofra_match_tier_total",
    "Semantic matching decisions by tier and outcome.",
    ["tier", "status"],
)

EVENTS_EMITTED_TOTAL = Counter(
    "inofra_events_emitted_total",
    "Total verified match events emitted.",
    ["event_type"],
)

WEBHOOK_DELIVERIES_TOTAL = Counter(
    "inofra_webhook_deliveries_total",
    "Total outbound webhook delivery attempts.",
    ["status"],
)

DLQ_MESSAGES_TOTAL = Counter(
    "inofra_dlq_messages_total",
    "Total messages routed to dead-letter queues.",
    ["stream"],
)

STAGE_LATENCY_SECONDS = Histogram(
    "inofra_stage_latency_seconds",
    "Execution duration of pipeline stages.",
    ["layer", "method"],
)


def get_metrics_bytes() -> bytes:
    """Return Prometheus text exposition payload."""
    return generate_latest()
