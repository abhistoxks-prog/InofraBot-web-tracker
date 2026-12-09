"""Deterministic tracking strategy planner (zero LLM quota cost)."""

from __future__ import annotations

from typing import Literal
from urllib.parse import urlsplit

from core.models.domain import InofraModel
from core.normalization.url import canonicalize_url, registrable_domain

TrackingStrategy = Literal["DIRECT_URL", "DOMAIN_MAP"]
TrackingModeOverride = Literal["AUTO", "DIRECT_URL", "DOMAIN_MAP"]

# Known aggregators & curated L2 API hosts where probing directly beats domain mapping.
_DIRECT_API_HOSTS: frozenset[str] = frozenset(
    {
        "news.ycombinator.com",
        "hn.algolia.com",
        "reddit.com",
        "www.reddit.com",
        "old.reddit.com",
        "github.com",
        "arxiv.org",
        "export.arxiv.org",
        "sec.gov",
        "www.sec.gov",
    }
)


class TrackingPlan(InofraModel):
    strategy: TrackingStrategy
    normalized_target: str
    root_domain: str
    reason: str
    derived_name: str


def _derive_topic_name(prompt: str, custom_name: str | None) -> str:
    if custom_name and custom_name.strip():
        return custom_name.strip()[:80]
    words = " ".join(prompt.strip().split()).split(" ")[:6]
    candidate = " ".join(words)
    return candidate if len(candidate) <= 56 else f"{candidate[:53]}..."


def plan_tracking(
    prompt: str,
    target: str,
    *,
    mode_override: TrackingModeOverride = "AUTO",
    custom_name: str | None = None,
) -> TrackingPlan:
    """Decide whether a tracking target should use DIRECT_URL (L1-L7) or DOMAIN_MAP."""
    cleaned_prompt = prompt.strip()
    if not cleaned_prompt:
        raise ValueError("Tracking prompt must be non-empty")

    cleaned_target = target.strip()
    if not cleaned_target:
        raise ValueError("Tracking target URL or domain must be non-empty")

    if "://" not in cleaned_target:
        # Reject explicit non-http schemes like javascript: or data:
        if ":" in cleaned_target.split("/", 1)[0]:
            raise ValueError(f"Unsupported URL scheme in target: {cleaned_target!r}")
        raw_url = f"https://{cleaned_target}"
    else:
        raw_url = cleaned_target

    canon_url = canonicalize_url(raw_url)
    parsed = urlsplit(canon_url)
    host = (parsed.hostname or "").lower()
    if not host or "." not in host:
        raise ValueError(f"Target must include a valid host/domain: {cleaned_target!r}")

    root_domain = registrable_domain(canon_url) or host
    has_path_or_query = bool((parsed.path and parsed.path != "/") or parsed.query)
    derived_name = _derive_topic_name(cleaned_prompt, custom_name)

    if mode_override == "DIRECT_URL":
        return TrackingPlan(
            strategy="DIRECT_URL",
            normalized_target=canon_url,
            root_domain=root_domain,
            reason="Explicit DIRECT_URL override selected.",
            derived_name=derived_name,
        )

    if mode_override == "DOMAIN_MAP":
        return TrackingPlan(
            strategy="DOMAIN_MAP",
            normalized_target=f"https://{root_domain}/",
            root_domain=root_domain,
            reason="Explicit DOMAIN_MAP override selected.",
            derived_name=derived_name,
        )

    if host in _DIRECT_API_HOSTS:
        return TrackingPlan(
            strategy="DIRECT_URL",
            normalized_target=canon_url,
            root_domain=root_domain,
            reason=f"Detected curated aggregator/API host ({host}); probing directly via L1-L7.",
            derived_name=derived_name,
        )

    if has_path_or_query:
        return TrackingPlan(
            strategy="DIRECT_URL",
            normalized_target=canon_url,
            root_domain=root_domain,
            reason="Target points to a specific feed/section URL; probing directly via L1-L7.",
            derived_name=derived_name,
        )

    return TrackingPlan(
        strategy="DOMAIN_MAP",
        normalized_target=f"https://{root_domain}/",
        root_domain=root_domain,
        reason=(
            f"Bare root domain ({root_domain}); mapping site sections once and activating "
            "only sections relevant to your prompt."
        ),
        derived_name=derived_name,
    )
