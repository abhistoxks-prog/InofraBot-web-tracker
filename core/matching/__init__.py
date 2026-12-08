"""Pure domain 3-tier semantic routing engine."""

from core.matching.router import (
    SemanticRouter,
    SemanticRouteResult,
    TopicMatchDecision,
    compute_prompt_cache_key,
)

__all__ = [
    "SemanticRouteResult",
    "SemanticRouter",
    "TopicMatchDecision",
    "compute_prompt_cache_key",
]
