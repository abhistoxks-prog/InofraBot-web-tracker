"""Pure core probing waterfall and self-healing policy."""

from core.probing.engine import (
    DEFAULT_WATERFALL_ORDER,
    PAGE_DIFF_WATERFALL_ORDER,
    CapabilityProbeEngine,
    SelfHealDecision,
    SelfHealingPolicy,
    SourceFetchError,
    detect_captcha,
)

__all__ = [
    "CapabilityProbeEngine",
    "DEFAULT_WATERFALL_ORDER",
    "PAGE_DIFF_WATERFALL_ORDER",
    "SelfHealDecision",
    "SelfHealingPolicy",
    "SourceFetchError",
    "detect_captcha",
]
