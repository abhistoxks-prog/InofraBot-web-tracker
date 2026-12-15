"""Universal Site DNA classifier across all professional verticals."""

from __future__ import annotations

from urllib.parse import urlsplit

from core.models.domain import DetectionLayer, SiteDnaType
from core.telemetry import get_logger

logger = get_logger(__name__)

_REGULATORY_HOSTS = (
    "sec.gov",
    "fda.gov",
    "cisa.gov",
    "federalregister.gov",
    "rbi.org.in",
    "sebi.gov.in",
    "eur-lex.europa.eu",
    "ftc.gov",
    "justice.gov",
    "who.int",
)
_RESEARCH_HOSTS = (
    "arxiv.org",
    "biorxiv.org",
    "medrxiv.org",
    "openreview.net",
    "pubmed.ncbi.nlm.nih.gov",
    "paperswithcode.com",
    "nature.com",
    "science.org",
)
_AGGREGATOR_HOSTS = (
    "news.ycombinator.com",
    "hn.algolia.com",
    "reddit.com",
    "techmeme.com",
    "lobste.rs",
)


def _host_matches(host: str, suffixes: tuple[str, ...]) -> bool:
    return any(host == s or host.endswith(f".{s}") for s in suffixes)


def classify_site_dna(
    url: str,
    *,
    active_method: DetectionLayer | None = None,
) -> SiteDnaType:
    """Classify a source URL into a professional SiteDnaType (zero I/O, deterministic)."""
    parsed = urlsplit(url.strip().lower())
    host = (parsed.hostname or "").rstrip(".")
    path = parsed.path or "/"

    if _host_matches(host, _REGULATORY_HOSTS) or any(
        tok in path for tok in ("/filings", "/advisories", "/regulatory", "/enforcement", "/edgar")
    ):
        dna = SiteDnaType.REGULATORY_FILING
    elif _host_matches(host, _RESEARCH_HOSTS) or "/papers" in path or "/preprints" in path:
        dna = SiteDnaType.RESEARCH_PREPRINT
    elif (host == "github.com" and "/releases" in path) or any(
        tok in path for tok in ("/changelog", "/releases", "/release-notes", "/whats-new")
    ):
        dna = SiteDnaType.OFFICIAL_CHANGELOG
    elif _host_matches(host, _AGGREGATOR_HOSTS):
        dna = SiteDnaType.AGGREGATOR
    elif any(
        tok in path
        for tok in ("/newsroom", "/news", "/press", "/announcements", "/investor-relations", "/ir/")
    ):
        dna = SiteDnaType.NEWSROOM
    elif "/blog" in path or host.startswith("blog."):
        dna = SiteDnaType.BLOG
    else:
        dna = SiteDnaType.UNKNOWN

    logger.debug(
        "site_dna_classified",
        host=host,
        site_dna=dna.value,
        active_method=active_method.value if active_method else None,
    )
    return dna
