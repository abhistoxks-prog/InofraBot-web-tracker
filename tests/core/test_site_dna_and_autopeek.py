"""Task 2 TDD: Universal Site DNA profiling & auto-peek across all professional verticals."""

from __future__ import annotations

from core.models.domain import SiteDnaType
from core.normalization.peek import should_auto_peek
from core.probing.site_dna import classify_site_dna


def test_site_dna_classification_across_all_professional_verticals() -> None:
    assert (
        classify_site_dna("https://www.sec.gov/news/pressreleases.rss")
        == SiteDnaType.REGULATORY_FILING
    )
    assert (
        classify_site_dna("https://www.cisa.gov/cybersecurity-advisories/all.xml")
        == SiteDnaType.REGULATORY_FILING
    )
    assert (
        classify_site_dna("https://www.fda.gov/news-events/press-announcements")
        == SiteDnaType.REGULATORY_FILING
    )
    assert classify_site_dna("https://arxiv.org/list/cs.LG/recent") == SiteDnaType.RESEARCH_PREPRINT
    assert (
        classify_site_dna("https://github.com/openai/openai-python/releases")
        == SiteDnaType.OFFICIAL_CHANGELOG
    )
    assert classify_site_dna("https://openai.com/news/rss.xml") == SiteDnaType.NEWSROOM
    assert classify_site_dna("https://news.ycombinator.com/") == SiteDnaType.AGGREGATOR
    assert classify_site_dna("https://example.com/blog/latest") == SiteDnaType.BLOG


def test_should_auto_peek_handles_opaque_professional_headlines() -> None:
    # Regulatory filing with thin snippet -> MUST auto-peek
    assert (
        should_auto_peek(
            "Form 8-K — Item 1.01 Entry into a Material Definitive Agreement",
            "",
            site_dna=SiteDnaType.REGULATORY_FILING,
        )
        is True
    )
    # Research paper without "AI" keyword -> MUST auto-peek
    assert (
        should_auto_peek(
            "Sparse Block-Diagonal Projections for Linear-Time Sequence Modeling",
            "cs.LG preprint",
            site_dna=SiteDnaType.RESEARCH_PREPRINT,
        )
        is True
    )
    # Release tag on changelog -> MUST auto-peek
    assert (
        should_auto_peek(
            "Release v2.4.0",
            "",
            site_dna=SiteDnaType.OFFICIAL_CHANGELOG,
        )
        is True
    )
    # Already rich snippet on a newsroom -> no unnecessary peek
    assert (
        should_auto_peek(
            "Acme Corp Launches Enterprise Cloud Platform",
            "Acme Corp today announced the general availability of its new enterprise cloud "
            "platform featuring multi-region failover, zero-trust networking, and native "
            "compliance tooling for regulated industries across North America and Europe.",
            site_dna=SiteDnaType.NEWSROOM,
        )
        is False
    )
