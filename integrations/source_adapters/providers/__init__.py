"""Pluggable curated public API providers for L2PublicApiAdapter."""

from integrations.source_adapters.providers.arxiv import ArXivProvider
from integrations.source_adapters.providers.base import (
    CuratedApiProvider,
    ProviderContext,
    _extract_text,
    _is_valid_contact_email,
    _parse_iso_dt,
    _safe_canonical,
    _sha256_text,
    fetch_atom_items,
)
from integrations.source_adapters.providers.github import GitHubReleasesProvider
from integrations.source_adapters.providers.hackernews import HackerNewsProvider
from integrations.source_adapters.providers.reddit import RedditProvider
from integrations.source_adapters.providers.sec_edgar import SecEdgarProvider

DEFAULT_PROVIDERS: tuple[CuratedApiProvider, ...] = (
    HackerNewsProvider(),
    GitHubReleasesProvider(),
    RedditProvider(),
    ArXivProvider(),
    SecEdgarProvider(),
)

__all__ = [
    "ArXivProvider",
    "CuratedApiProvider",
    "DEFAULT_PROVIDERS",
    "GitHubReleasesProvider",
    "HackerNewsProvider",
    "ProviderContext",
    "RedditProvider",
    "SecEdgarProvider",
    "_extract_text",
    "_is_valid_contact_email",
    "_parse_iso_dt",
    "_safe_canonical",
    "_sha256_text",
    "fetch_atom_items",
]
