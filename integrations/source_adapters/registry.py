"""Default 7-layer adapter registry and CapabilityProbeEngine factory."""

from __future__ import annotations

import os

from core.config import Settings, get_settings
from core.ports.discovery import SourceAdapterProtocol
from core.ports.http import BrowserPort, HttpClientPort
from core.probing.engine import CapabilityProbeEngine
from integrations.source_adapters.l1_push import (
    L1StreamAdapter,
    L1WebhookAdapter,
    L1WebSubAdapter,
)
from integrations.source_adapters.l2_apis import L2PublicApiAdapter
from integrations.source_adapters.l3_feeds import L3FeedAdapter
from integrations.source_adapters.l4_sitemap import L4SitemapAdapter
from integrations.source_adapters.l5_hidden_api import L5HiddenApiAdapter
from integrations.source_adapters.l6_html_diff import L6HtmlDiffAdapter
from integrations.source_adapters.l7_browser import L7BrowserAdapter


def _resolve_contact_email(
    contact_email: str | None,
    settings: Settings | None,
) -> str:
    if contact_email is not None:
        return contact_email
    if settings is not None:
        return settings.INOFRA_CONTACT_EMAIL
    env_email = os.environ.get("INOFRA_CONTACT_EMAIL")
    if env_email is not None:
        return env_email
    try:
        return get_settings().INOFRA_CONTACT_EMAIL
    except Exception:  # noqa: BLE001
        return "alerts@inofra.local"


def build_default_adapters(
    *,
    http_client: HttpClientPort,
    browser: BrowserPort | None = None,
    contact_email: str | None = None,
    settings: Settings | None = None,
) -> list[SourceAdapterProtocol]:
    """Build the canonical L1-L7 source adapter list."""
    resolved_email = _resolve_contact_email(contact_email, settings)
    adapters: list[SourceAdapterProtocol] = [
        L1WebhookAdapter(),
        L1WebSubAdapter(http_client),
        L1StreamAdapter(http_client),
        L2PublicApiAdapter(http_client, contact_email=resolved_email),
        L3FeedAdapter(http_client),
        L4SitemapAdapter(http_client),
    ]
    if browser is not None:
        adapters.append(L5HiddenApiAdapter(http_client, browser))
    adapters.append(L6HtmlDiffAdapter(http_client))
    if browser is not None:
        adapters.append(L7BrowserAdapter(browser))
    return adapters


def build_default_probe_engine(
    *,
    http_client: HttpClientPort,
    browser: BrowserPort | None = None,
    contact_email: str | None = None,
    settings: Settings | None = None,
) -> CapabilityProbeEngine:
    """Assemble CapabilityProbeEngine with all L1-L7 production adapters."""
    adapters = build_default_adapters(
        http_client=http_client,
        browser=browser,
        contact_email=contact_email,
        settings=settings,
    )
    return CapabilityProbeEngine(adapters)
