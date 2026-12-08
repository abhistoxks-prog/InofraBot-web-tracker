"""L1-L7 production source adapters and probe engine factory."""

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
from integrations.source_adapters.registry import (
    build_default_adapters,
    build_default_probe_engine,
)

__all__ = [
    "L1StreamAdapter",
    "L1WebSubAdapter",
    "L1WebhookAdapter",
    "L2PublicApiAdapter",
    "L3FeedAdapter",
    "L4SitemapAdapter",
    "L5HiddenApiAdapter",
    "L6HtmlDiffAdapter",
    "L7BrowserAdapter",
    "build_default_adapters",
    "build_default_probe_engine",
]
