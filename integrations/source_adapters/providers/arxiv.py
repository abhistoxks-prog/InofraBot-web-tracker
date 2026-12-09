"""ArXiv Atom API provider for L2PublicApiAdapter."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlsplit

from core.models.probing import RawItem
from core.ports.http import HttpResponse
from integrations.source_adapters.providers.base import (
    ProviderContext,
    fetch_atom_items,
)

_ARXIV_LIST_RE = re.compile(r"^/list/([^/]+)(?:/[^/]+)?/?$")
_ARXIV_ABS_RE = re.compile(r"^/abs/([^/]+?)(?:v\d+)?/?$")


class ArXivProvider:
    """Curated provider for ArXiv category listings, papers, and query APIs."""

    name = "arxiv"

    def detect(self, url: str, *, max_items: int) -> dict[str, Any] | None:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
        path = parts.path or "/"

        if host == "export.arxiv.org" and path.startswith("/api/query"):
            return {"api_url": url.strip()}
        if host in {"arxiv.org", "www.arxiv.org"}:
            list_match = _ARXIV_LIST_RE.match(path)
            if list_match:
                cat = list_match.group(1)
                api_url = (
                    f"https://export.arxiv.org/api/query?search_query=cat:{cat}"
                    f"&sortBy=submittedDate&sortOrder=descending&max_results={max_items}"
                )
                return {"api_url": api_url}
            abs_match = _ARXIV_ABS_RE.match(path)
            if abs_match:
                arxiv_id = abs_match.group(1)
                api_url = f"https://export.arxiv.org/api/query?id_list={arxiv_id}"
                return {"api_url": api_url}
        return None

    def validate_config(self, ctx: ProviderContext) -> str | None:
        return None

    async def probe_fetch(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
    ) -> tuple[list[RawItem], HttpResponse, dict[str, Any]]:
        items, resp = await self.fetch_items(ctx, cfg)
        return items, resp, cfg

    async def fetch_items(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        return await fetch_atom_items(
            ctx,
            str(cfg["api_url"]),
            etag=etag,
            last_modified=last_modified,
        )
