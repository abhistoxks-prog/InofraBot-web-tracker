"""Reddit JSON API provider for L2PublicApiAdapter."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

from core.models.probing import RawItem
from core.ports.http import HttpResponse
from core.probing.engine import SourceFetchError
from integrations.source_adapters.providers.base import (
    ProviderContext,
    _safe_canonical,
    _sha256_text,
)


class RedditProvider:
    """Curated provider for Reddit subreddit/user JSON listings."""

    name = "reddit"

    def detect(self, url: str, *, max_items: int) -> dict[str, Any] | None:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
        path = parts.path or "/"
        qs = parse_qs(parts.query)

        if host in {"reddit.com", "www.reddit.com", "old.reddit.com"} and (
            path.startswith("/r/") or path.startswith("/user/") or path.endswith(".json")
        ):
            clean_path = path.rstrip("/") or "/"
            if not clean_path.endswith(".json"):
                if clean_path.count("/") <= 2:
                    clean_path = f"{clean_path}/.json"
                else:
                    clean_path = f"{clean_path}.json"
            query_params = {k: v[0] for k, v in qs.items() if v}
            query_params.setdefault("limit", str(max_items))
            api_url = urlunsplit(
                ("https", "www.reddit.com", clean_path, urlencode(query_params), "")
            )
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
        api_url = str(cfg["api_url"])
        headers = {
            "Accept": "application/json",
            "User-Agent": ctx.compliant_user_agent,
        }
        resp = await ctx.http.request(
            "GET",
            api_url,
            etag=etag,
            last_modified=last_modified,
            headers=headers,
            timeout_sec=10.0,
        )
        if resp.not_modified:
            return [], resp
        if resp.status_code >= 400:
            raise SourceFetchError(
                f"Reddit JSON HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )
        try:
            payload = json.loads(resp.body.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise SourceFetchError(
                f"Invalid Reddit JSON: {exc}",
                status_code=resp.status_code,
                parse_failed=True,
            ) from exc

        children = (
            (payload.get("data") or {}).get("children")
            if isinstance(payload, dict)
            else None
        )
        if not isinstance(children, list):
            raise SourceFetchError(
                "Unexpected Reddit JSON shape",
                status_code=resp.status_code,
                parse_failed=True,
            )

        items: list[RawItem] = []
        for child in children[: ctx.max_items]:
            post = child.get("data") if isinstance(child, dict) else None
            if not isinstance(post, dict):
                continue
            title = str(post.get("title") or "").strip()
            if not title:
                continue
            permalink = str(post.get("permalink") or "")
            raw_url = str(
                post.get("url")
                or (f"https://www.reddit.com{permalink}" if permalink else api_url)
            )
            canon = _safe_canonical(raw_url)
            selftext = str(post.get("selftext") or "").strip()
            created = post.get("created_utc")
            pub = (
                datetime.fromtimestamp(float(created), tz=UTC)
                if isinstance(created, (int, float))
                else None
            )
            items.append(
                RawItem(
                    canonical_url=canon,
                    raw_url=raw_url,
                    title=title,
                    snippet=selftext[:500],
                    published_at=pub,
                    content_hash=_sha256_text(f"{canon}|{title}|{selftext[:200]}"),
                    extra={"subreddit": post.get("subreddit"), "post_id": post.get("id")},
                )
            )
        return items, resp
