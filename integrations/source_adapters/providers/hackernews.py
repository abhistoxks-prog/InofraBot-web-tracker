"""Hacker News Firebase API provider for L2PublicApiAdapter."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlsplit

from core.models.probing import RawItem
from core.ports.http import HttpResponse
from core.probing.engine import SourceFetchError
from integrations.source_adapters.providers.base import (
    ProviderContext,
    _safe_canonical,
    _sha256_text,
)


class HackerNewsProvider:
    """Curated provider for Hacker News web and Firebase v0 endpoints."""

    name = "hacker_news"

    def detect(self, url: str, *, max_items: int) -> dict[str, Any] | None:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
        path = parts.path or "/"

        if host == "news.ycombinator.com":
            feed = "topstories"
            if path.startswith("/newest"):
                feed = "newstories"
            elif path.startswith("/best"):
                feed = "beststories"
            elif path.startswith("/ask"):
                feed = "askstories"
            elif path.startswith("/show"):
                feed = "showstories"
            return {
                "api_url": f"https://hacker-news.firebaseio.com/v0/{feed}.json",
                "limit": max_items,
            }
        if host == "hacker-news.firebaseio.com" and "/v0/" in path:
            return {"api_url": url.strip(), "limit": max_items}
        return None

    def validate_config(self, ctx: ProviderContext) -> str | None:
        return None

    async def _fetch(
        self,
        ctx: ProviderContext,
        api_url: str,
        limit: int,
    ) -> tuple[list[RawItem], HttpResponse]:
        resp = await ctx.http.request("GET", api_url, timeout_sec=10.0)
        if resp.status_code >= 400:
            raise SourceFetchError(
                f"HN API returned HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )
        try:
            ids = json.loads(resp.body.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise SourceFetchError(
                f"Invalid HN JSON: {exc}", status_code=resp.status_code, parse_failed=True
            ) from exc

        if not isinstance(ids, list):
            raise SourceFetchError(
                "Unexpected HN IDs payload", status_code=resp.status_code, parse_failed=True
            )

        sem = asyncio.Semaphore(5)

        async def _load_one(item_id: int) -> RawItem | None:
            async with sem:
                item_url = f"https://hacker-news.firebaseio.com/v0/item/{item_id}.json"
                r = await ctx.http.request("GET", item_url, timeout_sec=8.0)
                if r.status_code != 200 or not r.body:
                    return None
                try:
                    data = json.loads(r.body.decode("utf-8"))
                except Exception:  # noqa: BLE001
                    return None
                if not isinstance(data, dict) or data.get("deleted") or data.get("dead"):
                    return None
                title = str(data.get("title") or "").strip()
                if not title:
                    return None
                raw_target = str(
                    data.get("url") or f"https://news.ycombinator.com/item?id={item_id}"
                )
                canon = _safe_canonical(raw_target)
                text_body = str(data.get("text") or "").strip()
                ts = data.get("time")
                pub_dt = (
                    datetime.fromtimestamp(int(ts), tz=UTC)
                    if isinstance(ts, (int, float))
                    else None
                )
                return RawItem(
                    canonical_url=canon,
                    raw_url=raw_target,
                    title=title,
                    snippet=text_body[:500],
                    published_at=pub_dt,
                    content_hash=_sha256_text(f"{canon}|{title}|{text_body[:200]}"),
                    extra={
                        "hn_id": item_id,
                        "score": data.get("score"),
                        "comments_url": f"https://news.ycombinator.com/item?id={item_id}",
                    },
                )

        target_ids = [int(x) for x in ids[:limit] if isinstance(x, int)]
        loaded = await asyncio.gather(*[_load_one(i) for i in target_ids])
        return [item for item in loaded if item is not None], resp

    async def probe_fetch(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
    ) -> tuple[list[RawItem], HttpResponse, dict[str, Any]]:
        limit = min(5, int(cfg.get("limit", ctx.max_items)))
        items, resp = await self._fetch(ctx, str(cfg["api_url"]), limit)
        return items, resp, cfg

    async def fetch_items(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        return await self._fetch(
            ctx,
            str(cfg["api_url"]),
            int(cfg.get("limit", ctx.max_items)),
        )
