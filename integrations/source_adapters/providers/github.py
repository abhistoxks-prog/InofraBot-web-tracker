"""GitHub Releases/Commits API provider for L2PublicApiAdapter."""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urlsplit

from core.models.probing import RawItem
from core.ports.http import HttpResponse
from core.probing.engine import SourceFetchError
from integrations.source_adapters.providers.base import (
    ProviderContext,
    _parse_iso_dt,
    _safe_canonical,
    _sha256_text,
)

_GITHUB_PATH_RE = re.compile(r"^/([^/]+)/([^/]+?)(?:/(releases|commits))?(?:\.git)?/?$")


class GitHubReleasesProvider:
    """Curated provider for GitHub repository releases, commits, and repo metadata."""

    name = "github"

    def detect(self, url: str, *, max_items: int) -> dict[str, Any] | None:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
        path = parts.path or "/"

        if host in {"github.com", "www.github.com"}:
            match = _GITHUB_PATH_RE.match(path)
            if match:
                owner, repo, section = match.groups()
                kind = section or "releases"
                api_url = (
                    f"https://api.github.com/repos/{owner}/{repo}/{kind}?per_page=20"
                )
                return {
                    "api_url": api_url,
                    "fallback_commits_url": (
                        f"https://api.github.com/repos/{owner}/{repo}/commits?per_page=20"
                        if section is None
                        else None
                    ),
                    "kind": kind,
                }
        if host == "api.github.com" and path.startswith("/repos/"):
            kind = (
                "releases"
                if "/releases" in path
                else ("commits" if "/commits" in path else "repo")
            )
            return {"api_url": url.strip(), "kind": kind}
        return None

    def validate_config(self, ctx: ProviderContext) -> str | None:
        return None

    async def _fetch(
        self,
        ctx: ProviderContext,
        api_url: str,
        kind: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        headers = {
            "Accept": "application/vnd.github+json",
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
                f"GitHub API HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )
        try:
            payload = json.loads(resp.body.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise SourceFetchError(
                f"Invalid GitHub JSON: {exc}",
                status_code=resp.status_code,
                parse_failed=True,
            ) from exc

        items: list[RawItem] = []
        if isinstance(payload, list):
            for entry in payload[: ctx.max_items]:
                if not isinstance(entry, dict):
                    continue
                if "tag_name" in entry or kind == "releases":
                    raw_url = str(entry.get("html_url") or api_url)
                    tag = str(entry.get("tag_name") or "").strip()
                    name = str(entry.get("name") or tag).strip()
                    title = f"{name} ({tag})" if tag and tag not in name else (name or tag)
                    snippet = str(entry.get("body") or "")[:500]
                    pub = _parse_iso_dt(entry.get("published_at") or entry.get("created_at"))
                    items.append(
                        RawItem(
                            canonical_url=_safe_canonical(raw_url),
                            raw_url=raw_url,
                            title=title or "GitHub Release",
                            snippet=snippet,
                            published_at=pub,
                            content_hash=_sha256_text(f"{raw_url}|{title}|{snippet[:200]}"),
                        )
                    )
                else:
                    raw_commit = entry.get("commit")
                    commit_obj = raw_commit if isinstance(raw_commit, dict) else {}
                    msg = str(commit_obj.get("message") or "").strip()
                    title = msg.splitlines()[0] if msg else str(entry.get("sha") or "Commit")
                    raw_url = str(entry.get("html_url") or api_url)
                    raw_author = commit_obj.get("author")
                    author = raw_author if isinstance(raw_author, dict) else {}
                    pub = _parse_iso_dt(author.get("date"))
                    items.append(
                        RawItem(
                            canonical_url=_safe_canonical(raw_url),
                            raw_url=raw_url,
                            title=title[:300],
                            snippet=msg[:500],
                            published_at=pub,
                            content_hash=_sha256_text(f"{raw_url}|{entry.get('sha')}|{title}"),
                        )
                    )
        elif isinstance(payload, dict) and payload.get("html_url"):
            raw_url = str(payload["html_url"])
            title = str(payload.get("full_name") or payload.get("name") or raw_url)
            desc = str(payload.get("description") or "")
            pub = _parse_iso_dt(payload.get("pushed_at") or payload.get("updated_at"))
            items.append(
                RawItem(
                    canonical_url=_safe_canonical(raw_url),
                    raw_url=raw_url,
                    title=title,
                    snippet=desc[:500],
                    published_at=pub,
                    content_hash=_sha256_text(f"{raw_url}|{payload.get('pushed_at')}|{desc}"),
                )
            )
        else:
            raise SourceFetchError(
                "Unexpected GitHub JSON shape",
                status_code=resp.status_code,
                parse_failed=True,
            )
        return items, resp

    async def probe_fetch(
        self,
        ctx: ProviderContext,
        cfg: dict[str, Any],
    ) -> tuple[list[RawItem], HttpResponse, dict[str, Any]]:
        updated_cfg = dict(cfg)
        items, resp = await self._fetch(
            ctx, str(updated_cfg["api_url"]), str(updated_cfg["kind"])
        )
        if not items and updated_cfg.get("fallback_commits_url"):
            updated_cfg["api_url"] = updated_cfg["fallback_commits_url"]
            updated_cfg["kind"] = "commits"
            items, resp = await self._fetch(ctx, str(updated_cfg["api_url"]), "commits")
        return items, resp, updated_cfg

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
            str(cfg.get("kind", "releases")),
            etag=etag,
            last_modified=last_modified,
        )
