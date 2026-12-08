"""L2 curated public API adapters (Hacker News, GitHub, Reddit, ArXiv, SEC EDGAR)."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from calendar import timegm
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

import feedparser

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url
from core.ports.http import HttpClientPort, HttpResponse
from core.probing.engine import SourceFetchError

_GITHUB_PATH_RE = re.compile(r"^/([^/]+)/([^/]+?)(?:/(releases|commits))?(?:\.git)?/?$")
_ARXIV_LIST_RE = re.compile(r"^/list/([^/]+)(?:/[^/]+)?/?$")
_ARXIV_ABS_RE = re.compile(r"^/abs/([^/]+?)(?:v\d+)?/?$")
_SEC_CIK_RE = re.compile(r"(?:CIK|cik)[=:/]?(\d{1,10})")


def _is_valid_contact_email(email: str | None) -> bool:
    if not email:
        return False
    cleaned = email.strip()
    if not cleaned or "@" not in cleaned:
        return False
    local, _, domain = cleaned.partition("@")
    return bool(local and domain and "." in domain)


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _parse_iso_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _safe_canonical(url: str) -> str:
    try:
        return canonicalize_url(url)
    except ValueError:
        return url


class L2PublicApiAdapter:
    """Adapter for 5 curated high-signal public APIs (HN, GitHub, Reddit, ArXiv, SEC EDGAR)."""

    layer = DetectionLayer.L2_PUBLIC_API

    def __init__(
        self,
        http_client: HttpClientPort,
        *,
        contact_email: str = "alerts@inofra.local",
        max_items: int = 25,
    ) -> None:
        self._http = http_client
        self._contact_email = contact_email.strip() if contact_email else ""
        self._max_items = max(1, int(max_items))

    @property
    def user_agent(self) -> str:
        return f"InofraTracker/1.0 (+mailto:{self._contact_email})"

    def _detect_provider(self, url: str) -> tuple[str, dict[str, Any]] | None:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
        path = parts.path or "/"
        qs = parse_qs(parts.query)

        # 1. Hacker News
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
            return (
                "hacker_news",
                {
                    "api_url": f"https://hacker-news.firebaseio.com/v0/{feed}.json",
                    "limit": self._max_items,
                },
            )
        if host == "hacker-news.firebaseio.com" and "/v0/" in path:
            return (
                "hacker_news",
                {"api_url": url.strip(), "limit": self._max_items},
            )

        # 2. GitHub
        if host in {"github.com", "www.github.com"}:
            match = _GITHUB_PATH_RE.match(path)
            if match:
                owner, repo, section = match.groups()
                kind = section or "releases"
                api_url = (
                    f"https://api.github.com/repos/{owner}/{repo}/{kind}?per_page=20"
                )
                return (
                    "github",
                    {
                        "api_url": api_url,
                        "fallback_commits_url": (
                            f"https://api.github.com/repos/{owner}/{repo}/commits?per_page=20"
                            if section is None
                            else None
                        ),
                        "kind": kind,
                    },
                )
        if host == "api.github.com" and path.startswith("/repos/"):
            kind = (
                "releases"
                if "/releases" in path
                else ("commits" if "/commits" in path else "repo")
            )
            return ("github", {"api_url": url.strip(), "kind": kind})

        # 3. Reddit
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
            query_params.setdefault("limit", str(self._max_items))
            api_url = urlunsplit(
                ("https", "www.reddit.com", clean_path, urlencode(query_params), "")
            )
            return ("reddit", {"api_url": api_url})

        # 4. ArXiv
        if host == "export.arxiv.org" and path.startswith("/api/query"):
            return ("arxiv", {"api_url": url.strip()})
        if host in {"arxiv.org", "www.arxiv.org"}:
            list_match = _ARXIV_LIST_RE.match(path)
            if list_match:
                cat = list_match.group(1)
                api_url = (
                    f"https://export.arxiv.org/api/query?search_query=cat:{cat}"
                    f"&sortBy=submittedDate&sortOrder=descending&max_results={self._max_items}"
                )
                return ("arxiv", {"api_url": api_url})
            abs_match = _ARXIV_ABS_RE.match(path)
            if abs_match:
                arxiv_id = abs_match.group(1)
                api_url = f"https://export.arxiv.org/api/query?id_list={arxiv_id}"
                return ("arxiv", {"api_url": api_url})

        # 5. SEC EDGAR
        if host in {"sec.gov", "www.sec.gov", "data.sec.gov", "efts.sec.gov"}:
            if "output=atom" in parts.query.lower() or path.endswith(".atom"):
                return ("sec_edgar", {"api_url": url.strip(), "format": "atom"})
            cik_match = _SEC_CIK_RE.search(url)
            if cik_match:
                cik_padded = cik_match.group(1).zfill(10)
                return (
                    "sec_edgar",
                    {
                        "api_url": f"https://data.sec.gov/submissions/CIK{cik_padded}.json",
                        "format": "submissions_json",
                        "cik": str(int(cik_padded)),
                    },
                )
            if "browse-edgar" in path:
                return (
                    "sec_edgar",
                    {
                        "api_url": "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&output=atom",
                        "format": "atom",
                    },
                )
            if host == "data.sec.gov" and path.endswith(".json"):
                return ("sec_edgar", {"api_url": url.strip(), "format": "submissions_json"})

        return None

    async def _fetch_hn_items(self, api_url: str, limit: int) -> tuple[list[RawItem], HttpResponse]:
        resp = await self._http.request("GET", api_url, timeout_sec=10.0)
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
                r = await self._http.request("GET", item_url, timeout_sec=8.0)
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

    async def _fetch_github_items(
        self,
        api_url: str,
        kind: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        ua = (
            self.user_agent
            if _is_valid_contact_email(self._contact_email)
            else "InofraTracker/1.0"
        )
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": ua,
        }
        resp = await self._http.request(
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
            for entry in payload[: self._max_items]:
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

    async def _fetch_reddit_items(
        self,
        api_url: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        ua = (
            self.user_agent
            if _is_valid_contact_email(self._contact_email)
            else "InofraTracker/1.0"
        )
        headers = {
            "Accept": "application/json",
            "User-Agent": ua,
        }
        resp = await self._http.request(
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
        for child in children[: self._max_items]:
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

    async def _fetch_atom_items(
        self,
        api_url: str,
        *,
        headers: dict[str, str] | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        resp = await self._http.request(
            "GET",
            api_url,
            etag=etag,
            last_modified=last_modified,
            headers=headers,
            timeout_sec=12.0,
        )
        if resp.not_modified:
            return [], resp
        if resp.status_code >= 400:
            raise SourceFetchError(
                f"Atom API HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )
        parsed = await asyncio.to_thread(feedparser.parse, resp.body)
        if getattr(parsed, "bozo", 0) and not parsed.entries:
            raise SourceFetchError(
                f"Invalid Atom feed: {getattr(parsed, 'bozo_exception', 'unknown')}",
                status_code=resp.status_code,
                parse_failed=True,
            )

        items: list[RawItem] = []
        for entry in parsed.entries[: self._max_items]:
            raw_url = str(entry.get("link") or entry.get("id") or api_url).strip()
            canon = _safe_canonical(raw_url)
            title = " ".join(str(entry.get("title") or canon).split())
            summary = " ".join(str(entry.get("summary") or entry.get("description") or "").split())
            pub_struct = entry.get("published_parsed") or entry.get("updated_parsed")
            pub_dt = (
                datetime.fromtimestamp(timegm(pub_struct), tz=UTC)
                if pub_struct is not None
                else None
            )
            items.append(
                RawItem(
                    canonical_url=canon,
                    raw_url=raw_url,
                    title=title,
                    snippet=summary[:500],
                    published_at=pub_dt,
                    content_hash=_sha256_text(f"{canon}|{title}|{summary[:200]}"),
                )
            )
        return items, resp

    async def _fetch_sec_edgar_items(
        self,
        api_url: str,
        fmt: str,
        cik: str | None,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> tuple[list[RawItem], HttpResponse]:
        if not _is_valid_contact_email(self._contact_email):
            raise SourceFetchError(
                "SEC EDGAR requires non-empty INOFRA_CONTACT_EMAIL in User-Agent",
                status_code=None,
                parse_failed=False,
            )
        sec_headers = {
            "User-Agent": self.user_agent,
            "Accept": "application/json, application/atom+xml",
        }
        if fmt == "atom":
            return await self._fetch_atom_items(
                api_url, headers=sec_headers, etag=etag, last_modified=last_modified
            )

        resp = await self._http.request(
            "GET",
            api_url,
            etag=etag,
            last_modified=last_modified,
            headers=sec_headers,
            timeout_sec=12.0,
        )
        if resp.not_modified:
            return [], resp
        if resp.status_code >= 400:
            raise SourceFetchError(
                f"SEC EDGAR HTTP {resp.status_code}",
                status_code=resp.status_code,
                headers=resp.headers,
                body_sample=resp.body[:500].decode("utf-8", errors="replace"),
            )
        try:
            payload = json.loads(resp.body.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise SourceFetchError(
                f"Invalid SEC JSON: {exc}",
                status_code=resp.status_code,
                parse_failed=True,
            ) from exc

        recent = (
            ((payload.get("filings") or {}).get("recent"))
            if isinstance(payload, dict)
            else None
        )
        if not isinstance(recent, dict):
            raise SourceFetchError(
                "Unexpected SEC EDGAR submissions payload",
                status_code=resp.status_code,
                parse_failed=True,
            )

        company_name = str(payload.get("name") or f"CIK {cik or payload.get('cik', '')}").strip()
        cik_num = str(int(str(cik or payload.get("cik") or "0")))
        accs = recent.get("accessionNumber") or []
        forms = recent.get("form") or []
        dates = recent.get("filingDate") or []
        docs = recent.get("primaryDocument") or []
        descs = recent.get("primaryDocDescription") or []

        items: list[RawItem] = []
        count = min(len(accs), self._max_items)
        for idx in range(count):
            acc = str(accs[idx])
            form = str(forms[idx]) if idx < len(forms) else "FILING"
            fdate = str(dates[idx]) if idx < len(dates) else ""
            doc = str(docs[idx]) if idx < len(docs) else ""
            desc = str(descs[idx]) if idx < len(descs) else ""
            acc_nodash = acc.replace("-", "")
            raw_url = (
                f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/{doc}"
                if doc
                else f"https://www.sec.gov/Archives/edgar/data/{cik_num}/{acc_nodash}/index.htm"
            )
            canon = _safe_canonical(raw_url)
            title = f"{company_name} — Form {form}" + (f" ({desc})" if desc else "")
            pub_dt = _parse_iso_dt(f"{fdate}T00:00:00+00:00") if fdate else None
            items.append(
                RawItem(
                    canonical_url=canon,
                    raw_url=raw_url,
                    title=title,
                    snippet=f"SEC Form {form} filed {fdate} (Accession {acc})",
                    published_at=pub_dt,
                    content_hash=_sha256_text(f"{canon}|{form}|{fdate}|{acc}"),
                    extra={"form": form, "accession_number": acc, "cik": cik_num},
                )
            )
        return items, resp

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        start = time.monotonic()
        detected = self._detect_provider(url)
        if detected is None:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason="URL does not match a curated L2 public API",
            )

        provider, cfg = detected
        if provider == "sec_edgar" and not _is_valid_contact_email(self._contact_email):
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason="SEC EDGAR requires non-empty INOFRA_CONTACT_EMAIL in User-Agent",
            )

        try:
            if provider == "hacker_news":
                items, resp = await self._fetch_hn_items(cfg["api_url"], min(5, cfg["limit"]))
            elif provider == "github":
                items, resp = await self._fetch_github_items(cfg["api_url"], cfg["kind"])
                if not items and cfg.get("fallback_commits_url"):
                    cfg["api_url"] = cfg["fallback_commits_url"]
                    cfg["kind"] = "commits"
                    items, resp = await self._fetch_github_items(cfg["api_url"], "commits")
            elif provider == "reddit":
                items, resp = await self._fetch_reddit_items(cfg["api_url"])
            elif provider == "arxiv":
                items, resp = await self._fetch_atom_items(cfg["api_url"])
            elif provider == "sec_edgar":
                items, resp = await self._fetch_sec_edgar_items(
                    cfg["api_url"], cfg["format"], cfg.get("cik")
                )
            else:
                return ProbeAttempt(
                    layer=self.layer,
                    succeeded=False,
                    latency_ms=0,
                    reason=f"Unknown provider {provider}",
                )
        except SourceFetchError as exc:
            elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                status_code=exc.status_code,
                reason=str(exc),
            )
        except Exception as exc:  # noqa: BLE001
            elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=elapsed_ms,
                reason=f"L2 API error: {exc}",
            )

        elapsed_ms = max(0, int((time.monotonic() - start) * 1000))
        config = {
            "provider": provider,
            **cfg,
            "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
            "sample_items_count": len(items),
        }
        return ProbeAttempt(
            layer=self.layer,
            succeeded=True,
            latency_ms=elapsed_ms,
            status_code=resp.status_code,
            reason=f"Curated L2 API verified ({provider})",
            candidate_config=config,
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        cfg = dict(source.method_config)
        provider = cfg.get("provider")
        if not provider:
            detected = self._detect_provider(source.canonical_base_url)
            if detected is None:
                raise SourceFetchError(
                    "Source does not match a curated L2 API", parse_failed=True
                )
            provider, detected_cfg = detected
            cfg = {**detected_cfg, **cfg}

        api_url = str(cfg.get("api_url") or source.canonical_base_url)
        if provider == "hacker_news":
            items, resp = await self._fetch_hn_items(
                api_url, int(cfg.get("limit", self._max_items))
            )
        elif provider == "github":
            items, resp = await self._fetch_github_items(
                api_url,
                str(cfg.get("kind", "releases")),
                etag=source.etag,
                last_modified=source.last_modified,
            )
        elif provider == "reddit":
            items, resp = await self._fetch_reddit_items(
                api_url,
                etag=source.etag,
                last_modified=source.last_modified,
            )
        elif provider == "arxiv":
            items, resp = await self._fetch_atom_items(
                api_url,
                etag=source.etag,
                last_modified=source.last_modified,
            )
        elif provider == "sec_edgar":
            items, resp = await self._fetch_sec_edgar_items(
                api_url,
                str(cfg.get("format", "submissions_json")),
                cfg.get("cik"),
                etag=source.etag,
                last_modified=source.last_modified,
            )
        else:
            raise SourceFetchError(f"Unknown L2 provider: {provider}", parse_failed=True)

        meta: dict[str, Any] = {
            "status_code": resp.status_code,
            "not_modified": resp.not_modified,
            "etag": resp.etag,
            "last_modified": resp.last_modified,
            "headers": resp.headers,
        }
        return items, meta
