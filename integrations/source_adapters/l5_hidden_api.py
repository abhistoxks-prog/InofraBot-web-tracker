"""L5 read-only, replay-verified hidden XHR / GraphQL JSON API sniffer adapter."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urljoin, urlsplit

from jsonpath_ng import parse as jsonpath_parse

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.normalization.url import canonicalize_url
from core.ports.http import BrowserPort, HttpClientPort, SniffedApiEndpoint
from core.probing.engine import SourceFetchError

_STRIPPED_EXACT_HEADERS: frozenset[str] = frozenset(
    {
        "cookie",
        "authorization",
        "proxy-authorization",
        "x-api-key",
        "host",
        "content-length",
        "connection",
    }
)
_STRIPPED_PREFIX_HEADERS: tuple[str, ...] = ("x-csrf-", "x-xsrf-")
_GQL_STRING_OR_COMMENT_RE = re.compile(
    r'"""(?:\\"""|[\s\S])*?"""|"(?:\\.|[^"\\])*"|#[^\r\n]*'
)
_GQL_TOKEN_RE = re.compile(r"\.\.\.|[{}()\[\]:=!@$]|[^\s{}()\[\]:=!@$]+")

_URL_KEYS = ("url", "link", "html_url", "permalink", "href", "canonical_url", "uri")
_TITLE_KEYS = ("title", "headline", "name", "subject")
_SNIPPET_KEYS = ("summary", "description", "snippet", "excerpt", "body", "content_text")
_DATE_KEYS = (
    "published_at",
    "publishedAt",
    "pubDate",
    "created_at",
    "createdAt",
    "date",
    "updated_at",
)
_PREFERRED_ARRAY_KEYS = (
    "items",
    "articles",
    "posts",
    "stories",
    "results",
    "entries",
    "records",
    "data",
)


def sanitize_replay_headers(headers: dict[str, str] | None) -> dict[str, str]:
    """Strip cookies, Authorization, and CSRF headers before plain-HTTP replay."""
    if not headers:
        return {}
    cleaned: dict[str, str] = {}
    for k, v in headers.items():
        kl = k.strip().lower()
        if kl in _STRIPPED_EXACT_HEADERS or kl.startswith(_STRIPPED_PREFIX_HEADERS):
            continue
        cleaned[k] = v
    return cleaned


def _is_read_only_graphql_document(query: str) -> bool:
    """Validate that a GraphQL document contains only read-only query/fragment definitions."""
    stripped = _GQL_STRING_OR_COMMENT_RE.sub(" ", query)
    # GraphQL §2.1.7 Ignored tokens: UnicodeBOM (\ufeff), whitespace, line terminators, comma (,)
    normalized = stripped.replace("\ufeff", " ").replace(",", " ").replace(";", " ")
    tokens = _GQL_TOKEN_RE.findall(normalized)
    if not tokens:
        return False

    brace_depth = 0
    paren_depth = 0
    has_selection_set = False
    prev_token = ""

    for tok in tokens:
        low = tok.lower()
        if tok == "{":
            brace_depth += 1
            has_selection_set = True
        elif tok == "}":
            brace_depth -= 1
            if brace_depth < 0:
                return False
        elif tok == "(":
            paren_depth += 1
        elif tok == ")":
            paren_depth -= 1
            if paren_depth < 0:
                return False
        elif brace_depth == 0 and paren_depth == 0:
            if low in {"mutation", "subscription"} and prev_token not in {"$", "@", "on"}:
                return False
            if prev_token in {"", "}"} and low not in {"query", "fragment"}:
                return False
        prev_token = low

    return brace_depth == 0 and paren_depth == 0 and has_selection_set


def is_read_only_graphql_query(post_data: str | None) -> bool:
    """Return True iff post_data is a JSON-encoded read-only GraphQL query (never mutation)."""
    if not post_data or not post_data.strip():
        return False
    try:
        parsed = json.loads(post_data)
    except (ValueError, TypeError):
        return False

    ops = parsed if isinstance(parsed, list) else [parsed]
    if not ops:
        return False

    for op in ops:
        if not isinstance(op, dict):
            return False
        query = op.get("query")
        if not isinstance(query, str) or not query.strip():
            return False
        if not _is_read_only_graphql_document(query):
            return False
    return True


def is_safe_replayable_endpoint(method: str, post_data: str | None) -> bool:
    """Allow GET always; allow POST iff it is a read-only GraphQL query."""
    upper = method.strip().upper()
    if upper == "GET":
        return True
    if upper == "POST":
        return is_read_only_graphql_query(post_data)
    return False


def _find_item_list_and_path(
    payload: Any, path_prefix: str = "$"
) -> tuple[list[dict[str, Any]], str] | None:
    if isinstance(payload, list):
        dict_items = [x for x in payload if isinstance(x, dict)]
        if dict_items:
            return dict_items, path_prefix
        return None
    if isinstance(payload, dict):
        # Search preferred keys first
        ordered_keys = [k for k in _PREFERRED_ARRAY_KEYS if k in payload] + [
            k for k in payload if k not in _PREFERRED_ARRAY_KEYS
        ]
        for key in ordered_keys:
            val = payload[key]
            child_path = f"{path_prefix}.{key}"
            if isinstance(val, list):
                dict_items = [x for x in val if isinstance(x, dict)]
                if dict_items:
                    return dict_items, child_path
            elif isinstance(val, dict):
                nested = _find_item_list_and_path(val, child_path)
                if nested is not None:
                    return nested
    return None


def _parse_dt(val: Any) -> datetime | None:
    if not isinstance(val, str) or not val.strip():
        return None
    cleaned = val.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def _extract_raw_items_from_json(
    payload: Any,
    base_url: str,
    *,
    items_path: str | None = None,
    max_items: int = 50,
) -> tuple[list[RawItem], str | None]:
    records: list[dict[str, Any]] = []
    resolved_path = items_path

    if items_path:
        try:
            expr = jsonpath_parse(items_path)
            matches = [m.value for m in expr.find(payload)]
            if len(matches) == 1 and isinstance(matches[0], list):
                records = [x for x in matches[0] if isinstance(x, dict)]
            else:
                records = [x for x in matches if isinstance(x, dict)]
        except Exception:  # noqa: BLE001
            records = []

    if not records:
        found = _find_item_list_and_path(payload)
        if found is None:
            return [], None
        records, resolved_path = found

    items: list[RawItem] = []
    for rec in records[:max_items]:
        title = next((str(rec[k]).strip() for k in _TITLE_KEYS if rec.get(k)), "")
        raw_url_val = next((str(rec[k]).strip() for k in _URL_KEYS if rec.get(k)), "")
        if not title and not raw_url_val:
            continue
        raw_url = urljoin(base_url, raw_url_val) if raw_url_val else base_url
        try:
            canon = canonicalize_url(raw_url)
        except ValueError:
            canon = raw_url
        if not title:
            title = canon
        snippet = next((str(rec[k]).strip() for k in _SNIPPET_KEYS if rec.get(k)), "")[:500]
        pub_dt = next((_parse_dt(rec.get(k)) for k in _DATE_KEYS if rec.get(k)), None)
        digest = hashlib.sha256(f"{canon}|{title}|{snippet[:200]}".encode()).hexdigest()
        items.append(
            RawItem(
                canonical_url=canon,
                raw_url=raw_url,
                title=title,
                snippet=snippet,
                published_at=pub_dt,
                content_hash=digest,
            )
        )
    return items, resolved_path


class L5HiddenApiAdapter:
    """Sniffs XHR/GraphQL APIs via BrowserPort and verifies safe plain-HTTP replay."""

    layer = DetectionLayer.L5_HIDDEN_API

    def __init__(
        self,
        http_client: HttpClientPort,
        browser: BrowserPort,
        *,
        max_items: int = 50,
    ) -> None:
        self._http = http_client
        self._browser = browser
        self._max_items = max(1, int(max_items))

    async def _replay_endpoint(
        self,
        url: str,
        method: str,
        headers: dict[str, str],
        post_data: str | None,
    ) -> tuple[int, dict[str, str], Any | None, str]:
        if not is_safe_replayable_endpoint(method, post_data):
            return 405, {}, None, "Blocked non-read POST or GraphQL mutation"

        clean_headers = sanitize_replay_headers(headers)
        upper = method.strip().upper()
        if upper == "POST":
            clean_headers.setdefault("Content-Type", "application/json")
            resp = await self._http.request(
                "POST",
                url,
                headers=clean_headers,
                raw_body=(post_data or "").encode("utf-8"),
                timeout_sec=10.0,
            )
        else:
            resp = await self._http.request(
                "GET",
                url,
                headers=clean_headers,
                timeout_sec=10.0,
            )

        if resp.status_code in {401, 403} or resp.status_code >= 400:
            return (
                resp.status_code,
                resp.headers,
                None,
                f"Plain-HTTP replay rejected with HTTP {resp.status_code}",
            )

        ct = next(
            (v.lower() for k, v in resp.headers.items() if k.lower() == "content-type"),
            "",
        )
        if ct and "json" not in ct and "graphql" not in ct:
            return (
                resp.status_code,
                resp.headers,
                None,
                f"Replay returned non-JSON Content-Type: {ct}",
            )
        try:
            payload = json.loads(resp.body.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            return (
                resp.status_code,
                resp.headers,
                None,
                f"Replay returned invalid JSON: {exc}",
            )
        return resp.status_code, resp.headers, payload, "ok"

    async def probe(
        self,
        url: str,
        *,
        tracking_mode_hint: TrackingModeHint = TrackingModeHint.AUTO,
        extra_context: dict[str, Any] | None = None,
    ) -> ProbeAttempt:
        start = time.monotonic()
        if urlsplit(url).scheme.lower() not in {"http", "https"}:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason="L5 hidden API probe requires http/https URL",
            )

        try:
            sniffed: list[SniffedApiEndpoint] = await self._browser.sniff_json_apis(url)
        except Exception as exc:  # noqa: BLE001
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                reason=f"Playwright XHR sniff error: {exc}",
            )

        last_status: int | None = None
        last_reason = "No replayable JSON XHR/GraphQL APIs discovered"

        for endpoint in sniffed:
            if not is_safe_replayable_endpoint(endpoint.method, endpoint.post_data):
                last_reason = "Blocked non-read POST or GraphQL mutation"
                continue
            try:
                status, _headers, payload, reason = await self._replay_endpoint(
                    endpoint.url,
                    endpoint.method,
                    endpoint.request_headers,
                    endpoint.post_data,
                )
            except Exception as exc:  # noqa: BLE001
                last_reason = f"Replay error: {exc}"
                continue

            last_status = status
            if payload is None:
                last_reason = reason
                continue

            items, detected_path = await asyncio.to_thread(
                _extract_raw_items_from_json,
                payload,
                url,
                max_items=self._max_items,
            )
            if not items:
                last_reason = "JSON replay returned no extractable item list"
                continue

            sanitized_headers = sanitize_replay_headers(endpoint.request_headers)
            return ProbeAttempt(
                layer=self.layer,
                succeeded=True,
                latency_ms=max(0, int((time.monotonic() - start) * 1000)),
                status_code=status,
                reason=(
                    f"Replay-verified hidden JSON API "
                    f"({endpoint.method.upper()} {endpoint.url})"
                ),
                candidate_config={
                    "api_url": endpoint.url,
                    "method": endpoint.method.upper(),
                    "headers": sanitized_headers,
                    "post_data": endpoint.post_data,
                    "items_path": detected_path,
                    "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
                    "sample_items_count": len(items),
                },
            )

        return ProbeAttempt(
            layer=self.layer,
            succeeded=False,
            latency_ms=max(0, int((time.monotonic() - start) * 1000)),
            status_code=last_status,
            reason=last_reason,
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        cfg = source.method_config
        api_url = str(cfg.get("api_url") or source.canonical_base_url)
        method = str(cfg.get("method") or "GET").upper()
        raw_headers = cfg.get("headers")
        headers = sanitize_replay_headers(raw_headers if isinstance(raw_headers, dict) else None)
        post_data = cfg.get("post_data")
        items_path = cfg.get("items_path")

        if not is_safe_replayable_endpoint(method, post_data):
            raise SourceFetchError(
                "Blocked non-read POST or GraphQL mutation during L5 fetch",
                status_code=405,
            )

        status, resp_headers, payload, reason = await self._replay_endpoint(
            api_url, method, headers, post_data
        )
        if payload is None:
            raise SourceFetchError(
                reason,
                status_code=status,
                headers=resp_headers,
                parse_failed=(status < 400),
            )

        items, _ = await asyncio.to_thread(
            _extract_raw_items_from_json,
            payload,
            source.canonical_base_url,
            items_path=str(items_path) if items_path else None,
            max_items=self._max_items,
        )
        if not items and isinstance(payload, dict) is False and isinstance(payload, list) is False:
            raise SourceFetchError("Unexpected JSON payload", status_code=status, parse_failed=True)

        return items, {
            "status_code": status,
            "not_modified": False,
            "headers": resp_headers,
        }
