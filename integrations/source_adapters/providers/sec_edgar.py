"""SEC EDGAR submissions JSON & Atom API provider for L2PublicApiAdapter."""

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
    fetch_atom_items,
)

_SEC_CIK_RE = re.compile(r"(?:CIK|cik)[=:/]?(\d{1,10})")
_SEC_EMAIL_ERROR = "SEC EDGAR requires non-empty INOFRA_CONTACT_EMAIL in User-Agent"


class SecEdgarProvider:
    """Curated provider for SEC EDGAR submissions JSON and Atom feeds."""

    name = "sec_edgar"

    def detect(self, url: str, *, max_items: int) -> dict[str, Any] | None:
        parts = urlsplit(url.strip())
        host = (parts.hostname or "").lower()
        path = parts.path or "/"

        if host in {"sec.gov", "www.sec.gov", "data.sec.gov", "efts.sec.gov"}:
            if "output=atom" in parts.query.lower() or path.endswith(".atom"):
                return {"api_url": url.strip(), "format": "atom"}
            cik_match = _SEC_CIK_RE.search(url)
            if cik_match:
                cik_padded = cik_match.group(1).zfill(10)
                return {
                    "api_url": f"https://data.sec.gov/submissions/CIK{cik_padded}.json",
                    "format": "submissions_json",
                    "cik": str(int(cik_padded)),
                }
            if "browse-edgar" in path:
                return {
                    "api_url": "https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&output=atom",
                    "format": "atom",
                }
            if host == "data.sec.gov" and path.endswith(".json"):
                return {"api_url": url.strip(), "format": "submissions_json"}
        return None

    def validate_config(self, ctx: ProviderContext) -> str | None:
        if not ctx.has_valid_contact_email:
            return _SEC_EMAIL_ERROR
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
        if not ctx.has_valid_contact_email:
            raise SourceFetchError(
                _SEC_EMAIL_ERROR,
                status_code=None,
                parse_failed=False,
            )
        api_url = str(cfg["api_url"])
        fmt = str(cfg.get("format", "submissions_json"))
        cik = cfg.get("cik")
        sec_headers = {
            "User-Agent": ctx.user_agent,
            "Accept": "application/json, application/atom+xml",
        }
        if fmt == "atom":
            return await fetch_atom_items(
                ctx,
                api_url,
                headers=sec_headers,
                etag=etag,
                last_modified=last_modified,
            )

        resp = await ctx.http.request(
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
        count = min(len(accs), ctx.max_items)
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
