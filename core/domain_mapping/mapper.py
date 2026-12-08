"""Semantic domain mapper building shared DomainSections and seeding deep-crawl frontier."""

from __future__ import annotations

import asyncio
import gzip
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from io import BytesIO
from typing import Any
from urllib.parse import urljoin, urlsplit
from uuid import uuid4

from bs4 import BeautifulSoup
from lxml import etree

from core.domain_mapping.traps import is_crawler_trap
from core.models.domain import (
    ActivationState,
    CrawlFrontierPage,
    Domain,
    DomainScope,
    DomainSection,
    FrontierPageStatus,
    MappingStatus,
)
from core.normalization.url import canonicalize_url, registrable_domain
from core.ports.discovery import CTSubdomainPort
from core.ports.http import HttpClientPort
from core.ports.ml import EmbeddingPort
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.ports.vector import VectorStorePort
from core.telemetry import get_logger

logger = get_logger(__name__)

_LOCALE_SEGMENT_RE = re.compile(r"^(?:[a-z]{2}(?:-[a-z]{2})?|english|global|intl)$", re.IGNORECASE)
_CATEGORY_HINTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("news", ("news", "press", "blog", "media", "announcements", "stories", "updates")),
    ("investor", ("investor", "ir", "earnings", "financial", "sec", "shareholder")),
    ("careers", ("career", "careers", "jobs", "hiring", "recruit", "talent")),
    ("engineering", ("tech", "technology", "research", "engineering", "developer", "docs")),
    ("products", ("product", "products", "solutions", "platform", "services")),
    ("legal", ("legal", "privacy", "terms", "compliance", "policy")),
)


@dataclass
class _NavCandidate:
    url: str
    title: str
    origin: str
    breadcrumb: str = ""


def _humanize_slug(slug: str) -> str:
    cleaned = re.sub(r"[-_]+", " ", slug).strip()
    return cleaned.title() if cleaned else "General"


def _infer_category(text: str) -> str:
    lowered = text.lower()
    for category, hints in _CATEGORY_HINTS:
        if any(hint in lowered for hint in hints):
            return category
    return "general"


def _section_prefix_for_url(url: str) -> tuple[str, str, str]:
    """Return (origin_base, url_prefix, parent_url) grouping locale/language subtrees cleanly."""
    parts = urlsplit(url)
    origin = f"{parts.scheme.lower()}://{parts.netloc.lower()}"
    segments = [seg for seg in parts.path.split("/") if seg]
    if not segments:
        return origin, "/", f"{origin}/"
    if len(segments) >= 2 and _LOCALE_SEGMENT_RE.match(segments[0]):
        prefix = f"/{segments[0]}/{segments[1]}"
    else:
        prefix = f"/{segments[0]}"
    return origin, prefix, f"{origin}{prefix}"


def _parse_homepage_sync(
    html: str,
    base_url: str,
    *,
    root_domain: str,
    allow_patterns: list[str],
    deny_patterns: list[str],
) -> tuple[list[_NavCandidate], list[str], list[str], list[str]]:
    """Extract nav/footer/breadcrumb sections, discovered subdomains, sitemap hints, and links."""
    try:
        soup = BeautifulSoup(html, "lxml")
    except Exception:  # noqa: BLE001
        soup = BeautifulSoup(html, "html.parser")

    nav_candidates: list[_NavCandidate] = []
    subdomains: set[str] = set()
    sitemap_hints: list[str] = []
    discovered_links: list[str] = []
    seen_links: set[str] = set()

    for link_tag in soup.find_all("link", href=True):
        rels = [str(r).lower() for r in (link_tag.get("rel") or [])]
        if "sitemap" in rels:
            sitemap_hints.append(urljoin(base_url, str(link_tag["href"]).strip()))

    def _collect_container_links(container: Any, origin: str, breadcrumb: str = "") -> None:
        for anchor in container.find_all("a", href=True):
            href = str(anchor["href"]).strip()
            if not href or href.startswith("#"):
                continue
            resolved = urljoin(base_url, href)
            try:
                canon = canonicalize_url(resolved)
            except ValueError:
                continue
            host = (urlsplit(canon).hostname or "").lower()
            if host and host != root_domain and registrable_domain(host) == root_domain:
                subdomains.add(host)
            if is_crawler_trap(
                canon,
                allow_patterns=allow_patterns,
                deny_patterns=deny_patterns,
                root_domain=root_domain,
            ):
                continue
            label = " ".join(anchor.get_text(" ", strip=True).split())
            if canon not in seen_links:
                seen_links.add(canon)
                discovered_links.append(canon)
            if label:
                nav_candidates.append(
                    _NavCandidate(
                        url=canon,
                        title=label[:120],
                        origin=origin,
                        breadcrumb=breadcrumb,
                    )
                )

    for nav_el in soup.find_all(["nav", "header"]):
        aria = str(nav_el.get("aria-label") or "").lower()
        classes = " ".join(str(c).lower() for c in (nav_el.get("class") or []))
        if "breadcrumb" in aria or "breadcrumb" in classes:
            crumb = " > ".join(
                " ".join(a.get_text(" ", strip=True).split())
                for a in nav_el.find_all("a")
                if a.get_text(strip=True)
            )
            _collect_container_links(nav_el, "breadcrumb", breadcrumb=crumb)
        else:
            _collect_container_links(nav_el, "nav")

    for footer_el in soup.find_all("footer"):
        _collect_container_links(footer_el, "footer")

    # Collect remaining body links for subdomains and frontier seeding
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"]).strip()
        if not href or href.startswith("#"):
            continue
        resolved = urljoin(base_url, href)
        try:
            canon = canonicalize_url(resolved)
        except ValueError:
            continue
        host = (urlsplit(canon).hostname or "").lower()
        if host and host != root_domain and registrable_domain(host) == root_domain:
            subdomains.add(host)
        if is_crawler_trap(
            canon,
            allow_patterns=allow_patterns,
            deny_patterns=deny_patterns,
            root_domain=root_domain,
        ):
            continue
        if canon not in seen_links:
            seen_links.add(canon)
            discovered_links.append(canon)

    return nav_candidates, sorted(subdomains), sitemap_hints, discovered_links


def _parse_sitemap_bytes_sync(
    raw_bytes: bytes,
    *,
    root_domain: str,
    allow_patterns: list[str],
    deny_patterns: list[str],
    max_urls: int,
) -> tuple[list[str], list[str]]:
    """Stream-parse XML or gzipped XML sitemap returning (child_sitemap_urls, page_urls)."""
    data = raw_bytes
    if raw_bytes[:2] == b"\x1f\x8b":
        data = gzip.decompress(raw_bytes)

    child_sitemaps: list[str] = []
    page_urls: list[str] = []
    seen_pages: set[str] = set()

    context = etree.iterparse(
        BytesIO(data),
        events=("end",),
        recover=True,
        resolve_entities=False,
        no_network=True,
    )
    for _event, elem in context:
        tag = etree.QName(elem.tag).localname if isinstance(elem.tag, str) else ""
        if tag == "sitemap":
            loc_el = elem.find("{*}loc")
            if loc_el is not None and loc_el.text:
                loc = loc_el.text.strip()
                if registrable_domain(loc) == root_domain:
                    child_sitemaps.append(loc)
            elem.clear()
        elif tag == "url":
            loc_el = elem.find("{*}loc")
            if loc_el is not None and loc_el.text and len(page_urls) < max_urls:
                raw_loc = loc_el.text.strip()
                try:
                    canon = canonicalize_url(raw_loc)
                except ValueError:
                    canon = ""
                if (
                    canon
                    and canon not in seen_pages
                    and not is_crawler_trap(
                        canon,
                        allow_patterns=allow_patterns,
                        deny_patterns=deny_patterns,
                        root_domain=root_domain,
                    )
                ):
                    seen_pages.add(canon)
                    page_urls.append(canon)
            elem.clear()
    return child_sitemaps, page_urls


def _parse_robots_sitemaps(robots_text: str, root_domain: str) -> list[str]:
    sitemaps: list[str] = []
    for line in robots_text.splitlines():
        stripped = line.strip()
        if stripped.lower().startswith("sitemap:"):
            candidate = stripped.split(":", 1)[1].strip()
            if registrable_domain(candidate) == root_domain:
                sitemaps.append(candidate)
    return sitemaps


class SemanticDomainMapper:
    """Maps a bare root domain once into DomainSections + Qdrant embeddings + optional frontier."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        http_client: HttpClientPort,
        embedder: EmbeddingPort,
        vector_store: VectorStorePort,
        ct_adapter: CTSubdomainPort | None = None,
        max_sitemap_urls: int = 2000,
        max_sections: int = 50,
        lease_ttl_ms: int = 120_000,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._http_client = http_client
        self._embedder = embedder
        self._vector_store = vector_store
        self._ct_adapter = ct_adapter
        self._max_sitemap_urls = max_sitemap_urls
        self._max_sections = max_sections
        self._lease_ttl_ms = lease_ttl_ms

    @staticmethod
    def _is_remap_due(domain: Domain, now: datetime) -> bool:
        if domain.mapping_status != MappingStatus.MAPPED:
            return True
        if domain.last_mapped_at is None:
            return True
        return domain.last_mapped_at + timedelta(hours=domain.remap_interval_hours) <= now

    async def _fetch_homepage(self, root_domain: str) -> tuple[str, str, bool]:
        """Try https://{root_domain}/ then https://www.{root_domain}/.

        Returns (final_url, html, succeeded).
        """
        for candidate in (f"https://{root_domain}/", f"https://www.{root_domain}/"):
            try:
                resp = await self._http_client.request("GET", candidate, timeout_sec=15.0)
                if resp.status_code == 200:
                    return resp.url, resp.body.decode("utf-8", errors="replace"), True
            except Exception as exc:  # noqa: BLE001
                logger.warning("domain_homepage_fetch_failed", url=candidate, error=str(exc))
        return f"https://{root_domain}/", "", False

    async def _collect_sitemap_urls(
        self,
        root_domain: str,
        sitemap_hints: list[str],
        *,
        allow_patterns: list[str],
        deny_patterns: list[str],
    ) -> list[str]:
        candidates = list(sitemap_hints)
        try:
            robots_resp = await self._http_client.request(
                "GET", f"https://{root_domain}/robots.txt", timeout_sec=5.0
            )
            if robots_resp.status_code == 200 and robots_resp.body:
                robots_txt = robots_resp.body.decode("utf-8", errors="replace")
                candidates.extend(_parse_robots_sitemaps(robots_txt, root_domain))
        except Exception:  # noqa: BLE001
            pass

        candidates.extend(
            [
                f"https://{root_domain}/sitemap.xml",
                f"https://{root_domain}/sitemap_index.xml",
            ]
        )

        visited: set[str] = set()
        queue_urls = list(dict.fromkeys(candidates))
        collected_pages: list[str] = []
        seen_pages: set[str] = set()
        fetched_sitemaps = 0

        while (
            queue_urls
            and fetched_sitemaps < 10
            and len(collected_pages) < self._max_sitemap_urls
        ):
            sm_url = queue_urls.pop(0)
            if sm_url in visited or registrable_domain(sm_url) != root_domain:
                continue
            visited.add(sm_url)
            fetched_sitemaps += 1
            try:
                resp = await self._http_client.request(
                    "GET", sm_url, timeout_sec=10.0, max_bytes=10_485_760
                )
            except Exception:  # noqa: BLE001
                continue
            if resp.status_code != 200 or not resp.body:
                continue
            try:
                children, pages = await asyncio.to_thread(
                    _parse_sitemap_bytes_sync,
                    resp.body,
                    root_domain=root_domain,
                    allow_patterns=allow_patterns,
                    deny_patterns=deny_patterns,
                    max_urls=self._max_sitemap_urls - len(collected_pages),
                )
            except Exception:  # noqa: BLE001
                continue
            for child in children:
                if child not in visited:
                    queue_urls.append(child)
            for page in pages:
                if page not in seen_pages:
                    seen_pages.add(page)
                    collected_pages.append(page)

        return collected_pages

    def _build_sections(
        self,
        domain: Domain,
        *,
        root_domain: str,
        sitemap_urls: list[str],
        nav_candidates: list[_NavCandidate],
        subdomains: list[str],
        now: datetime,
    ) -> list[DomainSection]:
        nav_by_prefix: dict[tuple[str, str], _NavCandidate] = {}
        for nav in nav_candidates:
            origin, prefix, _parent = _section_prefix_for_url(nav.url)
            nav_by_prefix.setdefault((origin, prefix), nav)

        grouped_pages: dict[tuple[str, str], list[str]] = defaultdict(list)
        for url in sitemap_urls:
            origin, prefix, _parent = _section_prefix_for_url(url)
            grouped_pages[(origin, prefix)].append(url)

        sections_by_parent: dict[str, DomainSection] = {}

        # 1. Sitemap URL-prefix parent sections
        for (origin, prefix), urls in grouped_pages.items():
            parent_url = f"{origin}{prefix}" if prefix != "/" else f"{origin}/"
            try:
                canon_parent = canonicalize_url(parent_url)
            except ValueError:
                continue
            if is_crawler_trap(
                canon_parent,
                allow_patterns=domain.allow_patterns,
                deny_patterns=domain.deny_patterns,
                root_domain=root_domain,
            ):
                continue

            nav_match = nav_by_prefix.get((origin, prefix))
            last_seg = prefix.strip("/").split("/")[-1] if prefix != "/" else root_domain
            section_title = nav_match.title if nav_match else _humanize_slug(last_seg)
            breadcrumb_text = nav_match.breadcrumb if nav_match else ""

            sample_titles: list[str] = []
            for sample_url in urls[:5]:
                segs = [s for s in urlsplit(sample_url).path.split("/") if s]
                sample_titles.append(_humanize_slug(segs[-1]) if segs else section_title)

            category = _infer_category(f"{prefix} {section_title} {' '.join(sample_titles)}")
            summary_parts = [
                f"{section_title} ({prefix})",
                f"category: {category}",
                f"nav: {nav_match.title}" if nav_match else "",
                f"breadcrumb: {breadcrumb_text}" if breadcrumb_text else "",
                f"samples: {', '.join(sample_titles)}" if sample_titles else "",
            ]
            semantic_summary = ". ".join(p for p in summary_parts if p)

            sections_by_parent[canon_parent] = DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url=canon_parent,
                url_prefix=prefix,
                section_title=section_title,
                category=category,
                discovery_origin="sitemap",
                sample_child_titles=sample_titles,
                semantic_summary=semantic_summary,
                activation_state=ActivationState.DORMANT,
                created_at=now,
            )

        # 2. Nav / Footer / Breadcrumb parent sections not already in sitemap groups
        for nav in nav_candidates:
            origin, prefix, parent_url = _section_prefix_for_url(nav.url)
            try:
                canon_parent = canonicalize_url(parent_url)
            except ValueError:
                continue
            if canon_parent in sections_by_parent:
                continue
            if is_crawler_trap(
                canon_parent,
                allow_patterns=domain.allow_patterns,
                deny_patterns=domain.deny_patterns,
                root_domain=root_domain,
            ):
                continue
            category = _infer_category(f"{prefix} {nav.title}")
            summary_parts = [
                f"{nav.title} ({prefix})",
                f"category: {category}",
                f"origin: {nav.origin}",
                f"breadcrumb: {nav.breadcrumb}" if nav.breadcrumb else "",
            ]
            sections_by_parent[canon_parent] = DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url=canon_parent,
                url_prefix=prefix,
                section_title=nav.title,
                category=category,
                discovery_origin=nav.origin,
                sample_child_titles=[nav.title],
                semantic_summary=". ".join(p for p in summary_parts if p),
                activation_state=ActivationState.DORMANT,
                created_at=now,
            )

        # 3. Discovered subdomains (from homepage or CT logs) if not already represented
        represented_hosts = {
            (urlsplit(url).hostname or "").lower() for url in sections_by_parent
        }
        for sub in subdomains:
            if sub in represented_hosts or len(sections_by_parent) >= self._max_sections:
                continue
            sub_url = f"https://{sub}/"
            if is_crawler_trap(
                sub_url,
                allow_patterns=domain.allow_patterns,
                deny_patterns=domain.deny_patterns,
                root_domain=root_domain,
            ):
                continue
            label = _humanize_slug(sub.split(".")[0])
            category = _infer_category(sub)
            sections_by_parent[sub_url] = DomainSection(
                id=uuid4(),
                domain_id=domain.id,
                parent_url=sub_url,
                url_prefix="/",
                section_title=f"{label} ({sub})",
                category=category,
                discovery_origin="ct_subdomain",
                sample_child_titles=[],
                semantic_summary=f"{label} subdomain {sub}. category: {category}",
                activation_state=ActivationState.DORMANT,
                created_at=now,
            )

        return list(sections_by_parent.values())[: self._max_sections]

    async def map_domain_once(self, domain: Domain, *, force: bool = False) -> Domain:
        """Singleflight-map a bare root domain into DomainSections and Qdrant embeddings."""
        root_domain = registrable_domain(domain.root_domain)
        lease = self._queue.make_lease(
            f"lock:domain_map:{root_domain}", ttl_ms=self._lease_ttl_ms
        )
        acquired = await lease.acquire()
        if not acquired:
            return await self._storage.get_domain(domain.id) or domain

        try:
            current = await self._storage.get_domain(domain.id) or domain
            now = datetime.now(UTC)
            if not force and not self._is_remap_due(current, now):
                return current

            mapping_state = current.model_copy(update={"mapping_status": MappingStatus.MAPPING})
            await self._storage.update_domain(mapping_state)

            try:
                ct_subdomains: list[str] = []
                if self._ct_adapter is not None:
                    try:
                        ct_subdomains = await self._ct_adapter.discover_subdomains(root_domain)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(
                            "domain_map_ct_failed", root_domain=root_domain, error=str(exc)
                        )

                homepage_url, homepage_html, homepage_ok = await self._fetch_homepage(root_domain)
                nav_candidates: list[_NavCandidate] = []
                html_subdomains: list[str] = []
                sitemap_hints: list[str] = []
                discovered_links: list[str] = []

                if homepage_html:
                    (
                        nav_candidates,
                        html_subdomains,
                        sitemap_hints,
                        discovered_links,
                    ) = await asyncio.to_thread(
                        _parse_homepage_sync,
                        homepage_html,
                        homepage_url,
                        root_domain=root_domain,
                        allow_patterns=current.allow_patterns,
                        deny_patterns=current.deny_patterns,
                    )

                sitemap_urls = await self._collect_sitemap_urls(
                    root_domain,
                    sitemap_hints,
                    allow_patterns=current.allow_patterns,
                    deny_patterns=current.deny_patterns,
                )

                if not homepage_ok and not sitemap_urls:
                    failed = mapping_state.model_copy(
                        update={"mapping_status": MappingStatus.FAILED}
                    )
                    return await self._storage.update_domain(failed)

                all_subdomains = sorted(
                    {
                        sub
                        for sub in (*ct_subdomains, *html_subdomains)
                        if sub and registrable_domain(sub) == root_domain and sub != root_domain
                    }
                )

                sections = self._build_sections(
                    current,
                    root_domain=root_domain,
                    sitemap_urls=sitemap_urls,
                    nav_candidates=nav_candidates,
                    subdomains=all_subdomains,
                    now=now,
                )

                if sections:
                    saved_sections = await self._storage.upsert_domain_sections(
                        current.id, sections
                    )
                    summaries = [
                        sec.semantic_summary or sec.section_title for sec in saved_sections
                    ]
                    embeddings = await self._embedder.embed_texts(summaries)
                    vector_items = [
                        (
                            sec.id,
                            current.id,
                            emb,
                            {
                                "domain_id": str(current.id),
                                "section_id": str(sec.id),
                                "parent_url": sec.parent_url,
                                "url_prefix": sec.url_prefix,
                                "section_title": sec.section_title,
                                "category": sec.category,
                            },
                        )
                        for sec, emb in zip(saved_sections, embeddings, strict=True)
                    ]
                    await self._vector_store.upsert_domain_section_vectors(vector_items)

                # Seed crawl_frontier_pages for no-sitemap domains or explicit DEEP_CRAWL domains
                if (not sitemap_urls or current.scope == DomainScope.DEEP_CRAWL) and (
                    discovered_links or sitemap_urls
                ):
                    seed_urls: list[str] = []
                    try:
                        canon_home = canonicalize_url(homepage_url)
                        if not is_crawler_trap(
                            canon_home,
                            allow_patterns=current.allow_patterns,
                            deny_patterns=current.deny_patterns,
                            root_domain=root_domain,
                        ):
                            seed_urls.append(canon_home)
                    except ValueError:
                        pass
                    for link in (*discovered_links, *sitemap_urls):
                        if link not in seed_urls:
                            seed_urls.append(link)
                        if len(seed_urls) >= current.max_pages:
                            break

                    frontier_pages = [
                        CrawlFrontierPage(
                            id=uuid4(),
                            domain_id=current.id,
                            canonical_url=url,
                            depth=0 if idx == 0 else 1,
                            discovered_from_url=homepage_url if idx > 0 else None,
                            heat_score=0.5,
                            next_check_at=now,
                            status=FrontierPageStatus.PENDING,
                            created_at=now,
                        )
                        for idx, url in enumerate(seed_urls[: current.max_pages])
                    ]
                    if frontier_pages:
                        await self._storage.enqueue_frontier_pages(frontier_pages)

                completed = mapping_state.model_copy(
                    update={
                        "mapping_status": MappingStatus.MAPPED,
                        "discovered_subdomains": all_subdomains,
                        "last_mapped_at": datetime.now(UTC),
                    }
                )
                return await self._storage.update_domain(completed)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "domain_map_failed",
                    domain_id=str(current.id),
                    root_domain=root_domain,
                    error=str(exc),
                )
                failed = mapping_state.model_copy(update={"mapping_status": MappingStatus.FAILED})
                return await self._storage.update_domain(failed)
        finally:
            await lease.release()
