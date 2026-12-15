"""SSRF-guarded Playwright Chromium browser adapter implementing BrowserPort."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any

from playwright.async_api import (
    Browser,
    Playwright,
    Response,
    Route,
    async_playwright,
)
from playwright.async_api import (
    TimeoutError as PlaywrightTimeoutError,
)

from core.ports.http import SniffedApiEndpoint
from integrations.http.ssrf import ResolverFn, SSRFError, async_validate_safe_url

_DEFAULT_USER_AGENT = "WebTracker/1.0 (+mailto:alerts@example.com)"
_MAX_SNIFF_BODY_BYTES = 65_536
_HEAVY_RESOURCE_TYPES: frozenset[str] = frozenset({"image", "media", "font"})
_REPO_PLAYWRIGHT_CACHE = Path(__file__).resolve().parents[2] / ".cache" / "playwright"


def _ensure_local_playwright_cache() -> None:
    """Point Playwright to the repo-local `.cache/playwright` if env var is unset."""
    if not os.environ.get("PLAYWRIGHT_BROWSERS_PATH") and _REPO_PLAYWRIGHT_CACHE.is_dir():
        os.environ["PLAYWRIGHT_BROWSERS_PATH"] = str(_REPO_PLAYWRIGHT_CACHE)


class PlaywrightBrowserAdapter:
    """Headless Chromium adapter with SSRF route guards, concurrency cap, and memory recycling."""

    def __init__(
        self,
        *,
        resolver: ResolverFn | None = None,
        user_agent: str = _DEFAULT_USER_AGENT,
        launch_args: tuple[str, ...] = ("--disable-dev-shm-usage", "--disable-gpu"),
        max_concurrent_pages: int = 4,
        max_pages_before_recycle: int = 100,
        block_heavy_assets: bool = True,
    ) -> None:
        self._resolver = resolver
        self._user_agent = user_agent
        self.launch_args: tuple[str, ...] = (
            launch_args
            if "--disable-dev-shm-usage" in launch_args
            else ("--disable-dev-shm-usage", *launch_args)
        )
        self._max_concurrent_pages = max(1, int(max_concurrent_pages))
        self._max_pages_before_recycle = max(1, int(max_pages_before_recycle))
        self._block_heavy_assets = bool(block_heavy_assets)
        self._page_semaphore = asyncio.Semaphore(self._max_concurrent_pages)
        self._lock = asyncio.Lock()
        self._playwright: Playwright | None = None
        self._browser: Browser | None = None
        self._pages_rendered: int = 0
        self._active_pages: int = 0

    @property
    def pages_rendered(self) -> int:
        return self._pages_rendered

    async def __aenter__(self) -> PlaywrightBrowserAdapter:
        await self._ensure_browser()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.aclose()

    async def _ensure_browser(self) -> Browser:
        async with self._lock:
            if self._browser is not None and self._browser.is_connected():
                return self._browser
            _ensure_local_playwright_cache()
            if self._playwright is None:
                self._playwright = await async_playwright().start()
            self._browser = await self._playwright.chromium.launch(
                headless=True,
                args=list(self.launch_args),
            )
            self._pages_rendered = 0
            return self._browser

    async def _maybe_recycle_browser(self) -> None:
        """Close the shared Chromium process after N renders once no pages are active."""
        async with self._lock:
            if (
                self._browser is not None
                and self._active_pages == 0
                and self._pages_rendered >= self._max_pages_before_recycle
            ):
                await self._browser.close()
                self._browser = None
                self._pages_rendered = 0

    async def aclose(self) -> None:
        async with self._lock:
            if self._browser is not None:
                await self._browser.close()
                self._browser = None
            if self._playwright is not None:
                await self._playwright.stop()
                self._playwright = None
            self._pages_rendered = 0

    async def ssrf_route_guard(self, route: Route) -> None:
        """Intercept every browser request and abort non-HTTP or private/metadata URLs."""
        req_url = route.request.url
        if req_url == "about:blank":
            await route.fallback()
            return
        try:
            await async_validate_safe_url(
                req_url,
                allowed_schemes=("http", "https"),
                resolver=self._resolver,
            )
        except SSRFError:
            await route.abort("accessdenied")
            return
        await route.fallback()

    async def _render_route_guard(self, route: Route) -> None:
        """SSRF guard + optional heavy asset blocking (images/media/fonts) for fast HTML renders."""
        if (
            self._block_heavy_assets
            and route.request.resource_type in _HEAVY_RESOURCE_TYPES
        ):
            await route.abort("blockedbyclient")
            return
        await self.ssrf_route_guard(route)

    async def render_html(self, url: str, *, timeout_sec: float = 20.0) -> str:
        await async_validate_safe_url(
            url, allowed_schemes=("http", "https"), resolver=self._resolver
        )
        async with self._page_semaphore:
            browser = await self._ensure_browser()
            self._active_pages += 1
            context = await browser.new_context(user_agent=self._user_agent)
            try:
                page = await context.new_page()
                await page.route("**/*", self._render_route_guard)
                if hasattr(page, "route_web_socket"):
                    await page.route_web_socket("**/*", lambda ws: ws.close())
                timeout_ms = max(1000, int(timeout_sec * 1000))
                await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
                try:
                    await page.wait_for_load_state(
                        "networkidle", timeout=min(5000, timeout_ms)
                    )
                except PlaywrightTimeoutError:
                    pass
                return await page.content()
            finally:
                await context.close()
                self._active_pages = max(0, self._active_pages - 1)
                self._pages_rendered += 1
                await self._maybe_recycle_browser()

    async def sniff_json_apis(
        self, url: str, *, timeout_sec: float = 20.0
    ) -> list[SniffedApiEndpoint]:
        await async_validate_safe_url(
            url, allowed_schemes=("http", "https"), resolver=self._resolver
        )
        async with self._page_semaphore:
            browser = await self._ensure_browser()
            self._active_pages += 1
            context = await browser.new_context(user_agent=self._user_agent)
            captured: list[SniffedApiEndpoint] = []
            pending_tasks: list[asyncio.Task[None]] = []

            async def _capture_response(response: Response) -> None:
                try:
                    content_type = (response.headers.get("content-type") or "").lower()
                    resource_type = response.request.resource_type
                    is_json = "json" in content_type or "graphql" in content_type
                    if not is_json and resource_type not in {"xhr", "fetch"}:
                        return
                    if not is_json:
                        return

                    body = await response.body()
                    captured.append(
                        SniffedApiEndpoint(
                            url=response.url,
                            method=response.request.method.upper(),
                            request_headers=dict(response.request.headers),
                            post_data=response.request.post_data,
                            status_code=response.status,
                            content_type=content_type,
                            sample_body=body[:_MAX_SNIFF_BODY_BYTES],
                        )
                    )
                except Exception:
                    return

            def _on_response(response: Response) -> None:
                pending_tasks.append(asyncio.create_task(_capture_response(response)))

            try:
                page = await context.new_page()
                await page.route("**/*", self.ssrf_route_guard)
                if hasattr(page, "route_web_socket"):
                    await page.route_web_socket("**/*", lambda ws: ws.close())
                page.on("response", _on_response)
                timeout_ms = max(1000, int(timeout_sec * 1000))
                await page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)
                try:
                    await page.wait_for_load_state(
                        "networkidle", timeout=min(5000, timeout_ms)
                    )
                except PlaywrightTimeoutError:
                    pass
                if pending_tasks:
                    await asyncio.gather(*pending_tasks, return_exceptions=True)
                return captured
            finally:
                await context.close()
                self._active_pages = max(0, self._active_pages - 1)
                self._pages_rendered += 1
                await self._maybe_recycle_browser()
