"""L2 curated public API adapters (Hacker News, GitHub, Reddit, ArXiv, SEC EDGAR)."""

from __future__ import annotations

import time
from collections.abc import Sequence
from typing import Any

from core.models.domain import DetectionLayer, Source, TrackingMode, TrackingModeHint
from core.models.probing import ProbeAttempt, RawItem
from core.ports.http import HttpClientPort
from core.probing.engine import SourceFetchError
from integrations.source_adapters.providers import (
    DEFAULT_PROVIDERS,
    CuratedApiProvider,
    ProviderContext,
    _is_valid_contact_email,
    _parse_iso_dt,
    _safe_canonical,
    _sha256_text,
)


class L2PublicApiAdapter:
    """Adapter for curated high-signal public APIs (HN, GitHub, Reddit, ArXiv, SEC EDGAR)."""

    layer = DetectionLayer.L2_PUBLIC_API

    def __init__(
        self,
        http_client: HttpClientPort,
        *,
        contact_email: str = "alerts@inofra.local",
        max_items: int = 25,
        providers: Sequence[CuratedApiProvider] | None = None,
    ) -> None:
        self._http = http_client
        self._contact_email = contact_email.strip() if contact_email else ""
        self._max_items = max(1, int(max_items))
        self._providers: tuple[CuratedApiProvider, ...] = (
            tuple(providers) if providers is not None else DEFAULT_PROVIDERS
        )
        self._providers_by_name: dict[str, CuratedApiProvider] = {
            provider.name: provider for provider in self._providers
        }

    @property
    def user_agent(self) -> str:
        return f"InofraTracker/1.0 (+mailto:{self._contact_email})"

    def _make_context(self) -> ProviderContext:
        return ProviderContext(
            http=self._http,
            contact_email=self._contact_email,
            max_items=self._max_items,
        )

    def _detect_provider(self, url: str) -> tuple[str, dict[str, Any]] | None:
        for provider in self._providers:
            cfg = provider.detect(url, max_items=self._max_items)
            if cfg is not None:
                return provider.name, cfg
        return None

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

        provider_name, cfg = detected
        provider = self._providers_by_name.get(provider_name)
        if provider is None:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason=f"Unknown provider {provider_name}",
            )

        ctx = self._make_context()
        validation_error = provider.validate_config(ctx)
        if validation_error is not None:
            return ProbeAttempt(
                layer=self.layer,
                succeeded=False,
                latency_ms=0,
                reason=validation_error,
            )

        try:
            items, resp, cfg = await provider.probe_fetch(ctx, cfg)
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
            "provider": provider_name,
            **cfg,
            "tracking_mode": TrackingMode.FEED_DISCOVERY.value,
            "sample_items_count": len(items),
        }
        return ProbeAttempt(
            layer=self.layer,
            succeeded=True,
            latency_ms=elapsed_ms,
            status_code=resp.status_code,
            reason=f"Curated L2 API verified ({provider_name})",
            candidate_config=config,
        )

    async def fetch_items(self, source: Source) -> tuple[list[RawItem], dict[str, Any]]:
        cfg = dict(source.method_config)
        provider_name = cfg.get("provider")
        if not provider_name:
            detected = self._detect_provider(source.canonical_base_url)
            if detected is None:
                raise SourceFetchError(
                    "Source does not match a curated L2 API", parse_failed=True
                )
            provider_name, detected_cfg = detected
            cfg = {**detected_cfg, **cfg}

        provider = self._providers_by_name.get(str(provider_name))
        if provider is None:
            raise SourceFetchError(f"Unknown L2 provider: {provider_name}", parse_failed=True)

        cfg.setdefault("api_url", source.canonical_base_url)
        items, resp = await provider.fetch_items(
            self._make_context(),
            cfg,
            etag=source.etag,
            last_modified=source.last_modified,
        )
        meta: dict[str, Any] = {
            "status_code": resp.status_code,
            "not_modified": resp.not_modified,
            "etag": resp.etag,
            "last_modified": resp.last_modified,
            "headers": resp.headers,
        }
        return items, meta


__all__ = [
    "L2PublicApiAdapter",
    "_is_valid_contact_email",
    "_parse_iso_dt",
    "_safe_canonical",
    "_sha256_text",
]
