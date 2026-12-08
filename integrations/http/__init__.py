"""SSRF-safe HTTP, politeness, and browser adapters."""

from integrations.http.browser import PlaywrightBrowserAdapter
from integrations.http.client import ResponseTooLargeError, SSRFHttpClient
from integrations.http.politeness import DomainPolitenessLimiter
from integrations.http.ssrf import (
    SSRFError,
    async_open_validated_socket,
    async_validate_safe_url,
    open_validated_socket,
    validate_safe_ip,
    validate_safe_url,
)

__all__ = [
    "DomainPolitenessLimiter",
    "PlaywrightBrowserAdapter",
    "ResponseTooLargeError",
    "SSRFError",
    "SSRFHttpClient",
    "async_open_validated_socket",
    "async_validate_safe_url",
    "open_validated_socket",
    "validate_safe_ip",
    "validate_safe_url",
]
