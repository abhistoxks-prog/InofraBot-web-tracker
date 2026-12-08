"""Normalization, deduplication, and Smart Peek primitives."""

from core.normalization.url import canonicalize_url, registrable_domain

__all__ = ["canonicalize_url", "registrable_domain"]
