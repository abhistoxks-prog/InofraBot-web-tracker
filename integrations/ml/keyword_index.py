"""Scoped Aho-Corasick keyword & entity index with alphanumeric word-boundary checks."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from uuid import UUID

import ahocorasick

from core.ports.ml import KeywordMatch
from core.ports.queue import QueuePort

ScopeLoader = Callable[[str], Awaitable[dict[UUID, list[str]]]]


def _is_word_char(ch: str) -> bool:
    return ch.isalnum() or ch == "_"


class ScopedKeywordEntityIndex:
    """Partitioned Aho-Corasick index per scope (source:{id}, domain:{id}, pack:{id})."""

    def __init__(
        self,
        *,
        queue: QueuePort | None = None,
        scope_loader: ScopeLoader | None = None,
    ) -> None:
        self._queue = queue
        self._scope_loader = scope_loader
        self._scopes: dict[str, tuple[ahocorasick.Automaton | None, int]] = {}
        self._rebuild_lock = asyncio.Lock()

    async def rebuild_scope(
        self,
        scope_key: str,
        topic_keywords: dict[UUID, list[str]],
        *,
        version: int | None = None,
    ) -> None:
        """Rebuild the Aho-Corasick automaton for a single scope partition."""
        entries_by_term: dict[str, list[tuple[UUID, str]]] = {}
        for topic_id, terms in topic_keywords.items():
            for raw_term in terms:
                cleaned = raw_term.strip()
                if not cleaned:
                    continue
                lowered = cleaned.lower()
                bucket = entries_by_term.setdefault(lowered, [])
                pair = (topic_id, cleaned)
                if pair not in bucket:
                    bucket.append(pair)

        automaton: ahocorasick.Automaton | None = None
        if entries_by_term:
            automaton = ahocorasick.Automaton()
            for term_lower, entries in entries_by_term.items():
                automaton.add_word(term_lower, (term_lower, entries))
            automaton.make_automaton()

        resolved_ver = version
        if resolved_ver is None:
            if self._queue is not None:
                resolved_ver = await self._queue.get_kw_version(scope_key)
            else:
                resolved_ver = 0

        async with self._rebuild_lock:
            self._scopes[scope_key] = (automaton, resolved_ver)

    async def invalidate_scope(self, scope_key: str) -> int:
        """Increment Redis kw_ver, publish invalidation, and drop local cached scope."""
        async with self._rebuild_lock:
            self._scopes.pop(scope_key, None)
        if self._queue is None:
            return 0
        new_ver = await self._queue.incr_kw_version(scope_key)
        await self._queue.publish_kw_invalidation(scope_key)
        return new_ver

    async def _sync_scope_if_stale(self, scope_key: str) -> None:
        if self._queue is None or self._scope_loader is None:
            return
        remote_ver = await self._queue.get_kw_version(scope_key)
        entry = self._scopes.get(scope_key)
        if entry is None or entry[1] < remote_ver:
            topic_keywords = await self._scope_loader(scope_key)
            await self.rebuild_scope(scope_key, topic_keywords, version=remote_ver)

    async def match_scopes(self, scope_keys: list[str], text: str) -> list[KeywordMatch]:
        """Match keywords across scope partitions enforcing alphanumeric word boundaries."""
        if not text or not scope_keys:
            return []

        text_lower = text.lower()
        text_len = len(text_lower)
        matched_by_topic: dict[UUID, list[str]] = {}

        for scope_key in dict.fromkeys(scope_keys):
            await self._sync_scope_if_stale(scope_key)
            entry = self._scopes.get(scope_key)
            if entry is None or entry[0] is None:
                continue
            automaton = entry[0]
            for end_idx, (term_lower, topic_entries) in automaton.iter(text_lower):
                start_idx = end_idx - len(term_lower) + 1
                if start_idx > 0 and _is_word_char(term_lower[0]) and _is_word_char(
                    text_lower[start_idx - 1]
                ):
                    continue
                if (
                    end_idx + 1 < text_len
                    and _is_word_char(term_lower[-1])
                    and _is_word_char(text_lower[end_idx + 1])
                ):
                    continue
                for topic_id, original_term in topic_entries:
                    terms = matched_by_topic.setdefault(topic_id, [])
                    if original_term not in terms:
                        terms.append(original_term)

        return [
            KeywordMatch(topic_id=topic_id, matched_terms=terms)
            for topic_id, terms in matched_by_topic.items()
        ]

    async def run_invalidation_listener(self) -> None:
        """Listen to Redis inofra:kw_invalidations Pub/Sub and refresh/evict stale scopes."""
        if self._queue is None:
            return
        async for scope_key in self._queue.subscribe_kw_invalidations():
            if self._scope_loader is not None:
                remote_ver = await self._queue.get_kw_version(scope_key)
                topic_keywords = await self._scope_loader(scope_key)
                await self.rebuild_scope(scope_key, topic_keywords, version=remote_ver)
            else:
                async with self._rebuild_lock:
                    self._scopes.pop(scope_key, None)
