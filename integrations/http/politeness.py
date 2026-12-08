"""RFC 9309 robots.txt and per-domain politeness limiter."""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit

from core.models.domain import RobotsPolicy
from core.normalization.url import registrable_domain
from core.ports.http import HttpClientPort
from core.ports.politeness import PolitenessDecision, PolitenessStorePort


@dataclass(frozen=True)
class _RobotsRule:
    allow: bool
    pattern: str
    regex: re.Pattern[str]


@dataclass(frozen=True)
class _ParsedRobots:
    rules: tuple[_RobotsRule, ...]
    crawl_delay: float | None = None


def _compile_robots_pattern(pattern: str) -> re.Pattern[str]:
    """Compile RFC 9309 path pattern supporting `*` and trailing `$`."""
    anchored_end = pattern.endswith("$")
    core = pattern[:-1] if anchored_end else pattern
    parts = [re.escape(part) for part in core.split("*")]
    regex_str = "^" + ".*".join(parts) + ("$" if anchored_end else "")
    return re.compile(regex_str)


def _agent_product_token(user_agent: str) -> str:
    # e.g. "InofraTracker/1.0 (+mailto:...)" -> "inofratracker"
    token = user_agent.strip().split("/", 1)[0].split(" ", 1)[0].lower()
    return token or "inofratracker"


def _parse_robots_txt(body: str, user_agent: str) -> _ParsedRobots:
    """Parse RFC 9309 groups with specific-agent priority and longest-match precedence."""
    product = _agent_product_token(user_agent)

    groups: list[tuple[list[str], list[_RobotsRule], float | None]] = []
    current_agents: list[str] = []
    current_rules: list[_RobotsRule] = []
    current_delay: float | None = None
    in_rules_section = False

    def _flush_group() -> None:
        nonlocal current_agents, current_rules, current_delay, in_rules_section
        if current_agents:
            groups.append((current_agents, current_rules, current_delay))
        current_agents = []
        current_rules = []
        current_delay = None
        in_rules_section = False

    for raw_line in body.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line or ":" not in line:
            continue
        field, _, value = line.partition(":")
        key = field.strip().lower()
        val = value.strip()

        if key == "user-agent":
            if in_rules_section:
                _flush_group()
            if val:
                current_agents.append(val.lower())
        elif key in {"allow", "disallow"}:
            if not current_agents:
                continue
            in_rules_section = True
            if key == "disallow" and val == "":
                # RFC 9309: empty Disallow means allow all
                continue
            pattern = val if val.startswith("/") else f"/{val}"
            current_rules.append(
                _RobotsRule(
                    allow=(key == "allow"),
                    pattern=pattern,
                    regex=_compile_robots_pattern(pattern),
                )
            )
        elif key == "crawl-delay":
            if not current_agents:
                continue
            in_rules_section = True
            try:
                delay_val = float(val)
                if delay_val > 0:
                    current_delay = min(delay_val, 300.0)
            except ValueError:
                continue

    _flush_group()

    specific_rules: list[_RobotsRule] = []
    specific_delay: float | None = None
    wildcard_rules: list[_RobotsRule] = []
    wildcard_delay: float | None = None

    for agents, rules, delay in groups:
        is_specific = any(
            agent != "*" and (agent == product or product.startswith(agent))
            for agent in agents
        )
        if is_specific:
            specific_rules.extend(rules)
            if delay is not None:
                specific_delay = delay if specific_delay is None else max(specific_delay, delay)
        elif "*" in agents:
            wildcard_rules.extend(rules)
            if delay is not None:
                wildcard_delay = delay if wildcard_delay is None else max(wildcard_delay, delay)

    if specific_rules or specific_delay is not None:
        return _ParsedRobots(rules=tuple(specific_rules), crawl_delay=specific_delay)
    return _ParsedRobots(rules=tuple(wildcard_rules), crawl_delay=wildcard_delay)


def _is_path_allowed(parsed: _ParsedRobots, path_and_query: str) -> bool:
    best_len = -1
    best_allow = True
    for rule in parsed.rules:
        if rule.regex.match(path_and_query):
            plen = len(rule.pattern)
            if plen > best_len or (plen == best_len and rule.allow):
                best_len = plen
                best_allow = rule.allow
    return best_allow


def _parse_retry_after_seconds(headers: dict[str, str], default_sec: int = 60) -> int:
    raw = None
    for k, v in headers.items():
        if k.lower() == "retry-after":
            raw = v.strip()
            break
    if not raw:
        return default_sec

    try:
        return max(1, int(float(raw)))
    except ValueError:
        pass

    try:
        target_dt = parsedate_to_datetime(raw)
        if target_dt.tzinfo is None:
            target_dt = target_dt.replace(tzinfo=UTC)
        delta = math.ceil((target_dt - datetime.now(UTC)).total_seconds())
        return max(1, delta)
    except (TypeError, ValueError):
        return default_sec


class DomainPolitenessLimiter:
    """RFC 9309 robots.txt + Redis-backed concurrency, RPM, Crawl-delay, and Retry-After."""

    def __init__(
        self,
        *,
        store: PolitenessStorePort,
        http_client: HttpClientPort,
        user_agent: str = "InofraTracker/1.0 (+mailto:alerts@inofra.local)",
        robots_cache_ttl_sec: int = 86_400,
        robots_error_ttl_sec: int = 60,
    ) -> None:
        self._store = store
        self._http_client = http_client
        self._user_agent = user_agent
        self._robots_cache_ttl_sec = robots_cache_ttl_sec
        self._robots_error_ttl_sec = robots_error_ttl_sec

    async def _fetch_and_cache_robots_policy(self, url: str, origin_key: str) -> dict[str, object]:
        cached_raw = await self._store.get_robots_cache(origin_key)
        if cached_raw is not None:
            try:
                loaded = json.loads(cached_raw)
                if isinstance(loaded, dict) and "mode" in loaded:
                    return loaded
            except ValueError:
                pass

        parts = urlsplit(url)
        robots_url = f"{parts.scheme}://{parts.netloc}/robots.txt"

        payload: dict[str, object]
        ttl = self._robots_cache_ttl_sec
        try:
            resp = await self._http_client.request(
                "GET",
                robots_url,
                max_bytes=524_288,
                timeout_sec=10.0,
            )
            if 200 <= resp.status_code < 300:
                body = resp.body.decode("utf-8", errors="replace")
                payload = {"mode": "rules", "body": body}
            elif resp.status_code in {404, 410}:
                payload = {"mode": "allow_all"}
            elif resp.status_code in {401, 403}:
                payload = {"mode": "disallow_all"}
            elif 500 <= resp.status_code < 600:
                retry_sec = _parse_retry_after_seconds(resp.headers, default_sec=60)
                payload = {"mode": "defer", "retry_after_sec": retry_sec}
                ttl = min(self._robots_error_ttl_sec, retry_sec)
            else:
                payload = {"mode": "allow_all"}
        except Exception:
            payload = {"mode": "defer", "retry_after_sec": 60}
            ttl = self._robots_error_ttl_sec

        await self._store.set_robots_cache(origin_key, json.dumps(payload), ttl_sec=ttl)
        return payload

    async def check_and_acquire(
        self,
        url: str,
        *,
        rpm: int = 30,
        robots_policy: RobotsPolicy = RobotsPolicy.RESPECT,
        max_concurrency: int = 2,
    ) -> tuple[PolitenessDecision, str | None]:
        domain = registrable_domain(url)
        parts = urlsplit(url)
        origin_key = (parts.netloc or domain).lower()
        path_and_query = parts.path or "/"
        if parts.query:
            path_and_query = f"{path_and_query}?{parts.query}"

        now = datetime.now(UTC)
        backoff_until = await self._store.get_backoff_until(domain)
        if backoff_until is not None and backoff_until > now:
            retry_sec = max(1, math.ceil((backoff_until - now).total_seconds()))
            return (
                PolitenessDecision(allowed=False, reason="backoff", retry_after_sec=retry_sec),
                None,
            )

        crawl_delay: float | None = None
        policy = await self._fetch_and_cache_robots_policy(url, origin_key)
        mode = str(policy.get("mode", "allow_all"))

        if mode == "defer":
            if robots_policy != RobotsPolicy.ADMIN_ALLOW_OVERRIDE:
                retry_sec = int(policy.get("retry_after_sec", 60))
                return (
                    PolitenessDecision(
                        allowed=False,
                        reason="robots_unavailable",
                        retry_after_sec=max(1, retry_sec),
                    ),
                    None,
                )
        elif mode == "disallow_all":
            if robots_policy != RobotsPolicy.ADMIN_ALLOW_OVERRIDE:
                return (
                    PolitenessDecision(allowed=False, reason="robots_disallow", retry_after_sec=0),
                    None,
                )
        elif mode == "rules":
            parsed = _parse_robots_txt(str(policy.get("body", "")), self._user_agent)
            crawl_delay = parsed.crawl_delay
            if robots_policy != RobotsPolicy.ADMIN_ALLOW_OVERRIDE and not _is_path_allowed(
                parsed, path_and_query
            ):
                return (
                    PolitenessDecision(allowed=False, reason="robots_disallow", retry_after_sec=0),
                    None,
                )

        effective_rpm = rpm
        if crawl_delay is not None and crawl_delay > 0:
            effective_rpm = min(rpm, max(1, int(60 // crawl_delay)))

        ok, retry_after = await self._store.consume_rate_token(domain, rpm=effective_rpm)
        if not ok:
            return (
                PolitenessDecision(
                    allowed=False,
                    reason="rate_limit",
                    retry_after_sec=max(1, retry_after or 60),
                ),
                None,
            )

        token = await self._store.acquire_domain_slot(
            domain, max_concurrency=max_concurrency, ttl_sec=30
        )
        if token is None:
            return (
                PolitenessDecision(allowed=False, reason="concurrency_limit", retry_after_sec=2),
                None,
            )

        if crawl_delay is not None and crawl_delay > 0:
            await self._store.set_backoff_until(
                domain, datetime.now(UTC) + timedelta(seconds=crawl_delay)
            )

        return PolitenessDecision(allowed=True), token

    async def release(self, url: str, slot_token: str | None) -> None:
        if slot_token is not None:
            await self._store.release_domain_slot(registrable_domain(url), slot_token)

    async def record_response(
        self, url: str, status_code: int, headers: dict[str, str]
    ) -> int:
        if status_code == 429 or 500 <= status_code < 600:
            retry_sec = _parse_retry_after_seconds(headers, default_sec=60)
            await self._store.set_backoff_until(
                registrable_domain(url),
                datetime.now(UTC) + timedelta(seconds=retry_sec),
            )
            return retry_sec
        return 0
