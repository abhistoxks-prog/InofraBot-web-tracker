"""Non-destructive deterministic Manager Auditor and Daily Digest generator.

Guardrails (enforced by design):
- NEVER deletes Postgres rows (topics, sources, domains, events).
- NEVER purges Redis Streams queues.
- NEVER creates or mutates ambiguous topics/sources.
- Only allowed automatic action is cooldown-gated `REPROBE_SOURCE` for degraded sources.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4

from core.models.domain import InofraModel, SourceStatus, TopicStatus
from core.models.events import ProbeJobEvent
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort

IncidentSeverity = Literal["INFO", "WARN", "CRITICAL"]

WORKER_ROLES: tuple[str, ...] = ("probe", "poller", "matcher", "stream", "delivery")
MONITORED_STREAMS: tuple[str, ...] = (
    "inofra:probe_jobs",
    "inofra:raw_sightings",
    "inofra:scrape_triggers",
    "inofra:match_events",
)
MANAGER_STATUS_CACHE_KEY = "inofra:manager:status"
_REPROBE_COOLDOWN_PREFIX = "inofra:manager:reprobe_cd:"
_PROBE_JOBS_STREAM = "inofra:probe_jobs"


class ManagerIncident(InofraModel):
    id: str
    severity: IncidentSeverity
    category: str
    title: str
    detail: str
    suggested_solution: str
    auto_action_taken: str | None = None
    detected_at: datetime


class ManagerAuditSnapshot(InofraModel):
    audited_at: datetime
    healthy: bool
    workers_alive: int
    workers_total: int
    queue_depths: dict[str, int]
    dlq_depths: dict[str, int]
    incidents: list[ManagerIncident]
    auto_actions: list[str]


class DailyDigestReport(InofraModel):
    generated_at: datetime
    window_hours: int = 24
    active_topics: int
    total_sources: int
    healthy_sources: int
    degraded_sources: int
    detections_last_24h: int
    open_incidents: int
    summary: str
    incidents: list[ManagerIncident]


class SystemAuditor:
    """Deterministic zero-quota supervisor auditing workers, queues, DLQs, and sources."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        reprobe_cooldown_sec: int = 1800,
        backlog_warn_threshold: int = 100,
        degraded_failure_threshold: int = 3,
    ) -> None:
        self._storage = storage
        self._queue = queue
        self._reprobe_cooldown_sec = max(60, reprobe_cooldown_sec)
        self._backlog_warn_threshold = max(10, backlog_warn_threshold)
        self._degraded_failure_threshold = max(1, degraded_failure_threshold)

    async def run_audit(
        self,
        *,
        auto_heal: bool = True,
        now: datetime | None = None,
    ) -> ManagerAuditSnapshot:
        """Audit workers, queues, DLQs, and sources without any destructive mutations."""
        ref_now = now or datetime.now(UTC)
        incidents: list[ManagerIncident] = []
        auto_actions: list[str] = []

        # 1. Worker heartbeats
        alive_roles: list[str] = []
        dead_roles: list[str] = []
        for role in WORKER_ROLES:
            raw = await self._queue.cache_get(f"inofra:worker:heartbeat:{role}")
            if raw is not None:
                alive_roles.append(role)
            else:
                dead_roles.append(role)

        if dead_roles:
            incidents.append(
                ManagerIncident(
                    id=f"workers-offline-{'-'.join(dead_roles)}",
                    severity="CRITICAL",
                    category="worker_offline",
                    title=f"{len(dead_roles)} worker(s) offline: {', '.join(dead_roles)}",
                    detail=(
                        "Missing Redis heartbeat for worker role(s): "
                        f"{', '.join(dead_roles)}."
                    ),
                    suggested_solution=(
                        "Restart the backend stack (`./start-backend.ps1 -WithWeb` or "
                        "`docker compose --profile full up -d`) and check `.cache/logs/*.err.log`."
                    ),
                    detected_at=ref_now,
                )
            )

        # 2. Queue depths & DLQs (read-only; NEVER auto-purges)
        queue_depths: dict[str, int] = {}
        dlq_depths: dict[str, int] = {}
        for stream in MONITORED_STREAMS:
            depth = await self._queue.stream_length(stream)
            queue_depths[stream] = depth
            if depth >= self._backlog_warn_threshold:
                incidents.append(
                    ManagerIncident(
                        id=f"backlog-{stream}",
                        severity="WARN",
                        category="queue_backlog",
                        title=f"Queue backlog in {stream} ({depth} messages)",
                        detail=(
                            f"{stream} has {depth} messages "
                            f"(threshold: {self._backlog_warn_threshold})."
                        ),
                        suggested_solution=(
                            "Open the Queue monitor in the top header to inspect stale jobs "
                            "or scale the matching worker."
                        ),
                        detected_at=ref_now,
                    )
                )

            dlq_msgs = await self._queue.list_dlq(stream, count=50)
            dlq_depths[stream] = len(dlq_msgs)
            if dlq_msgs:
                incidents.append(
                    ManagerIncident(
                        id=f"dlq-{stream}",
                        severity="WARN",
                        category="dlq_non_empty",
                        title=f"{len(dlq_msgs)} dead-lettered job(s) in {stream}.dlq",
                        detail=f"Failed messages moved to {stream}.dlq after max retries.",
                        suggested_solution=(
                            "Inspect the error payload in Health & DLQ and "
                            "click Replay once resolved."
                        ),
                        detected_at=ref_now,
                    )
                )

        # 3. Source health audit (safe cooldown-gated REPROBE only; NEVER deletes)
        sources = await self._storage.list_sources_for_tenant(uuid4(), is_admin=True)
        for src in sources:
            if (
                src.status == SourceStatus.DEGRADED
                and src.consecutive_failures >= self._degraded_failure_threshold
            ):
                action_note: str | None = None
                if auto_heal:
                    cd_key = f"{_REPROBE_COOLDOWN_PREFIX}{src.id}"
                    already_reprobed = await self._queue.cache_get(cd_key)
                    if already_reprobed is None:
                        job = ProbeJobEvent(
                            job_id=uuid4(),
                            job_type="REPROBE_SOURCE",
                            source_id=src.id,
                            domain_id=src.domain_id,
                            target_url=src.canonical_base_url,
                            tracking_mode_hint=src.tracking_mode_hint,
                            created_at=ref_now,
                        )
                        await self._queue.publish(
                            _PROBE_JOBS_STREAM, job.model_dump(mode="json")
                        )
                        await self._queue.cache_set(
                            cd_key, "1", ttl_sec=self._reprobe_cooldown_sec
                        )
                        action_note = (
                            f"Queued safe REPROBE_SOURCE for {src.domain} to try fallback layers."
                        )
                        auto_actions.append(action_note)

                incidents.append(
                    ManagerIncident(
                        id=f"source-degraded-{src.id}",
                        severity="WARN",
                        category="source_degraded",
                        title=(
                            f"Degraded source: {src.domain} "
                            f"({src.consecutive_failures} failures)"
                        ),
                        detail=(
                            f"{src.canonical_base_url} failed "
                            f"{src.consecutive_failures} consecutive "
                            f"polls on {src.active_method.value}."
                        ),
                        suggested_solution=(
                            "Let the automatic fallback re-probe run, or inspect the URL in "
                            "Domain Map / Health & DLQ if the site changed structure."
                        ),
                        auto_action_taken=action_note,
                        detected_at=ref_now,
                    )
                )

        snapshot = ManagerAuditSnapshot(
            audited_at=ref_now,
            healthy=len(incidents) == 0,
            workers_alive=len(alive_roles),
            workers_total=len(WORKER_ROLES),
            queue_depths=queue_depths,
            dlq_depths=dlq_depths,
            incidents=incidents,
            auto_actions=auto_actions,
        )
        await self._queue.cache_set(
            MANAGER_STATUS_CACHE_KEY,
            snapshot.model_dump_json(),
            ttl_sec=120,
        )
        return snapshot

    async def build_daily_report(
        self,
        *,
        tenant_id: UUID,
        now: datetime | None = None,
    ) -> DailyDigestReport:
        """Build a 24h Daily Digest summarizing trackings, detections, and open incidents."""
        ref_now = now or datetime.now(UTC)
        cutoff = ref_now - timedelta(hours=24)

        topics = await self._storage.list_topics(tenant_id)
        active_topics = sum(1 for t in topics if t.status == TopicStatus.ACTIVE)

        sources = await self._storage.list_sources_for_tenant(tenant_id, is_admin=True)
        healthy_sources = sum(1 for s in sources if s.status == SourceStatus.HEALTHY)
        degraded_sources = sum(1 for s in sources if s.status == SourceStatus.DEGRADED)

        events = await self._storage.list_events(tenant_id, limit=200, offset=0)
        detections_24h = sum(
            1
            for ev in events
            if (ev.created_at if ev.created_at.tzinfo else ev.created_at.replace(tzinfo=UTC))
            >= cutoff
        )

        audit = await self.run_audit(auto_heal=False, now=ref_now)
        status_word = (
            "all systems healthy"
            if audit.healthy
            else f"{len(audit.incidents)} open incident(s)"
        )
        summary = (
            f"Daily Digest: {active_topics} active topic(s), {len(sources)} source(s) "
            f"({healthy_sources} healthy, {degraded_sources} degraded), "
            f"{detections_24h} detection(s) in the last 24h; {status_word}."
        )
        return DailyDigestReport(
            generated_at=ref_now,
            window_hours=24,
            active_topics=active_topics,
            total_sources=len(sources),
            healthy_sources=healthy_sources,
            degraded_sources=degraded_sources,
            detections_last_24h=detections_24h,
            open_incidents=len(audit.incidents),
            summary=summary,
            incidents=audit.incidents,
        )
