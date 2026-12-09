# Manager Agent & Unified Tracking Queue Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a deterministic, non-destructive **Manager Agent** (`TrackingPlanner` + `SystemAuditor` + unified `POST /v1/track` & `/v1/manager/*` API + Manager Incidents/Daily Digest UI) that routes tracking requests automatically, audits workers/queues/sources at zero LLM quota cost, and notifies the user of every incident and daily summary without ever deleting DB data or purging queues.

**Architecture:** Pure domain logic lives in `core/manager/` (`planner.py` and `auditor.py`) speaking only to `core/ports/`. FastAPI exposes `POST /v1/track`, `GET /v1/manager/status`, `POST /v1/manager/audit`, and `GET /v1/manager/report` in `api/routes/manager.py`, while `workers/manager_worker.py` runs periodic 30s audits and caches live incidents + daily reports in Redis. The React `AutoTrackHome` workspace calls `POST /v1/track` in a single request and surfaces live Manager Incidents and the Daily Digest right on the main page.

**Tech Stack:** Python 3.11+, FastAPI, Pydantic v2, Redis Streams, Postgres 16, React 19, TanStack Query, Radix UI, Vitest, Pytest.

**Spec:** [2026-12-09-manager-agent-design.md](file:///d:/web-tracker/docs/superpowers/specs/2026-12-09-manager-agent-design.md)

## Global Constraints
- Strictly non-destructive guardrails: Manager NEVER deletes Postgres rows (`topics`, `sources`, `domains`, `events`) and NEVER purges Redis queues (`XTRIM 0`).
- Zero LLM calls for routing, routine supervision, or daily reporting (scales to millions of subjects at zero quota burn).
- `core/manager/` must have zero imports from `integrations/`, `api/`, or `workers/`.
- Strict TDD: every task starts with a failing test (`RED`), verifies failure, implements minimal code (`GREEN`), and runs full suite verification.

## Review Focus
- **Aggregator root URLs** (e.g. `news.ycombinator.com`, `reddit.com`, `arxiv.org`, `github.com`): must resolve to `DIRECT_URL` even without a path so the L2 curated API runs instead of unnecessary domain mapping.
- **Ambiguous / invalid target inputs** (empty string, `javascript:alert(1)`, `localhost`, private IP): must fail closed with a clear validation error without creating any topic or source.
- **Guardrail enforcement under failure** (dead workers, 500 queued jobs, DLQ spikes, 10 degraded sources): Manager must record incidents and at most enqueue cooldown-gated `REPROBE_SOURCE`, with **zero** calls to `delete_source`, `delete_topic`, or `purge_stream`.
- **Re-probe cooldown**: Manager must not flood `inofra:probe_jobs` with repeated re-probes for the same degraded source on consecutive 30s audit ticks.
- **Non-admin tenant isolation**: `GET /v1/manager/status` and `GET /v1/manager/report` require admin auth (`AdminDep`); `POST /v1/track` scopes topics/subscriptions strictly to `auth.tenant_id`.

---

### Task 1: Deterministic `TrackingPlanner` (`core/manager/planner.py`)

**Files:**
- Create: `core/manager/__init__.py`
- Create: `core/manager/planner.py`
- Test: `tests/core/test_manager_agent.py`

**Interfaces:**
- Produces:
  - `TrackingStrategy = Literal["DIRECT_URL", "DOMAIN_MAP"]`
  - `TrackingPlan(InofraModel)`: `strategy: TrackingStrategy`, `normalized_target: str`, `root_domain: str`, `reason: str`, `derived_name: str`
  - `plan_tracking(prompt: str, target: str, *, mode_override: Literal["AUTO", "DIRECT_URL", "DOMAIN_MAP"] = "AUTO", custom_name: str | None = None) -> TrackingPlan`

- [ ] **Step 1: Write failing tests for `plan_tracking` in `tests/core/test_manager_agent.py`**
  - Aggregator bare domain (`news.ycombinator.com`, `github.com/openai/openai-python`) → `DIRECT_URL`
  - Specific path or feed URL (`https://openai.com/news/rss.xml`, `https://blog.google/technology/ai/`) → `DIRECT_URL`
  - Bare company root domain (`openai.com`, `https://tsmc.com/`) → `DOMAIN_MAP`
  - Explicit `mode_override="DIRECT_URL"` on `openai.com` → `DIRECT_URL`
  - Invalid / non-http scheme (`javascript:alert(1)`, empty prompt/target) → raises `ValueError`
- [ ] **Step 2: Run `uv run pytest tests/core/test_manager_agent.py -v` and verify RED**
- [ ] **Step 3: Implement `core/manager/planner.py` and `core/manager/__init__.py`**
- [ ] **Step 4: Run `uv run pytest tests/core/test_manager_agent.py -v` and verify GREEN**

---

### Task 2: Non-Destructive `SystemAuditor` & Daily Digest (`core/manager/auditor.py`)

**Files:**
- Create: `core/manager/auditor.py`
- Modify: `core/manager/__init__.py`
- Test: `tests/core/test_manager_agent.py`

**Interfaces:**
- Consumes: `StoragePort`, `QueuePort`
- Produces:
  - `IncidentSeverity = Literal["INFO", "WARN", "CRITICAL"]`
  - `ManagerIncident(InofraModel)`: `id: str`, `severity: IncidentSeverity`, `category: str`, `title: str`, `detail: str`, `suggested_solution: str`, `auto_action_taken: str | None = None`, `detected_at: datetime`
  - `ManagerAuditSnapshot(InofraModel)`: `audited_at: datetime`, `healthy: bool`, `workers_alive: int`, `workers_total: int`, `queue_depths: dict[str, int]`, `dlq_depths: dict[str, int]`, `incidents: list[ManagerIncident]`, `auto_actions: list[str]`
  - `DailyDigestReport(InofraModel)`: `generated_at: datetime`, `window_hours: int`, `active_topics: int`, `total_sources: int`, `healthy_sources: int`, `degraded_sources: int`, `detections_last_24h: int`, `open_incidents: int`, `summary: str`, `incidents: list[ManagerIncident]`
  - `SystemAuditor(storage: StoragePort, queue: QueuePort, *, reprobe_cooldown_sec: int = 1800, backlog_warn_threshold: int = 100)`:
    - `async def run_audit(self, *, auto_heal: bool = True, now: datetime | None = None) -> ManagerAuditSnapshot`
    - `async def build_daily_report(self, *, tenant_id: UUID, now: datetime | None = None) -> DailyDigestReport`

- [ ] **Step 1: Write failing tests in `tests/core/test_manager_agent.py`**
  - Detects missing worker heartbeats → `CRITICAL` incident with restart command suggestion.
  - Detects DLQ messages & queue backlog (>100) → `WARN` incidents with exact stream names & solution.
  - Detects `DEGRADED` source (`consecutive_failures >= 3`) → enqueues `REPROBE_SOURCE` once (respecting cooldown on 2nd tick) and records incident.
  - **Guardrail proof:** Spy/assert that `storage.delete_source`, `storage.delete_topic`, and `queue.purge_stream` are NEVER called during `run_audit(auto_heal=True)`.
  - `build_daily_report` returns accurate counts + plain-English summary.
- [ ] **Step 2: Run `uv run pytest tests/core/test_manager_agent.py -v` and verify RED**
- [ ] **Step 3: Implement `core/manager/auditor.py`**
- [ ] **Step 4: Run `uv run pytest tests/core/test_manager_agent.py -v` and verify GREEN**

---

### Task 3: Unified Manager API & Background Worker (`api/routes/manager.py`, `workers/manager_worker.py`)

**Files:**
- Create: `api/routes/manager.py`
- Create: `workers/manager_worker.py`
- Modify: `api/main.py` (register `manager_router`)
- Modify: `workers/runner.py` (add `"manager"` role)
- Modify: `start-backend.ps1` (launch `manager` worker)
- Test: `tests/core/test_manager_agent.py`

**Interfaces:**
- `POST /v1/track`: accepts `{prompt, target, lookback_hours=24, mode="AUTO", name?, keywords?, negative_keywords?, sensitivity?, tracking_mode_hint?}` → runs `plan_tracking` → validates SSRF → creates topic, probes URL or maps domain (applying `emit_recent_hours` + backfill if already baselined), subscribes topic → returns `{plan, topic, source?, domain?}`.
- `GET /v1/manager/status` (`AdminDep`): returns cached or fresh `ManagerAuditSnapshot`.
- `POST /v1/manager/audit` (`AdminDep`): runs immediate `SystemAuditor.run_audit(auto_heal=...)` and caches snapshot in Redis (`inofra:manager:status`).
- `GET /v1/manager/report` (`AdminDep`): returns `DailyDigestReport`.

- [ ] **Step 1: Write failing API tests in `tests/core/test_manager_agent.py`** for `POST /v1/track` (both `DIRECT_URL` on HN and `DOMAIN_MAP` on `openai.com`), `GET /v1/manager/status`, `POST /v1/manager/audit`, `GET /v1/manager/report`, and SSRF rejection on `http://127.0.0.1/`.
- [ ] **Step 2: Run `uv run pytest tests/core/test_manager_agent.py -v` and verify RED**
- [ ] **Step 3: Implement `api/routes/manager.py`, `workers/manager_worker.py`, wire into `api/main.py`, `workers/runner.py`, and `start-backend.ps1`**
- [ ] **Step 4: Run full backend verification (`uv run ruff check ...` + `uv run pytest tests/core tests/api tests/workers -q`) and verify GREEN**

---

### Task 4: Unified Frontend `AutoTrackHome` + Manager Incidents & Daily Report UI

**Files:**
- Modify: `web/src/lib/api.ts` (add `trackTarget`, `getManagerStatus`, `runManagerAudit`, `getManagerReport`)
- Modify: `web/src/lib/queries.ts` (add `useManagerStatusQuery`, `useManagerReportQuery`)
- Create: `web/src/components/ManagerAuditCard.tsx` (shows live Manager health badge, Incidents with suggested solutions, **Run Audit** button, and **Daily Report** dialog)
- Modify: `web/src/components/AutoTrackHome.tsx` (use single-call `trackTarget` (`POST /v1/track`), show Manager's chosen strategy in confirmation, render `ManagerAuditCard` cleanly)
- Test: `web/src/components/__tests__/AutoTrackHome.test.tsx`

- [ ] **Step 1: Update/add failing Vitest test in `web/src/components/__tests__/AutoTrackHome.test.tsx`** verifying 1-call `POST /v1/track` submission and Manager incident rendering.
- [ ] **Step 2: Run `npm --prefix web run test` and verify RED**
- [ ] **Step 3: Implement API client methods, `ManagerAuditCard.tsx`, and update `AutoTrackHome.tsx`**
- [ ] **Step 4: Run `npm --prefix web run lint`, `npm --prefix web run test`, and `npm --prefix web run build` and verify GREEN**
