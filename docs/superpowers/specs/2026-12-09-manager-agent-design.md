# Inofra Manager Agent & Unified Tracking Queue — Design Spec

## 1. Intent & Why
Instead of manually coordinating 5 scattered tabs (`Radar Feed`, `Topics`, `Domain Map`, `Health`, `DLQ`), Inofra needs a **Manager Agent** ("Editor-in-Chief") that:
- Accepts a single unified tracking request (`POST /v1/track`: prompt + target URL/domain + lookback), automatically chooses the right strategy (*Direct `L1→L7` Probe* vs *Domain Map → Semantic Section Activation*), and tracks it in one queue.
- Continuously audits worker heartbeats, Redis queue backlogs, DLQs, and failing sources at **zero API-quota cost** (100% deterministic rules, scalable to millions of subjects).
- Surfaces real-time **Incident Alerts** (problem + root cause + recommended solution) and **Daily Digest Reports** in the UI and notification pipeline.

## 2. Non-Negotiable Guardrails
The Manager Agent is **strictly non-destructive**:
- **NEVER** deletes Postgres data (`topics`, `sources`, `domains`, `events`).
- **NEVER** purges Redis queues (`XTRIM 0`) automatically.
- **NEVER** auto-creates or mutates ambiguous topics/sources.
- **Allowed safe auto-actions only:**
  1. Re-probe a degraded source (`REPROBE_SOURCE`) with cooldown.
  2. Pause (`DEGRADED`/`RESTRICTED`) a repeatedly failing source and open an Incident with a 1-click user action.
  3. Record Incidents + emit Daily Digest reports.

## 3. Architecture (Option 1 — Deterministic Manager + Optional Budgeted Diagnosis)
- **`core/manager/planner.py` (`TrackingPlanner`)**: Pure deterministic planner deciding `DIRECT_URL` vs `DOMAIN_MAP` based on target URL structure + known aggregators (HN, Reddit, GitHub, ArXiv, SEC EDGAR) + user override.
- **`core/manager/auditor.py` (`SystemAuditor`, `ManagerIncident`, `DailyDigestReport`)**: Pure domain auditor checking:
  - Worker heartbeats (alerts if any of the 5 workers is down).
  - Queue depths & DLQ counts (alerts on backlog or dead-lettered messages with exact remediation steps).
  - Degraded / stuck `PROBING` sources (safe auto-reprobe with cooldown, never deletes).
  - Generates structured **Daily Digest Report** (topics, sources, detections in last 24h, open incidents, auto-fixes taken).
- **`api/routes/manager.py`**:
  - `POST /v1/track`: Unified 1-call tracking intake using `TrackingPlanner`.
  - `GET /v1/manager/status`: Returns live Manager audit (incidents, safe auto-fixes, worker summary, queue summary).
  - `POST /v1/manager/audit`: Triggers an immediate audit cycle (with optional `auto_heal=True` strictly within guardrails).
  - `GET /v1/manager/report`: Generates/returns the Daily Digest Report.
- **`workers/manager_worker.py` (or periodic task wired into `workers/runner.py`)**: Runs the Manager audit loop every 30s and stores latest report/incidents in Redis (`inofra:manager:status`, `inofra:manager:daily_report`) with zero DB schema churn.
- **Frontend (`web/src/components/AutoTrackHome.tsx` + `ManagerPanel`)**:
  - Uses `POST /v1/track` so the UI submits 1 request and displays the Manager's chosen strategy.
  - Surfaces **Manager Incidents & Daily Report** directly on the main workspace with 1-click safe actions and live notifications.
  - Cleans leftover integration-test fixtures from the live DB.

## 4. Test-Driven Development (TDD) Plan
Every module is built RED → GREEN → REFACTOR:
1. Failing tests for `TrackingPlanner` (`DIRECT_URL` vs `DOMAIN_MAP` for aggregators, feeds, specific paths, bare domains, explicit override).
2. Failing tests for `SystemAuditor` + Guardrails (detects dead workers, DLQ messages, queue backlog, degraded sources; proves zero DB deletions and zero queue purges ever occur; generates Daily Digest).
3. Failing API tests for `POST /v1/track`, `GET /v1/manager/status`, `POST /v1/manager/audit`, and `GET /v1/manager/report`.
4. Frontend Vitest test for unified `POST /v1/track` + Manager Incident & Daily Report panel.
