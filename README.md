<div align="center">

# Inofra Web-Tracker

**Real-Time Event-Driven Web Monitoring, Smart Domain Mapping & Semantic Topic Routing**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Control%20Plane-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React 19](https://img.shields.io/badge/React-19%20%2B%20Radix%20UI-61DAFB?style=flat-square&logo=react&logoColor=black)](https://react.dev/)
[![ONNX Local ML](https://img.shields.io/badge/ONNX-Local%203--Tier%20Brain-7C3AED?style=flat-square)](https://onnxruntime.ai/)
[![Docker Ready](https://img.shields.io/badge/Docker-Full%20Stack-2496ED?style=flat-square&logo=docker&logoColor=white)](./docker-compose.yml)

*Give Inofra a topic prompt and any URL or domain. Its deterministic **Manager Agent** plans the cheapest reliable detection strategy (`L1 → L7`), filters updates with a **local ONNX 3-tier semantic brain**, and delivers exact page URLs via **live SSE** and **HMAC-signed webhooks**.*

</div>

---

## Why Inofra?

Most web trackers either poll every page with a slow, expensive headless browser or require brittle CSS selectors for every site. Inofra solves both:

1. **Zero-Waste Strategy Planning:** Automatically routes aggregators/feeds directly through a 7-layer capability ladder, or maps bare root domains once and activates *only* sections semantically relevant to your topics (`DORMANT ↔ ACTIVE`).
2. **Local-First Semantic Brain:** Runs fast local ONNX bi-encoder + cross-encoder models (`fastembed`) + Aho-Corasick keyword matching so routine tracking costs **zero external LLM quota**—even at scale.
3. **Non-Destructive Manager Agent:** A deterministic supervisor audits all workers, Redis Streams queues, DLQs, and degraded sources every 30s, safely re-probes failing sources, and generates 24h **Daily Digests** without ever deleting DB data or purging queues.
4. **Production Security Built-In:** IP-pinned SSRF protection (prevents DNS rebinding), `MultiFernet` secret rotation, fail-closed WebSub HMAC verification, per-tenant rate limits, and `FOR UPDATE SKIP LOCKED` multi-replica polling leases.

---

## Architecture Blueprint

```mermaid
flowchart TB
    UI["React 19 Control Plane (White Minimal UI)"] -->|REST + Single-Use SSE Ticket| API["FastAPI Control Plane (/v1/*, /health, /metrics)"]
    App["Your App / AI Agent"] -->|POST /v1/track| API

    API --> PG[("Postgres 16\nTenants, Topics, Domains,\nSources, SeenItems, Clusters")]
    API --> Redis[("Redis 7 Streams\nprobe_jobs · raw_sightings\nscrape_triggers · match_events")]
    API --> Qdrant[("Qdrant Vector DB\n384-d Topic & Section Vectors")]

    Redis --> Manager["Manager Worker\n(30s Audit + Daily Digest)"]
    Redis --> Probe["Probe Worker\n(Domain Map + 7-Layer Probe)"]
    Redis --> Poller["Poller Worker\n(Concurrent Adaptive Polling)"]
    Redis --> Matcher["Matcher Worker\n(3-Tier ONNX + StoryCluster)"]
    Redis --> Stream["Stream Worker\n(L1 SSE / WebSocket Feeds)"]
    Redis --> Delivery["Delivery Worker\n(Signed Webhooks + Circuit Breaker)"]

    Manager -.->|Safe Cooldown Reprobe| Redis
    Matcher -->|Live Match Event| UI
    Delivery -->|HMAC-SHA256 POST| Webhook["Your Webhook Endpoint"]
```

---

## Core Capabilities

### 1. Deterministic Manager Agent (`core/manager/`)
- **One-Call Intake (`POST /v1/track`):** Inspects your target URL/domain and chooses:
  - **`DIRECT_URL`:** For curated aggregators (`news.ycombinator.com`, `reddit.com`, `github.com`, `arxiv.org`, `sec.gov`), RSS/Atom feeds, or specific section URLs.
  - **`DOMAIN_MAP`:** For bare company domains (e.g. `openai.com`, `tsmc.com`)—discovers site sections once and activates only sections matching your prompt.
- **Continuous Non-Destructive Auditing:**
  - Monitors all worker heartbeats, queue backlogs, `.dlq` streams, and `DEGRADED` sources.
  - Strictly enforces **non-destructive guardrails** (never deletes Postgres rows or purges Redis queues automatically).
  - Surfaces live **Incidents** (with root cause + suggested fix) and **24h Daily Digest Reports**.

### 2. 7-Layer Capability Waterfall (`L1 → L7`)
When probing any source, Inofra stops at the **cheapest, fastest layer** that works:

| Layer | Method | Best For |
|---|---|---|
| **L1** | Push Webhook / WebSub / Live SSE-WS | Real-time push feeds & streaming APIs |
| **L2** | Curated Public APIs | Hacker News, GitHub Releases, Reddit, ArXiv, SEC EDGAR |
| **L3** | RSS / Atom / JSON Feeds | Blogs, newsrooms, changelogs |
| **L4** | Streaming Gzip / XML Sitemaps | Large sites with `lastmod` timestamps |
| **L5** | Replay-Verified Read-Only XHR / GraphQL | Modern SPAs backed by hidden JSON APIs |
| **L6** | HTML JSON-LD / `PAGE_DIFF` | Static pages & structured metadata |
| **L7** | Headless Playwright Chromium | JS-rendered pages requiring full browser execution |

### 3. 3-Tier Local Semantic Brain & Story Clustering
- **Tier 1 (Recall):** Aho-Corasick multi-keyword index + Qdrant 384-d cosine search (`BAAI/bge-small-en-v1.5`).
- **Tier 2 (Precision):** Local ONNX cross-encoder reranker (`Xenova/ms-marco-MiniLM-L-6-v2`) with a fast-pass guard that rejects `0.0000` false positives.
- **Tier 3 (Optional Complex Rules):** Optional Gemini verifier (`GEMINI_API_KEY`) with per-tenant daily quotas and fail-closed error handling.
- **Atomic Deduplication & Story Clustering:** Redis Lua scripts deduplicate cross-source sightings into `StoryCluster` events (`NEW_STORY`, `STORY_CORROBORATED`, `PAGE_CHANGED`).

### 4. Minimal White Control Plane UI (`web/`)
Built with **React 19, Vite, Tailwind CSS v4, Radix UI, and TanStack Query**:
- **Auto-Track (Main Workspace):** Enter a topic + URL/domain + past lookback timer (`Live only`, `24h`, `72h`, `7d`, or custom hours), toggle optional domain auto-discovery, and view live detections with clickable page URLs.
- **Live Queue Monitor:** Header modal showing real-time counts and payloads across all 4 Redis Streams with 1-click job removal or queue clearing.
- **Manager Agent & Daily Digest:** Live incident alerts, **Audit Now**, and **24h Daily Report** modal.
- **Advanced Tabs:** `Radar Feed`, `Topics & Packs` (with outbound webhooks), `Domain Map` (7-layer probe trace + section grid), and `Health & DLQ` (5/5 worker heartbeats, source controls, DLQ replay).

---

## Quick Local Setup (5 Steps)

**Prerequisites:** Python `3.11+`, [`uv`](https://docs.astral.sh/uv/), Node.js `20+`, and Docker Desktop.

### 1. Clone & Create `.env`
```powershell
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
Copy-Item .env.example .env
```

### 2. Generate Security Keys in `.env`
Generate a Fernet encryption key for webhook secrets:
```powershell
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```
Update `.env` with:
- `WEBHOOK_ENCRYPTION_KEYS=<generated-fernet-key>`
- `BOOTSTRAP_ADMIN_API_KEY=<your-strong-admin-api-key>`

### 3. Install Dependencies
```powershell
uv sync --dev
uv run playwright install chromium
npm --prefix web install
```

### 4. Start the Full Local Stack (One Command on Windows)
```powershell
.\start-backend.ps1 -WithWeb
```
This automatically starts **Postgres 16, Redis 7, and Qdrant** in Docker (`--wait`), runs `alembic upgrade head`, and launches the API, all 6 workers (`probe`, `poller`, `matcher`, `stream`, `delivery`, `manager`), and the Vite UI.

<details>
<summary>Linux / macOS Manual Startup Commands</summary>

```bash
docker compose --profile infra up -d --wait
uv run alembic upgrade head
uv run uvicorn api.main:create_app --factory --host 127.0.0.1 --port 8000 &
for role in probe poller matcher stream delivery manager; do
  uv run python -m workers.runner "$role" &
done
npm --prefix web run dev
```

</details>

### 5. Connect in the Browser
Open **`http://localhost:5173`**, paste your `BOOTSTRAP_ADMIN_API_KEY` into the top-right **API Key** bar, and click **Connect**.

---

## Cloud & Production Deployment

Deploy the full containerized stack (`api`, `web` Nginx UI, all workers, Postgres, Redis, Qdrant) using specialized multi-target images (`slim`, `ml`, `browser`):

```bash
docker compose --profile full config --quiet
docker compose --profile full up -d --build
```

- **Control Plane UI:** Exposed on `:8080` via Nginx (`Dockerfile.web`), proxying `/v1/`, `/health`, and `/metrics` to `api:8000` with proxy buffering disabled for live SSE streams.
- **Worker Reliability:** All workers include Redis liveness heartbeats, Docker `healthcheck`s, and `restart: unless-stopped`.
- **Multi-Replica Safe:** `poller_worker` uses Postgres `FOR UPDATE SKIP LOCKED` row leases (`0003_source_leased_until`) so scaling poller replicas never double-polls the same source.

---

## Configuration Reference (`.env`)

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | Yes | `postgresql+asyncpg://...` | Async Postgres 16 connection string |
| `REDIS_URL` | Yes | `redis://localhost:6379/0` | Redis 7 Streams & cache URL |
| `QDRANT_URL` | Yes | `http://localhost:6333` | Qdrant vector DB endpoint |
| `WEBHOOK_ENCRYPTION_KEYS` | Yes | — | Comma-separated Fernet keys (supports rotation via `MultiFernet`) |
| `BOOTSTRAP_ADMIN_API_KEY` | Recommended | — | Initial admin Bearer key created on startup |
| `AUTH_MODE` | No | `standalone` | `standalone` (Bearer keys) or `gateway` (HMAC gateway headers) |
| `PUBLIC_BASE_URL` | No | `http://localhost:8000` | Public callback URL for WebSub hubs |
| `INOFRA_CONTACT_EMAIL` | No | `alerts@inofra.local` | Used in polite `User-Agent` headers (e.g. SEC EDGAR) |
| `GEMINI_API_KEY` | Optional | `""` | Enables optional Tier-3 LLM verification for `complex_rule` topics |
| `CORS_ORIGINS` | No | `http://localhost:5173` | Comma-separated allowed frontend origins |

---

## Integrating Into Your App or Agent

### 1. Start Tracking via API
```bash
curl -X POST http://localhost:8000/v1/track \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Track new AI model releases and safety evaluations",
    "target": "https://news.ycombinator.com/",
    "lookback_hours": 24,
    "mode": "AUTO"
  }'
```

### 2. Stream Matches in Real Time (SSE)
1. Request a single-use ticket: `POST /v1/events/ticket` (Bearer auth).
2. Subscribe: `new EventSource("/v1/events/stream?ticket=<ticket>")` and listen for `event: match`.

### 3. Verify Signed Outbound Webhooks
Register a webhook via `POST /v1/webhooks`. Every delivery includes `X-Inofra-Timestamp` and `X-Inofra-Signature` (`sha256=<hex>` over `"{timestamp}.{raw_body}"`):

```python
import hashlib, hmac

def verify_inofra_webhook(secret: str, timestamp: str, raw_body: bytes, signature_header: str) -> bool:
    signed_payload = f"{timestamp}.".encode() + raw_body
    expected = "sha256=" + hmac.new(secret.encode(), signed_payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header)
```

---

## Customizing & Extending Inofra

Because `core/` depends only on `typing.Protocol` interfaces in [`core/ports/`](./core/ports/), you can extend or swap any integration without touching core domain logic:

- **Add a new L2 Curated Public API Provider:**
  Create a provider implementing `CuratedApiProvider` in [`integrations/source_adapters/providers/`](./integrations/source_adapters/providers/) (alongside `hackernews.py`, `github.py`, `reddit.py`, `arxiv.py`, `sec_edgar.py`) and register it in `DEFAULT_PROVIDERS` inside [`providers/__init__.py`](./integrations/source_adapters/providers/__init__.py).
- **Tune Matching Thresholds & Concurrency:**
  Adjust `TIER1_COSINE_THRESHOLD`, `TIER2_PASS_THRESHOLD`, `POLLER_MAX_CONCURRENCY`, `DELIVERY_MAX_CONCURRENCY`, and `SSE_MAX_CONNECTIONS_PER_TENANT` in [`core/config.py`](./core/config.py) or `.env`.
- **Swap the Tier-3 LLM Verifier:**
  Implement `LLMVerifierPort` ([`core/ports/llm.py`](./core/ports/llm.py)) in [`integrations/llm/`](./integrations/llm/) and wire it into [`workers/runner.py`](./workers/runner.py).
- **Swap Storage, Queue, or Vector Store:**
  Implement `StoragePort`, `QueuePort`, or `VectorStorePort` from [`core/ports/`](./core/ports/) and swap the adapter in [`api/main.py`](./api/main.py) and [`workers/runner.py`](./workers/runner.py).

---

## Project Structure

```text
core/             Pure domain logic, Manager Agent (planner + auditor), semantic router, ports
integrations/     Postgres repos, Redis Streams, Qdrant, ONNX ML, Playwright, SSRF HTTP, L1-L7 adapters
workers/          6 worker loops (probe, poller, matcher, stream, delivery, manager) + unified CLI runner
api/              Lean FastAPI Control Plane (/v1/track, /v1/manager/*, /v1/*, /health, /metrics)
web/              React 19 + Vite + Radix UI + TanStack Query white minimal UI
alembic/          Postgres 16 database migrations
tests/            Unit, API, worker, and integration test suites (pytest + vitest)
```

---

## Running Tests & Quality Checks

```powershell
# Backend lint & tests
uv run ruff check core integrations workers api tests
uv run pytest tests/core tests/api tests/workers -q

# Frontend lint, tests & production build
npm --prefix web run lint
npm --prefix web run test
npm --prefix web run build
```
