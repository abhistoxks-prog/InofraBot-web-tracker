<div align="center">

# Inofrabot Web-Tracker

**An intelligent, self-learning web monitoring engine — track any website in real time with zero external AI API cost.**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React 19](https://img.shields.io/badge/React-19%20%2B%20Radix%20UI-61DAFB?style=flat-square&logo=react&logoColor=black)](https://react.dev/)
[![Local AI](https://img.shields.io/badge/Local%20ONNX-Zero%20API%20Cost-7C3AED?style=flat-square)](https://onnxruntime.ai/)
[![Docker Ready](https://img.shields.io/badge/Docker-Full%20Stack-2496ED?style=flat-square&logo=docker&logoColor=white)](./docker-compose.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat-square)](./LICENSE)
[![CI](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml)

*Give Inofrabot a plain-English topic and any URL or domain. It studies the site, locks onto the fastest way to watch it, filters noise with local AI on your own machine, learns from every outcome, and delivers matching updates via **live SSE** and **HMAC-signed webhooks**.*

[Quick Start](#-quick-start) · [Source Registry](#-global-source-registry-map-once-serve-millions) · [How It Behaves](#-how-it-works--behaves) · [Extraordinary Features](#-extraordinary-capabilities) · [SDK & API](#-connect-your-app-or-ai-agent)

</div>

---

## Preview

<p align="center">
  <img src="./docs/images/auto-track-dashboard.png" alt="Auto-Track Workspace" width="100%" />
  <br />
  <em><strong>Auto-Track Workspace</strong> — enter what to watch, add one or multiple websites, and manage your tracked topics from one clean screen.</em>
</p>

<details>
<summary><strong>More Screenshots</strong> — Detected Updates Page &amp; Multi-Source Topic Editor</summary>
<br />
<p align="center">
  <img src="./docs/images/updates-feed.png" alt="Detected Updates Feed" width="100%" />
  <br />
  <em><strong>Updates Feed</strong> — see every detected page with its website domain, exact timing, heading, and direct link.</em>
</p>
<p align="center">
  <img src="./docs/images/topic-detail-modal.png" alt="Topic Detail and Multi-Source Editor" width="100%" />
  <br />
  <em><strong>Topic Editor</strong> — click any topic to view its watched websites, edit keywords/settings, or add more sources.</em>
</p>
</details>

---

## Why Inofrabot Web-Tracker Is Different

Most web trackers are either **dumb cron scripts** (that break when a site changes or spam you with keyword noise) or **expensive browser/LLM wrappers** (that burn money on every page check). Inofrabot is built like an **autonomous intelligence system**:

| Ordinary Trackers | Inofrabot Web-Tracker |
|---|---|
| Open a slow headless browser for every site | **7-Layer Waterfall (`L1 → L7`):** Always uses the cheapest, fastest method first (Push/SSE → Public API → RSS → Sitemap → Hidden JSON → HTML Diff → Playwright). |
| Break silently when a website redesigns | **Self-Healing:** Detects broken extractors or 404s automatically and re-probes the site to switch to a working method. |
| Rely on brittle keywords (`"AI"`, `"release"`) | **Local Semantic Brain + Auto-Peek:** Understands meaning with local ONNX models (`$0` API cost) and reads the full page body when headlines are vague or technical. |
| Poll every site on a fixed timer | **Bayesian Bandit + Adaptive Rhythm:** Learns when each site publishes, polls high-signal sources faster, and cools down noisy or unchanged (`304`) pages. |
| Poll the same URL 100 times for 100 users | **Shared Global Source Registry:** Deduplicates polling across topics/tenants and maps bare domains once (`DORMANT ↔ ACTIVE` sections). |

---

## Global Source Registry ("Map Once, Serve Millions")

At the heart of Inofrabot is a **Postgres + Qdrant Global Source Registry** — not just a list of URLs, but a living memory of every website it watches:

- **One Poll Per Website, Shared Across Topics:** Every source URL is stored uniquely (`canonical_base_url`). If 50 topics follow `openai.com/news`, Inofrabot polls it **once** and routes matching items to all relevant topics.
- **Smart Bare-Domain Mapping (`DOMAIN_MAP`):** Give it just `company.com` instead of a specific feed URL. Inofrabot discovers the site's sections once (via sitemaps, navigation links, and Certificate Transparency subdomains), stores them in Qdrant, and activates **only** the sections relevant to your prompt — leaving unrelated sections `DORMANT` (zero wasted polling).
- **Site DNA Profiling (`core/probing/site_dna.py`):** Every source is automatically classified across professional verticals (`REGULATORY_FILING`, `OFFICIAL_CHANGELOG`, `RESEARCH_PREPRINT`, `NEWSROOM`, `AGGREGATOR`, `BLOG`) so the matcher knows how to treat its headlines.
- **Living Performance & Bandit Memory:** Each source tracks its `active_method`, probe history, `ETag` / `Last-Modified`, `304 Not Modified` ratio, `avg_update_cadence_sec`, `heat_score`, Bayesian `bandit_alpha` / `bandit_beta`, and a 24-hour UTC `publish_hour_histogram`.
- **Reusable Source Packs:** Bundle trusted domains and feeds into `SourcePack`s so any topic can subscribe to an entire industry pack in one click.

---

## How It Works & Behaves

```mermaid
flowchart TB
    App["Web App / Your AI Agent"] -->|"POST /v1/track (Prompt + URL/Domain)"| API["FastAPI Control Plane"]

    API --> PG[("Postgres 16\nSource Registry, Topics,\nBandit Stats, Clusters")]
    API --> Redis[("Redis 7 Streams\nJob Queues & Live SSE")]
    API --> Qdrant[("Qdrant Vector DB\nTopic & Section Vectors")]

    Redis --> Probe["1. Probe Worker\n(Site DNA + L1-L7 Waterfall)"]
    Redis --> Poller["2. Poller Worker\n(Bandit Rhythm + Baseline)"]
    Redis --> Matcher["3. Matcher Worker\n(Auto-Peek + ONNX + Cluster)"]
    Redis --> Delivery["4. Delivery Worker\n(HMAC Webhooks + Circuit Breaker)"]
    Redis --> Manager["5. Manager Worker\n(30s Non-Destructive Audit)"]

    Delivery -->|"Real-time Alert"| Webhook["Your App / Webhook"]
    Webhook -.->|"USEFUL / NOISE Feedback"| Matcher
```

### Step-by-Step Behavior
1. **Smart Intake (`POST /v1/track`):** You pass a plain-English prompt (e.g., *"New AI model releases"*) and any URL or bare domain. The deterministic **Manager Planner** chooses `DIRECT_URL` (for feeds, aggregators, or specific pages) or `DOMAIN_MAP` (for bare domains) and enforces SSRF safety before saving anything.
2. **7-Layer Probe & Site DNA:** The Probe Worker tests layers from cheapest (`L1`) to heaviest (`L7`) and stops at the first working layer, recording the site's **Site DNA**.
3. **Cold-Start Baseline (Zero Alert Flood):** On Poll #1, Inofrabot records existing items in `seen_items` so you don't get flooded with 500 old posts — while still surfacing recent items inside your `lookback_hours` window (even on dateless HTML blogs, where it emits the top current posts in page order).
4. **Adaptive Polling & Self-Healing:**
   - Uses `If-None-Match` (`ETag`) and `If-Modified-Since` to skip unchanged pages with `304 Not Modified` (`0` parsing cost).
   - Adjusts poll frequency from `avg_update_cadence_sec`, `heat_score`, `304` ratio, and **Bandit precision** — while strictly honoring `Retry-After` and `Cache-Control: max-age`.
   - On `404` or repeated parse failures, it automatically triggers `REPROBE_SOURCE` to heal itself.
5. **Local Semantic Filtering & Story Clustering:**
   - **Auto-Peek:** Reads the full article/abstract body (cached in Redis) when headlines are cryptic, short, or from `REGULATORY_FILING` / `OFFICIAL_CHANGELOG` / `RESEARCH_PREPRINT` sources (catching updates even when keywords aren't in the title).
   - **Tier 1 (Recall):** Fast Aho-Corasick keyword index + Qdrant vector cosine search (`BAAI/bge-small-en-v1.5`).
   - **Tier 2 (Precision + Rocchio Learning):** Local ONNX cross-encoder reranker (`Xenova/ms-marco-MiniLM-L-6-v2`) adjusted by a bounded `±0.12` **online prototype margin** learned from past feedback.
   - **Tier 2.5 (Optional Local NLI Gate):** Optional quantized `nli-deberta-v3-xsmall` entailment check (`NLI_ENABLED=true`) to reject commentary/rumors on narrow intents (fails open safely if weights aren't installed).
   - **Story Clustering:** Groups duplicate coverage across websites into one `StoryCluster` (`NEW_STORY`, `STORY_CORROBORATED`, `PAGE_CHANGED`).
6. **Instant Delivery & Continuous Learning:** Sends matches over **SSE** and **HMAC-SHA256 webhooks**. Feedback (`USEFUL` / `NOISE` from your pipeline or users via `POST /v1/events/{id}/feedback`) updates topic centroids (`<1ms` on CPU) and source bandit stats so accuracy improves automatically over time.

---

## Extraordinary Capabilities

### 1. 7-Layer Capability Waterfall (`L1 → L7`)
| Layer | Method | Best For |
|---|---|---|
| **L1** | Push Webhook / WebSub / Live SSE-WS | Real-time push feeds & streaming APIs |
| **L2** | Curated Public APIs | Hacker News, GitHub Releases, Reddit, ArXiv, SEC EDGAR |
| **L3** | RSS / Atom / JSON Feeds | Blogs, newsrooms, changelogs (auto-discovered) |
| **L4** | Streaming Gzip / XML Sitemaps | Large sites with `lastmod` timestamps |
| **L5** | Replay-Verified Read-Only XHR / GraphQL | Modern SPAs backed by hidden JSON APIs |
| **L6** | HTML JSON-LD / `PAGE_DIFF` | Static pages & structured metadata |
| **L7** | Headless Playwright Chromium | JS-rendered sites (concurrency-capped, heavy assets blocked, auto-recycled) |

### 2. Self-Learning Without GPUs or API Bills
- **Rocchio Online Topic Prototypes (`core/learning/prototypes.py`):** Every `USEFUL` or `NOISE` verdict updates 384-dim `float32` positive/negative centroids in `<1ms` on CPU — strictly bounded (`±0.12`) so topics never drift off-intent.
- **Bayesian Bandit Source Poller (`core/learning/bandit.py`):** Tracks `Beta(alpha, beta)` signal precision and UTC peak publish hours per source — speeding up high-signal sources and cooling noisy ones without ever starving quiet official newsrooms.
- **Optional Tier-3 LLM Verifier (`GEMINI_API_KEY`):** Only called when a topic explicitly defines a `complex_rule`, with per-tenant daily quotas and fail-closed safety.

### 3. Production Security, Audit & Reliability
- **IP-Pinned SSRF Protection:** Blocks private, loopback, CGNAT, and cloud-metadata IPs and prevents DNS rebinding across HTTP, Playwright, and WebSockets — with an explicit fail-closed allowlist (`WEBHOOK_ALLOWED_INTERNAL_HOSTS`) for internal webhooks.
- **Half-Open Webhook Circuit Breaker:** Automatically probes `CIRCUIT_OPEN` webhooks after `WEBHOOK_CIRCUIT_COOLDOWN_SEC` (default `300s`), plus manual `POST /v1/webhooks/{id}/reset` and `/test` routes.
- **Non-Destructive Manager Agent:** Audits worker heartbeats, queue backlogs, DLQs, and degraded sources every 30s and generates 24h **Daily Digests** — without ever deleting DB rows or purging queues automatically.
- **Multi-Replica Safe:** Postgres `FOR UPDATE SKIP LOCKED` polling leases + Redis Streams consumer groups (`XAUTOCLAIM` recovery).

---

## Quick Start

### Option A — Full Stack with Docker (Recommended)
Requires **Python 3.11+** and **Docker**:

```bash
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
python scripts/setup.py --docker
```

Creates `.env` with fresh random security keys (printed once), builds containers, and starts Postgres, Redis, Qdrant, the API, workers, and UI at **`http://localhost:8080`**.

### Option B — Laptop / No-Docker (Single-Process Mode)
If you already have Postgres, Redis, and Qdrant running (local or cloud), run the entire backend in just **2 processes**:

```bash
cp .env.example .env          # Add DATABASE_URL, REDIS_URL, QDRANT_URL, WEBHOOK_ENCRYPTION_KEYS
uv sync && uv run alembic upgrade head
uv run uvicorn api.main:create_app --factory --host 0.0.0.0 --port 8000
uv run python -m workers.runner all
```

### Option C — Local Development (Hot-Reload UI)
```powershell
python scripts/setup.py          # Creates .env and installs Python, Playwright & Web dependencies
.\start-backend.ps1 -WithWeb     # Starts database, API, workers & UI at http://localhost:5173
```

---

## Connect Your App or AI Agent

Ready-to-use SDKs are available in [`sdk/`](./sdk/README.md):
- **TypeScript / Node.js (Zero Dependencies):** [`sdk/ts/inofra-tracker-client.ts`](./sdk/ts/inofra-tracker-client.ts)
- **Python (Async):** [`sdk/python/client.py`](./sdk/python/client.py)

<details>
<summary><strong>API &amp; Webhook Examples</strong> — Track Websites, Batch Sync, Feedback Loop, SSE &amp; Webhooks</summary>

#### 1. Start Tracking via API (Idempotent + Batch)
```bash
curl -X POST http://localhost:8000/v1/track \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Idempotency-Key: stream:ai-launches:hn" \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Track new AI model releases",
    "target": "https://news.ycombinator.com/",
    "lookback_hours": 24,
    "mode": "AUTO"
  }'
```
Use `POST /v1/track/batch` to register up to 25 targets in one request with per-item error isolation.

#### 2. Send Feedback & Inspect Source Intelligence
```bash
curl -X POST http://localhost:8000/v1/events/<event_id>/feedback \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"feedback_type": "USEFUL", "origin": "PIPELINE_AUTO", "reason": "published"}'
```
Check a source's learned Site DNA, bandit precision, and peak UTC hours via `GET /v1/sources/<source_id>/intelligence`.

#### 3. Stream Matches in Real Time (SSE)
1. Request a single-use ticket: `POST /v1/events/ticket` (Bearer auth).
2. Subscribe: `new EventSource("/v1/events/stream?ticket=<ticket>")` and listen for `event: match`.

#### 4. Verify Outbound Webhooks
Every webhook request includes `X-Inofra-Timestamp` and `X-Inofra-Signature` (`sha256=<hex>` over `"{timestamp}.{raw_body}"`):
```python
import hashlib, hmac

def verify_webhook(secret: str, timestamp: str, raw_body: bytes, signature_header: str) -> bool:
    signed_payload = f"{timestamp}.".encode() + raw_body
    expected = "sha256=" + hmac.new(secret.encode(), signed_payload, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header)
```

</details>

---

## Configuration Reference

| Variable | Required | Default | What It Does |
|---|---|---|---|
| `DATABASE_URL` | Yes | `postgresql+asyncpg://...` | Postgres 16 async connection string |
| `REDIS_URL` | Yes | `redis://localhost:6379/0` | Redis URL for streams, leases, and caches |
| `QDRANT_URL` | Yes | `http://localhost:6333` | Qdrant vector database URL |
| `WEBHOOK_ENCRYPTION_KEYS` | Yes | — | Fernet key(s) for `MultiFernet` webhook secret encryption |
| `BOOTSTRAP_ADMIN_API_KEY` | Recommended | — | Initial admin API key created on startup |
| `AUTH_MODE` | No | `standalone` | `standalone` (Bearer keys) or `gateway` (HMAC proxy headers) |
| `NLI_ENABLED` / `NLI_MODEL_DIR` | Optional | `false` / `""` | Local ONNX NLI intent gate (fails open if unset) |
| `GEMINI_API_KEY` | Optional | `""` | Optional Gemini key for `complex_rule` Tier-3 checks |
| `WEBHOOK_CIRCUIT_COOLDOWN_SEC` | No | `300` | Half-open auto-recovery cooldown for tripped webhooks |
| `WEBHOOK_ALLOWED_INTERNAL_HOSTS` | No | `""` | Opt-in allowlist (`localhost,backend`) for internal webhooks |
| `PLAYWRIGHT_MAX_CONCURRENT_PAGES` | No | `4` | Max concurrent Playwright browser tabs |
| `CORS_ORIGINS` | No | `http://localhost:5173` | Allowed frontend origins |

---

## Project Structure & Testing

```text
core/             Domain logic, Site DNA, Rocchio/Bandit learning, semantic router, Manager Agent, ports
integrations/     Postgres repos, Redis Streams, Qdrant, ONNX ML (embed/rerank/NLI), Playwright, SSRF HTTP, L1-L7
workers/          6 worker loops (probe, poller, matcher, stream, delivery, manager) + single-process `all` runner
api/              FastAPI backend (/v1/track, /v1/events/*/feedback, /v1/sources/*/intelligence, /v1/webhooks/*)
sdk/              Zero-dependency TypeScript & async Python plug-in SDKs
web/              React 19 + Vite + Radix UI + TanStack Query control plane UI
alembic/          Postgres 16 database migrations
tests/            Automated backend & frontend tests (pytest + vitest)
```

```powershell
# Backend lint & tests
uv run ruff check .
uv run pytest tests/core tests/workers -q

# Frontend lint, tests & production build
npm --prefix web run lint
npm --prefix web run test
npm --prefix web run build
```

---

## License

Open-sourced under the [MIT License](./LICENSE).
