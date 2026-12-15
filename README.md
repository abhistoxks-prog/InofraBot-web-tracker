<div align="center">

# Inofrabot Web-Tracker

**Self-Learning, Event-Driven Web Monitoring, Smart Domain Mapping & Local Semantic Routing**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Control%20Plane-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React 19](https://img.shields.io/badge/React-19%20%2B%20Radix%20UI-61DAFB?style=flat-square&logo=react&logoColor=black)](https://react.dev/)
[![ONNX Local ML](https://img.shields.io/badge/ONNX-Local%20Self--Learning%20Brain-7C3AED?style=flat-square)](https://onnxruntime.ai/)
[![Docker Ready](https://img.shields.io/badge/Docker-Full%20Stack-2496ED?style=flat-square&logo=docker&logoColor=white)](./docker-compose.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat-square)](./LICENSE)
[![CI](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml)

*Give it a topic prompt and any URL or domain. Its **Manager Agent** picks the cheapest detection layer (`L1–L7`), filters noise with a **local ONNX semantic brain**, learns from every outcome, and delivers matches via **live SSE** and **HMAC-signed webhooks** — with **zero external LLM API cost**.*

[Quick Start](#-quick-start) · [How It Works](#-how-it-works) · [Intelligence Engine](#-self-learning-intelligence-engine) · [Plug-In SDKs](#-plug-into-your-app) · [Configuration](#-configuration-reference)

</div>

---

## Control Plane Preview

<p align="center">
  <img src="./docs/images/auto-track-dashboard.png" alt="Auto-Track Dashboard and Manager Agent" width="100%" />
  <br />
  <em><strong>Auto-Track Workspace</strong> — paste a prompt + URL/domain, set a lookback window, and inspect live detections alongside the non-destructive <strong>Manager Agent</strong>.</em>
</p>

<details>
<summary><strong>More Screenshots</strong> — Semantic Topics, Source Packs &amp; Signed Webhooks</summary>
<br />
<p align="center">
  <img src="./docs/images/topics-create.png" alt="Create Semantic Topic" width="100%" />
  <br />
  <em>Create semantic topics with prompts, required/negative keywords, sensitivity presets, and optional Tier-3 rules.</em>
</p>
<p align="center">
  <img src="./docs/images/packs-and-webhooks.png" alt="Reusable Source Packs and Signed Webhooks" width="100%" />
  <br />
  <em>Bundle sources/domains into reusable packs and register MultiFernet-encrypted HMAC-SHA256 webhooks.</em>
</p>
</details>

---

## Why Inofrabot Web-Tracker?

| Challenge in Traditional Trackers | How Inofrabot Solves It |
|---|---|
| **Slow & Expensive Headless Browsers Everywhere** | **7-Layer Waterfall (`L1 → L7`):** Stops at the cheapest working layer (Webhooks/SSE → Public APIs → RSS/Atom → Gzip Sitemaps → Hidden JSON APIs → HTML Diff → Playwright). |
| **Brittle CSS Selectors Break on Redesigns** | **Self-Healing Re-Probe:** Automatically detects broken extractors or 404s and re-probes for the next working layer without manual intervention. |
| **LLM API Costs Explode at Scale** | **Local-First ONNX Brain:** Embeddings, cross-encoder reranking, optional NLI intent gating, and Rocchio online learning run locally on CPU (`<50ms`, `$0` API quota). |
| **Keyword Filters Miss Opaque Headlines** | **Site DNA + Auto-Peek:** Automatically reads article/filing/paper bodies on thin-snippet sources (`Form 8-K`, `CVE-*`, `v2.4.0`, research preprints) even when keywords aren't in the title. |
| **Static Pollers Waste Bandwidth on Dead Pages** | **Bayesian Bandit + Adaptive Rhythm:** Polls high-signal sources faster (especially at peak UTC hours) and cools down noisy or `304 Not Modified` sources automatically. |

---

## How It Works

```mermaid
flowchart TB
    App["Your App / AI Agent / UI"] -->|"POST /v1/track (Idempotent)"| API["FastAPI Control Plane (/v1/*)"]

    API --> PG[("Postgres 16\nRegistry, Topics, Bandit Stats, Clusters")]
    API --> Redis[("Redis 7 Streams\nJob Queues & Live SSE")]
    API --> Qdrant[("Qdrant Vector DB\nTopic & Section Vectors")]

    Redis --> Probe["Probe Worker\n(Site DNA + 7-Layer Waterfall)"]
    Redis --> Poller["Poller Worker\n(Bandit Adaptive Rhythm)"]
    Redis --> Matcher["Matcher Worker\n(ONNX + NLI + Rocchio + Cluster)"]
    Redis --> Delivery["Delivery Worker\n(HMAC Webhooks + Half-Open Circuit)"]
    Redis --> Manager["Manager Worker\n(30s Audit + Daily Digest)"]

    Delivery -->|"HMAC-SHA256 POST"| Webhook["Your Backend"]
    Webhook -.->|"POST /v1/events/{id}/feedback"| Matcher
```

**In 4 simple steps:**
1. **Intake (`POST /v1/track`):** Pass a prompt and any URL or bare domain. The planner picks `DIRECT_URL` (for feeds/aggregators/sections) or `DOMAIN_MAP` (discovers site sections once and activates only topic-relevant ones).
2. **Probe & Profile:** The probe engine locks onto the cheapest working layer (`L1–L7`) and classifies the source's **Site DNA** (`REGULATORY_FILING`, `OFFICIAL_CHANGELOG`, `RESEARCH_PREPRINT`, `NEWSROOM`, `AGGREGATOR`, `BLOG`).
3. **Adaptive Poll & Semantic Match:** The poller fetches updates, auto-peeks opaque titles, and routes items through **Tier 1 (BGE + Aho-Corasick)** → **Tier 2 (MiniLM + Rocchio Prototypes)** → **Tier 2.5 (Optional Local NLI Gate)** → **StoryCluster** deduplication.
4. **Deliver & Learn:** Matches stream over **SSE** and **HMAC-signed webhooks** (with half-open auto-recovery). Feedback (`USEFUL`/`NOISE`) sharpens topic centroids and source bandit polling in real time.

---

## Core Capabilities

### 1. 7-Layer Capability Waterfall (`L1 → L7`)
| Layer | Method | Best For |
|---|---|---|
| **L1** | Push Webhook / WebSub / Live SSE-WS | Real-time push feeds & streaming APIs |
| **L2** | Curated Public APIs | Hacker News, GitHub Releases, Reddit, ArXiv, SEC EDGAR |
| **L3** | RSS / Atom / JSON Feeds | Blogs, newsrooms, changelogs |
| **L4** | Streaming Gzip / XML Sitemaps | Large sites with `lastmod` timestamps |
| **L5** | Replay-Verified Read-Only XHR / GraphQL | Modern SPAs backed by hidden JSON APIs |
| **L6** | HTML JSON-LD / `PAGE_DIFF` | Static pages & structured metadata |
| **L7** | Headless Playwright Chromium | JS-rendered pages (concurrency-capped, heavy assets blocked, auto-recycled) |

### 2. Self-Learning Intelligence Engine
- **Universal Site DNA & Auto-Peek:** Automatically fetches and extracts full article/abstract text (`trafilatura`, Redis-cached) for opaque professional headlines across finance, legal, security, engineering, and research.
- **Rocchio Online Topic Prototypes (`core/learning/prototypes.py`):** Updates 384-dim `float32` positive/negative topic centroids on every feedback event in `<1ms` on CPU, applying a bounded `±0.12` score margin so topics get sharper without drifting off-intent.
- **Optional Local ONNX NLI Intent Gate (`core/matching/intent_gate.py`):** Zero-API-cost entailment check (`NLI_ENABLED=true`, quantized `nli-deberta-v3-xsmall`) to filter commentary/rumors on narrow event intents. Fails open cleanly when weights are absent.
- **Bayesian Bandit Polling (`core/learning/bandit.py`):** Tracks `Beta(alpha, beta)` precision and UTC publish-hour histograms per source — speeding up high-signal sources and cooling noisy ones without ever starving quiet official newsrooms.

### 3. Production Security & Reliability
- **IP-Pinned SSRF Guard:** Blocks private/loopback/CGNAT/metadata IPs and DNS rebinding across HTTP, Playwright, and WebSockets, with an explicit fail-closed opt-in allowlist (`WEBHOOK_ALLOWED_INTERNAL_HOSTS`) for internal webhook targets.
- **Half-Open Webhook Circuit Breaker:** Automatically probes `CIRCUIT_OPEN` webhooks after `WEBHOOK_CIRCUIT_COOLDOWN_SEC` (default `300s`), plus manual `POST /v1/webhooks/{id}/reset` and `/test` endpoints.
- **Multi-Replica Safe & Non-Destructive:** Postgres `FOR UPDATE SKIP LOCKED` polling leases, `MultiFernet` secret rotation, per-tenant rate limits, and a Manager Agent that never deletes DB data or purges queues automatically.
---

## Quick Start

### Option A — Full Stack in 1 Command (Docker — Recommended)
Requires **Python 3.11+** and **Docker**:

```bash
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
python scripts/setup.py --docker
```

This generates `.env` with fresh random encryption/admin keys (printed once), builds the images, and starts Postgres, Redis, Qdrant, the API, workers, and UI. Open **`http://localhost:8080`** and connect with the printed **Admin API Key**.

### Option B — Laptop / No-Docker (Single-Process Plug-In Mode)
Already have Postgres, Redis, and Qdrant (local or cloud)? Run the entire backend in just **2 processes** sharing DB, Redis, ONNX, and Playwright pools:

```bash
cp .env.example .env          # Fill DATABASE_URL, REDIS_URL, QDRANT_URL, WEBHOOK_ENCRYPTION_KEYS
uv sync && uv run alembic upgrade head
uv run uvicorn api.main:create_app --factory --host 0.0.0.0 --port 8000
uv run python -m workers.runner all
```

### Option C — Local Dev Mode (Hot-Reload UI)
```powershell
python scripts/setup.py          # Generates .env + installs Python, Playwright & Web deps
.\start-backend.ps1 -WithWeb     # Starts infra, migrations, API, workers & Vite UI (:5173)
```

---

## Plug Into Your App

Drop-in clients are ready in [`sdk/`](./sdk/README.md):
- **TypeScript (Zero Dependencies):** [`sdk/ts/inofra-tracker-client.ts`](./sdk/ts/inofra-tracker-client.ts) — native Node `fetch` + `node:crypto` HMAC verifier.
- **Python (Async):** [`sdk/python/client.py`](./sdk/python/client.py) — async `httpx` client + HMAC verifier.

<details>
<summary><strong>API &amp; SDK Examples</strong> — Track, Batch Track, Feedback Loop, SSE &amp; Webhooks</summary>

#### 1. Start Tracking (Idempotent + Batch)
```bash
curl -X POST http://localhost:8000/v1/track \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Idempotency-Key: stream:ai-launches:hn" \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Track new AI model releases and safety evaluations",
    "target": "https://news.ycombinator.com/",
    "lookback_hours": 24,
    "mode": "AUTO"
  }'
```
Use `POST /v1/track/batch` to register up to 25 targets in one request with per-item error isolation.

#### 2. Report Feedback for Autonomous Learning
```bash
curl -X POST http://localhost:8000/v1/events/<event_id>/feedback \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"feedback_type": "USEFUL", "origin": "PIPELINE_AUTO", "reason": "published"}'
```
Inspect learned source metrics anytime via `GET /v1/sources/<source_id>/intelligence`.

#### 3. Stream Matches in Real Time (SSE)
1. Request a single-use ticket: `POST /v1/events/ticket` (Bearer auth).
2. Subscribe: `new EventSource("/v1/events/stream?ticket=<ticket>")` and listen for `event: match`.

#### 4. Verify Outbound Webhooks
Every webhook POST includes `X-Inofra-Timestamp` and `X-Inofra-Signature` (`sha256=<hex>` over `"{timestamp}.{raw_body}"`):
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

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | Yes | `postgresql+asyncpg://...` | Async Postgres 16 connection string |
| `REDIS_URL` | Yes | `redis://localhost:6379/0` | Redis 7 Streams & cache URL |
| `QDRANT_URL` | Yes | `http://localhost:6333` | Qdrant vector DB endpoint |
| `WEBHOOK_ENCRYPTION_KEYS` | Yes | — | Comma-separated Fernet keys (`MultiFernet` rotation) |
| `BOOTSTRAP_ADMIN_API_KEY` | Recommended | — | Initial admin Bearer key created on startup |
| `AUTH_MODE` | No | `standalone` | `standalone` (Bearer keys) or `gateway` (HMAC headers) |
| `NLI_ENABLED` / `NLI_MODEL_DIR` | Optional | `false` / `""` | Local ONNX NLI intent gate (fails open if unset) |
| `GEMINI_API_KEY` | Optional | `""` | Optional Tier-3 LLM verifier for `complex_rule` topics |
| `WEBHOOK_CIRCUIT_COOLDOWN_SEC` | No | `300` | Half-open auto-recovery cooldown for `CIRCUIT_OPEN` webhooks |
| `WEBHOOK_ALLOWED_INTERNAL_HOSTS` | No | `""` | Opt-in allowlist (e.g. `localhost,backend`) for internal webhooks |
| `PLAYWRIGHT_MAX_CONCURRENT_PAGES` | No | `4` | Max concurrent L7 Chromium renders |
| `CORS_ORIGINS` | No | `http://localhost:5173` | Comma-separated allowed frontend origins |

---

## Project Structure & Testing

```text
core/             Domain models, Site DNA, Rocchio/Bandit learning, semantic router, Manager Agent, ports
integrations/     Postgres repos, Redis Streams, Qdrant, ONNX ML (embed/rerank/NLI), Playwright, SSRF HTTP, L1-L7
workers/          6 worker loops (probe, poller, matcher, stream, delivery, manager) + single-process `all` runner
api/              FastAPI Control Plane (/v1/track, /v1/events/*/feedback, /v1/sources/*/intelligence, /v1/webhooks/*)
sdk/              Zero-dependency TypeScript & async Python plug-in SDKs with HMAC verification
web/              React 19 + Vite + Radix UI + TanStack Query control plane UI
alembic/          Postgres 16 database migrations
tests/            Unit, API, worker, and integration test suites (pytest + vitest)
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
