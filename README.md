<div align="center">

# Inofrabot Web-Tracker

**Track any website for updates in real time — smarter, cheaper, and self-learning.**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React 19](https://img.shields.io/badge/React-19%20%2B%20Radix%20UI-61DAFB?style=flat-square&logo=react&logoColor=black)](https://react.dev/)
[![Local AI](https://img.shields.io/badge/Local%20AI-Zero%20API%20Cost-7C3AED?style=flat-square)](https://onnxruntime.ai/)
[![Docker Ready](https://img.shields.io/badge/Docker-Full%20Stack-2496ED?style=flat-square&logo=docker&logoColor=white)](./docker-compose.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat-square)](./LICENSE)
[![CI](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml)

*Tell Inofrabot what you care about in plain English and give it any website. It finds the fastest way to watch each site, filters out noise using local AI on your own machine, learns from every update, and sends real-time alerts to your app or dashboard.*

[Quick Start](#-quick-start) · [Why It's Special](#-why-inofrabot) · [How It Works](#-how-it-works) · [Source Registry](#-smart-source-registry) · [Plug Into Your App](#-connect-your-app)

</div>

---

## Preview

<p align="center">
  <img src="./docs/images/auto-track-dashboard.png" alt="Auto-Track Workspace" width="100%" />
  <br />
  <em><strong>Auto-Track Workspace</strong> — type what you want to follow, add websites, and watch live updates roll in.</em>
</p>

<details>
<summary><strong>More Screenshots</strong> — Updates Feed &amp; Topic Editor</summary>
<br />
<p align="center">
  <img src="./docs/images/updates-feed.png" alt="Detected Updates Feed" width="100%" />
  <br />
  <em><strong>Updates Feed</strong> — every matched update with its source website, timestamp, headline, and direct link.</em>
</p>
<p align="center">
  <img src="./docs/images/topic-detail-modal.png" alt="Topic Detail and Multi-Source Editor" width="100%" />
  <br />
  <em><strong>Topic Editor</strong> — manage watched websites, keywords, and sensitivity for any topic in one place.</em>
</p>
</details>

---

## Why Inofrabot?

Most web trackers either **open a slow browser for every page**, **break whenever a website changes its design**, or **burn money calling paid AI APIs** to filter results.

Inofrabot solves all three out of the box:

| Ordinary Trackers | Inofrabot Web-Tracker |
|---|---|
| Open a heavy browser for every website | **Tries 7 faster methods first** (RSS, public APIs, sitemaps, page data) and only opens a browser when a site truly needs JavaScript. |
| Break when a site updates its layout | **Heals itself automatically** — if one method stops working, it re-checks the site and switches to another working method. |
| Miss updates unless exact keywords appear | **Understands meaning locally** (`$0` AI API cost) and **reads the full article** whenever a headline is short or unclear. |
| Poll the same URL over and over for each user | **Shared Source Registry** checks each website once and delivers matching updates to every interested topic. |
| Treat every website the same | **Learns over time** — checks high-signal, active websites faster and slows down on noisy or quiet pages. |

---

## How It Works

```mermaid
flowchart TB
    App["Your App / Dashboard / AI Agent"] -->|"1. Add Topic + Website"| API["FastAPI Control Plane"]

    API --> DB[("Postgres + Redis + Qdrant\nShared Source Registry & Queues")]

    DB --> Probe["Site Checker\n(Picks fastest method + Site Type)"]
    DB --> Poller["Smart Fetcher\n(Adaptive schedule + No-flood baseline)"]
    DB --> Matcher["Local AI Filter\n(Reads body if needed + Groups duplicates)"]
    DB --> Delivery["Alert Sender\n(Live stream + Signed Webhooks)"]

    Delivery -->|"2. Instant Update"| Webhook["Your App / Webhook"]
    Webhook -.->|"3. Useful or Noise?"| Matcher
```

### What happens behind the scenes?
1. **You give it a goal and a website:** For example, *"New AI model releases"* on `openai.com` or `news.ycombinator.com`.
2. **It picks the smartest way to watch:** Instead of blindly scraping HTML, it checks if the site has a live stream, public API, RSS feed, or sitemap first — falling back to a headless browser only when needed.
3. **No first-day alert flood:** On the very first check, it remembers old posts silently so you aren't spammed with 500 old links, while still showing recent updates inside your chosen lookback window (e.g. last 24 hours).
4. **It reads before judging:** If a headline is vague (like *"Form 8-K"*, *"Release v2.4.0"*, or a technical paper title with no obvious keyword), Inofrabot automatically opens the link, reads the body, and checks if it actually matches your topic.
5. **It gets smarter every day:** Every **Useful** or **Noise** signal (from your app's pipeline or a user click) teaches Inofrabot which topics look right and which websites actually deliver high-value updates.

---

## Smart Source Registry

Inofrabot doesn't just save a list of URLs — it builds a **living profile for every website** it watches:

- **Watch Once, Share Everywhere:** If 50 users or topics watch the same website, Inofrabot only checks it **once** and routes each update to the right topics.
- **Whole-Domain Discovery (`DOMAIN_MAP`):** Give it just `company.com`. Inofrabot maps out the site's sections once (like `/news`, `/careers`, `/docs`) and **only watches the sections relevant to your topic**, leaving the rest asleep so zero bandwidth is wasted.
- **Knows What Kind of Site It Is:** Automatically tags sources as *Newsroom*, *Changelog / Releases*, *Regulatory Filing* (SEC, FDA, CISA), *Research Preprint*, *Aggregator*, or *Blog* — so it knows when to read deeper into a post.
- **Tracks Site Speed & Quality:** Remembers how often each site updates, skips unchanged pages cleanly (`304 Not Modified`), and tracks which hours of the day a site usually publishes.
- **Reusable Source Packs:** Group trusted websites into packs (e.g. *"AI Labs"*, *"Cybersecurity Advisories"*) so new topics can subscribe in one click.

---

## Extraordinary Capabilities

- **7-Step Smart Detection (`L1 → L7`):** Live Webhooks/Streams → Public APIs (HN, GitHub, Reddit, ArXiv, SEC) → RSS/Atom/JSON Feeds → XML Sitemaps → Hidden JSON/GraphQL APIs → HTML Changes → Headless Playwright Browser.
- **100% Local AI Filtering (`$0` API Bill):** Runs fast local AI models on your CPU (`<50ms` per item) for semantic matching, duplicate story grouping, and optional intent checking — no OpenAI/Groq key required. *(Optional Gemini key supported only if you write custom complex rules.)*
- **Auto-Healing & Rate-Limit Friendly:** Respects `robots.txt` and server `Retry-After` headers. If a site changes layout or breaks, it automatically re-probes for a new working method.
- **Built-In Safety & Reliability:** Blocks unsafe private/internal URLs (SSRF protection), signs outbound webhooks with HMAC-SHA256, and automatically recovers paused webhooks after a cooldown.
- **Runs Anywhere:** Run the full stack with Docker in 1 command, or run it lightly on a laptop in just 2 processes with no Docker needed.

---

## Quick Start

### Option A — One-Command Docker Setup (Recommended)
Requires **Python 3.11+** and **Docker**:

```bash
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
python scripts/setup.py --docker
```

This generates fresh security keys, builds the containers, and starts everything. Open **`http://localhost:8080`** and connect with the API key printed in your terminal.

### Option B — Lightweight Laptop / No-Docker Setup
Already have Postgres, Redis, and Qdrant (local or cloud)? Run the entire backend in **2 simple commands**:

```bash
cp .env.example .env          # Add DATABASE_URL, REDIS_URL, QDRANT_URL, WEBHOOK_ENCRYPTION_KEYS
uv sync && uv run alembic upgrade head
uv run uvicorn api.main:create_app --factory --host 0.0.0.0 --port 8000
uv run python -m workers.runner all
```

### Option C — Local Development (With Hot-Reload UI)
```powershell
python scripts/setup.py          # Creates .env and installs Python, Playwright & Web dependencies
.\start-backend.ps1 -WithWeb     # Starts backend + UI at http://localhost:5173
```

---

## Connect Your App

Drop-in clients are ready in [`sdk/`](./sdk/README.md):
- **TypeScript / Node.js (Zero Dependencies):** [`sdk/ts/inofra-tracker-client.ts`](./sdk/ts/inofra-tracker-client.ts)
- **Python (Async):** [`sdk/python/client.py`](./sdk/python/client.py)

<details>
<summary><strong>API &amp; Webhook Examples</strong> — Track Sites, Batch Sync, Send Feedback &amp; Verify Webhooks</summary>

#### 1. Start Tracking a Website
```bash
curl -X POST http://localhost:8000/v1/track \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Idempotency-Key: track-ai-hn" \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Track new AI model releases",
    "target": "https://news.ycombinator.com/",
    "lookback_hours": 24
  }'
```
Need to add many sites at once? Send up to 25 targets in one call using `POST /v1/track/batch`.

#### 2. Teach the Tracker (Feedback Loop)
```bash
curl -X POST http://localhost:8000/v1/events/<event_id>/feedback \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"feedback_type": "USEFUL"}'
```
Check what the tracker has learned about any source via `GET /v1/sources/<source_id>/intelligence`.

#### 3. Verify Signed Webhooks
Every webhook delivery includes `X-Inofra-Timestamp` and `X-Inofra-Signature` (`sha256=<hex>`):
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
| `DATABASE_URL` | Yes | `postgresql+asyncpg://...` | Postgres 16 connection string |
| `REDIS_URL` | Yes | `redis://localhost:6379/0` | Redis URL for queues and live updates |
| `QDRANT_URL` | Yes | `http://localhost:6333` | Qdrant vector database URL |
| `WEBHOOK_ENCRYPTION_KEYS` | Yes | — | Key(s) used to encrypt stored webhook secrets |
| `BOOTSTRAP_ADMIN_API_KEY` | Recommended | — | Initial admin API key created on startup |
| `AUTH_MODE` | No | `standalone` | `standalone` (API keys) or `gateway` (trusted proxy headers) |
| `NLI_ENABLED` / `NLI_MODEL_DIR` | Optional | `false` / `""` | Enable extra local intent filtering (optional) |
| `GEMINI_API_KEY` | Optional | `""` | Optional Gemini key for custom complex rules |
| `WEBHOOK_CIRCUIT_COOLDOWN_SEC` | No | `300` | Seconds before retrying a paused failing webhook |
| `WEBHOOK_ALLOWED_INTERNAL_HOSTS` | No | `""` | Allowlist (e.g. `localhost,backend`) for local/internal webhooks |
| `PLAYWRIGHT_MAX_CONCURRENT_PAGES` | No | `4` | Max browser tabs open at once |
| `CORS_ORIGINS` | No | `http://localhost:5173` | Allowed frontend origins |

---

## Project Structure & Testing

```text
core/             Core tracking logic, local AI matching, adaptive scheduling & self-learning
integrations/     Postgres, Redis, Qdrant, local AI models, Playwright browser & site adapters
workers/          Background workers + single-process `all` runner
api/              FastAPI backend endpoints
sdk/              TypeScript & Python client SDKs
web/              React 19 web dashboard
alembic/          Database migrations
tests/            Automated backend & frontend tests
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

---

<div align="center">
  <sub>If Inofrabot Web-Tracker saves you time or API costs, consider giving it a ⭐ on GitHub!</sub>
</div>
