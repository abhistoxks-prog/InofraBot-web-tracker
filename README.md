<div align="center">

# Inofrabot Web-Tracker

**Track any website for updates in real time — without paying for expensive AI APIs.**

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-Backend-009688?style=flat-square&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React 19](https://img.shields.io/badge/React-19%20%2B%20Radix%20UI-61DAFB?style=flat-square&logo=react&logoColor=black)](https://react.dev/)
[![Local AI](https://img.shields.io/badge/Local%20AI-Zero%20API%20Cost-7C3AED?style=flat-square)](https://onnxruntime.ai/)
[![Docker Ready](https://img.shields.io/badge/Docker-Full%20Stack-2496ED?style=flat-square&logo=docker&logoColor=white)](./docker-compose.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg?style=flat-square)](./LICENSE)
[![CI](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/abhistoxks-prog/InofraBot-web-tracker/actions/workflows/ci.yml)

*Tell Inofrabot what you want to follow and which websites to watch. It automatically finds the fastest way to check each site, filters out irrelevant noise using local AI on your own machine, and sends matching updates straight to your dashboard, app, or AI agent.*

[Quick Start](#-quick-start) · [How It Works](#-how-it-works) · [Key Features](#-key-features) · [Connect Your App](#-connect-your-app-or-ai-agent) · [Configuration](#-configuration-reference)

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

## Why Use Inofrabot Web-Tracker?

| Common Problem | How Inofrabot Solves It |
|---|---|
| **Browser scrapers are slow and heavy** | **Smart 7-Step Detection:** Always picks the lightest, fastest method first (live feeds, public APIs, RSS, sitemaps, or page data) and only opens a headless browser when a site truly requires JavaScript. |
| **Scrapers break when a site updates its layout** | **Self-Healing Checks:** If a method stops working or returns errors, Inofrabot automatically re-checks the site and switches to another working method. |
| **AI filtering costs add up fast** | **100% Local AI Matching:** Runs lightweight AI models locally on your CPU (`<50ms` per item, `$0` external API cost) to understand meaning, not just exact keywords. |
| **Vague headlines get missed** | **Auto-Peek:** When a headline is short or unclear (like release numbers or filings), Inofrabot reads the full page body before deciding if it matches your topic. |
| **Checking dead pages wastes bandwidth** | **Adaptive Scheduling:** Checks active websites more often during busy hours and slows down on quiet pages that rarely change. |

---

## How It Works

```mermaid
flowchart TB
    App["Web App / Your AI Agent"] -->|"Add Topic & Websites"| API["FastAPI Backend"]

    API --> PG[("Postgres 16\nTopics, Websites, Matches")]
    API --> Redis[("Redis 7\nLive Stream & Job Queues")]
    API --> Qdrant[("Qdrant\nTopic Search Index")]

    Redis --> Probe["Site Checker\n(Finds best way to watch)"]
    Redis --> Poller["Fetcher\n(Checks for new posts)"]
    Redis --> Matcher["AI Matcher\n(Filters & groups stories)"]
    Redis --> Delivery["Notifier\n(Webhooks & Live Updates)"]
    Redis --> Manager["Health Monitor\n(Checks system status)"]

    Delivery -->|"Real-time Notification"| Webhook["Your App / Webhook"]
    Webhook -.->|"Useful / Not relevant"| Matcher
```

**In 4 simple steps:**
1. **Add a topic and websites:** Describe what you want to follow (for example, *"New AI model releases"*) and add one or more website URLs or domains.
2. **Automatic site setup:** Inofrabot checks each website and picks the fastest, most reliable way to watch it for new posts.
3. **Smart filtering:** As new pages are published, local AI models filter out unrelated noise, group duplicate stories together, and learn from your `Useful` / `Not relevant` feedback.
4. **Instant delivery:** Matching pages appear immediately in your **Updates** feed and can also be sent to your app or AI agent via live stream or webhooks.

---

## Key Features

### 1. Finds the Best Way to Watch Any Site
Instead of forcing every website through a slow browser, Inofrabot tries faster methods first:
1. **Live Push & Streams** (Webhooks, WebSub, WebSockets)
2. **Public APIs** (Hacker News, GitHub Releases, Reddit, ArXiv, SEC)
3. **RSS / Atom / JSON Feeds** (blogs, newsrooms, changelogs)
4. **XML Sitemaps** (large sites with update timestamps)
5. **Site Data Endpoints** (JSON/GraphQL APIs used by modern web apps)
6. **Page Change Detection** (HTML & structured metadata)
7. **Headless Browser (Playwright)** (for JavaScript-heavy sites)

### 2. Learns From Your Feedback
- Clicking **Useful** or **Not relevant** on an update teaches the matcher what you actually care about—making future alerts more accurate without manual rule tuning.
- Active websites are checked more frequently, while quiet sites are checked gently so you don't get rate-limited.

### 3. Built-In Safety & Reliability
- **SSRF Protection:** Blocks unsafe internal or private network URLs across HTTP, browser, and WebSocket checks.
- **Automatic Webhook Recovery:** Pauses failing webhook endpoints and automatically tests them again after a cooldown period.
- **Multi-Worker Safe:** Designed so multiple background workers never double-check the same website at the same time.

---

## Quick Start

### Option A — Full Stack with Docker (Recommended)
Requires **Python 3.11+** and **Docker**:

```bash
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
python scripts/setup.py --docker
```

This creates your `.env` file with fresh security keys, builds the containers, and starts the database, backend, workers, and UI.

### Option B — Run Without Docker
If you already have Postgres, Redis, and Qdrant running (local or cloud):

```bash
cp .env.example .env          # Add your DATABASE_URL, REDIS_URL, QDRANT_URL, WEBHOOK_ENCRYPTION_KEYS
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
- **TypeScript / Node.js:** [`sdk/ts/inofra-tracker-client.ts`](./sdk/ts/inofra-tracker-client.ts)
- **Python (Async):** [`sdk/python/client.py`](./sdk/python/client.py)

<details>
<summary><strong>API &amp; Webhook Examples</strong> — Track Websites, Send Feedback &amp; Verify Webhooks</summary>

#### 1. Start Tracking via API
```bash
curl -X POST http://localhost:8000/v1/track \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Track new AI model releases",
    "target": "https://news.ycombinator.com/",
    "lookback_hours": 24
  }'
```

#### 2. Send Feedback
```bash
curl -X POST http://localhost:8000/v1/events/<event_id>/feedback \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"feedback_type": "USEFUL"}'
```

#### 3. Verify Webhook Signatures
Every webhook request includes `X-Inofra-Timestamp` and `X-Inofra-Signature` (`sha256=<hex>`):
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
| `REDIS_URL` | Yes | `redis://localhost:6379/0` | Redis URL for job queues and live updates |
| `QDRANT_URL` | Yes | `http://localhost:6333` | Qdrant vector database URL |
| `WEBHOOK_ENCRYPTION_KEYS` | Yes | — | Encryption key(s) for stored webhook secrets |
| `BOOTSTRAP_ADMIN_API_KEY` | Recommended | — | Default API key created on startup |
| `AUTH_MODE` | No | `standalone` | `standalone` (API keys) or `gateway` (proxy headers) |
| `GEMINI_API_KEY` | Optional | `""` | Optional Gemini key for complex rule checks |
| `PLAYWRIGHT_MAX_CONCURRENT_PAGES` | No | `4` | Max browser tabs open at once |
| `CORS_ORIGINS` | No | `http://localhost:5173` | Allowed frontend URLs |

---

## Project Structure & Testing

```text
core/             Core tracking logic, topic matching, and health checks
integrations/     Database, Redis, Qdrant, local AI models, browser & feed fetchers
workers/          Background workers that check sites, match updates, and send alerts
api/              FastAPI backend endpoints
sdk/              TypeScript & Python client SDKs
web/              React 19 web app UI
alembic/          Database schema migrations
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
