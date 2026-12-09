# Inofra Web-Tracker

**Real-time web change detection & semantic topic tracking.**  
Give Inofra a topic (e.g. *"OpenAI model releases"*) and a URL or domain (e.g. `https://news.ycombinator.com/` or `openai.com`). The **Manager Agent** automatically picks the best tracking strategy, probes the cheapest reliable detection layer (`L1 → L7`), filters updates through a **local ONNX 3-tier semantic brain**, and streams matching page URLs live to your dashboard and webhooks.

---

## How It Works (Plain English)

```text
  You / Your App
       │  POST /v1/track  { prompt, target, lookback_hours }
       ▼
  ┌──────────────────────────────────────────────────────────┐
  │  Manager Agent (Zero-Quota Deterministic Supervisor)     │
  │  • Plans strategy: Direct URL Probe vs. Domain Mapping   │
  │  • Audits workers, queues, DLQs & degraded sources (30s) │
  │  • Generates 24h Daily Digest & Incident reports         │
  └──────────────┬───────────────────────────┬───────────────┘
                 │                           │
                 ▼                           ▼
      ┌────────────────────┐      ┌────────────────────┐
      │ 7-Layer Waterfall  │      │ 3-Tier ONNX Brain  │
      │ L1 Push / WebSub   │─────▶│ 1. Aho-Corasick +  │
      │ L2 Curated APIs    │      │    Qdrant 384-d    │
      │ L3 RSS / Atom      │      │ 2. ONNX Reranker   │
      │ L4 XML Sitemaps    │      │ 3. Optional Gemini │
      │ L5 Hidden XHR API  │      └─────────┬──────────┘
      │ L6 HTML Diff       │                │
      │ L7 Playwright      │                ▼
      └────────────────────┘     Live SSE Feed + Signed Webhooks
```

---

## Quick Local Setup (5 Steps)

**Prerequisites:** Python 3.11+, [`uv`](https://docs.astral.sh/uv/), Node 20+, Docker Desktop.

### 1. Clone & Configure `.env`
```powershell
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
Copy-Item .env.example .env
```
Generate a Fernet encryption key and set your admin key in `.env`:
```powershell
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```
Paste that into `WEBHOOK_ENCRYPTION_KEYS=` and set a strong `BOOTSTRAP_ADMIN_API_KEY=` in `.env`.

### 2. Install Dependencies
```powershell
uv sync --dev
uv run playwright install chromium
npm --prefix web install
```

### 3. Start Everything in One Command
```powershell
.\start-backend.ps1 -WithWeb
```
This boots **Postgres 16, Redis 7, and Qdrant** in Docker, runs Alembic migrations, and launches the API, all 6 workers (`probe`, `poller`, `matcher`, `stream`, `delivery`, `manager`), and the React UI.

Open **`http://localhost:5173`**, paste your `BOOTSTRAP_ADMIN_API_KEY`, and click **Connect**.

---

## Cloud / Production Deployment

Run the full containerized stack (`api`, `web` Nginx UI, all workers, Postgres, Redis, Qdrant) with:

```bash
docker compose --profile full config --quiet
docker compose --profile full up -d --build
```

- **Web UI:** `http://<your-host>:8080` (Nginx proxies `/v1/`, `/health`, `/metrics` to `api:8000` with SSE buffering disabled).
- **Health Checks:** Every worker publishes Redis heartbeats and has Docker `healthcheck` + `restart: unless-stopped`.
- **Security:** Outbound HTTP and webhooks use IP-pinned SSRF protection, WebSub fails closed without an HMAC secret, and webhook secrets are encrypted at rest with `MultiFernet`.

---

## Integrate Into Your Own App or Agent

### 1. Start Tracking in One API Call
```bash
curl -X POST http://localhost:8000/v1/track \
  -H "Authorization: Bearer YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "prompt": "Track new AI model launches and benchmark releases",
    "target": "https://news.ycombinator.com/",
    "lookback_hours": 24
  }'
```

### 2. Receive Real-Time Detections
- **Live SSE Stream (Browser / App):**
  1. `POST /v1/events/ticket` → returns a single-use `ticket`.
  2. Connect `EventSource("/v1/events/stream?ticket=...")` and listen for `event: match`.
- **Signed Outbound Webhooks (Server-to-Server):**
  Register a URL via `POST /v1/webhooks` — Inofra signs every delivery with `X-Inofra-Signature` (HMAC-SHA256) and `X-Inofra-Timestamp`, backed by retries and a circuit breaker.
- **Manager Supervision & Daily Digest:**
  - `GET /v1/manager/status` — worker, queue, DLQ, and source health snapshot.
  - `GET /v1/manager/report` — 24h summary of active topics, detections, and open incidents.

---

## Running Tests & Quality Checks

```powershell
# Backend lint + unit tests
uv run ruff check core integrations workers api tests
uv run pytest tests/core tests/api tests/workers -q

# Frontend lint, unit tests & production build
npm --prefix web run lint
npm --prefix web run test
npm --prefix web run build
```
