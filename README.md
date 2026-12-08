# Inofra Web-Tracker Engine

An event-driven web monitoring and semantic topic-routing engine. Instead of polling every page on the internet with a slow headless browser, Inofra **maps a domain once**, picks the **cheapest reliable detection layer** (from live push/WebSub/SSE/WebSockets down to curated APIs, RSS/Atom feeds, streaming sitemaps, read-only XHR APIs, HTML diffs, or Playwright), and routes every new sighting through a **local ONNX 3-tier semantic brain** into real-time SSE radar feeds and HMAC-signed webhooks.

---

## How the System Fits Together (Plain-English Tour)

Think of Inofra like a modern newsroom with specialized desks connected by conveyor belts (**Redis Streams**):

```text
                       +-------------------------------------+
                       |  React Radar UI (web/, port 5173)   |
                       |  • Radar Feed (Live SSE + Feedback) |
                       |  • Topics & Source Packs Manager    |
                       |  • Domain Map & 7-Layer Inspector   |
                       |  • Source Health & DLQ Console      |
                       +------------------+------------------+
                                          | REST + single-use SSE ticket
                                          v
                       +-------------------------------------+
                       |  Control Plane API (api/, :8000)    |
                       |  FastAPI · Bearer / Gateway HMAC    |
                       |  /health · /metrics · /v1/*         |
                       +--+---------------+---------------+--+
                          |               |               |
         +----------------+               |               +----------------+
         v                                v                                v
+------------------+           +--------------------+           +--------------------+
|  Postgres 16     |           |  Redis 7 Streams   |           |  Qdrant (v1.13.4)  |
|  Tenants, Topics,|           |  probe_jobs        |           |  inofra_topics     |
|  Domains, Sources|           |  raw_sightings     |           |  inofra_domain_    |
|  SeenItems,      |           |  scrape_triggers   |           |    sections        |
|  StoryClusters   |           |  match_events +DLQ |           |  (384-d vectors)   |
+------------------+           +---------+----------+           +--------------------+
                                         |
      +----------------+-----------------+-----------------+----------------+
      |                |                 |                 |                |
      v                v                 v                 v                v
+-----------+   +-------------+   +-------------+   +------------+   +--------------+
|  probe    |   |   poller    |   |   matcher   |   |   stream   |   |   delivery   |
|  worker   |   |   worker    |   |   worker    |   |   worker   |   |    worker    |
+-----------+   +-------------+   +-------------+   +------------+   +--------------+
Maps domains    Adaptive polls    3-tier routing:   Claims L1 SSE/   Sends signed
once & runs     + Poll #1 base-   Aho-Corasick +    WS feeds via     HMAC webhooks
7-layer auto-   line (no flood)   Qdrant bi-encoder fenced Redis     with retries &
discovery       + frontier diffs  + ONNX reranker   leases           circuit breaker
                                  + Gemini Tier-3
                                  + StoryCluster
```

### Key Ideas Behind the Design
1. **Hexagonal Architecture (`core/` vs. `integrations/`):**
   - `core/` holds pure domain rules (URL normalization, probing policy, domain mapping, semantic routing, story clustering) and speaks to the outside world only through **Ports** (`typing.Protocol` interfaces in `core/ports/`).
   - `integrations/` holds real **Adapters** (Postgres, Redis Streams, Qdrant, ONNX `fastembed`, Playwright, SSRF-pinned HTTP, Gemini, webhooks). This lets you swap any external service without rewriting core logic.
2. **Zero-Waste `DORMANT ↔ ACTIVE` Section Activation:**
   - When you map a bare domain (like `tsmc.com`), Inofra discovers its sections (`/news`, `/investors`, `/careers`) once. Only sections semantically relevant to an active topic become `ACTIVE` and get polled; `/careers` stays `DORMANT` with zero polls.
3. **7-Layer Capability Waterfall (`L1 → L7`):**
   - **L1** Push Webhook / WebSub / Live SSE-WS → **L2** Curated APIs (HN, GitHub, Reddit, ArXiv, SEC EDGAR) → **L3** RSS/Atom/JSON Feeds → **L4** Streaming XML/Gzip Sitemaps → **L5** Replay-Verified Read-Only XHR/GraphQL → **L6** HTML JSON-LD / `PAGE_DIFF` → **L7** Headless Playwright Chromium.
4. **IP-Pinned SSRF Protection Everywhere:**
   - Outbound HTTP requests and webhooks resolve DNS once, block private/loopback/CGNAT/metadata IPs (including IPv4-mapped IPv6), pin the TCP/TLS socket to that validated IP, and re-verify redirects—preventing DNS rebinding attacks.
5. **Atomic 1× `ScrapeTriggerEvent` & Race-Free Clustering:**
   - If Hacker News and Reuters report the same URL, a Redis Lua script guarantees downstream scrapers receive **strictly 1** `ScrapeTriggerEvent`, while Postgres advisory locks serialize `StoryCluster` updates into 1 `NEW_STORY` + 1 `STORY_CORROBORATED`.

---

## Project Layout

```text
core/             Pure domain models, config, telemetry, ports, probing, mapping, routing, clustering
integrations/     Real Postgres, Redis Streams, Qdrant, ONNX, Playwright, Gemini, HTTP/SSRF, Webhook adapters
workers/          5 worker loops + unified CLI entrypoint (`workers/runner.py`)
api/              Lean FastAPI Control Plane (`/v1/*`, `/health`, `/metrics`, SSE tickets)
web/              React 19 + Vite + TypeScript + Tailwind Control Plane UI
alembic/          Database migrations (Postgres 16)
tests/            Unit tests (`tests/fakes/`) & live infra/ONNX/API/E2E integration tests
```

---

## Local Development Workflow (`--profile infra` + `uv`)

Ideal for laptops (11–16 GB RAM): **Postgres, Redis, and Qdrant** run in Docker while Python API/workers and Vite run natively with all caches pinned inside `D:\web-tracker\.cache\`.

### 1. Set Cache & Docker Environment (PowerShell)
```powershell
$env:UV_CACHE_DIR = "D:\web-tracker\.cache\uv"
$env:PLAYWRIGHT_BROWSERS_PATH = "D:\web-tracker\.cache\playwright"
$env:FASTEMBED_CACHE_PATH = "D:\web-tracker\.cache\fastembed"
$env:PATH = "C:\Users\ABHINAY\AppData\Local\Programs\DockerDesktop\resources\bin;" + $env:PATH
```

### 2. Install Dependencies & Browser
```powershell
uv sync --dev
uv run playwright install chromium
npm --prefix web install
```

### 3. Configure `.env`
Copy `.env.example` to `.env` and populate at least `WEBHOOK_ENCRYPTION_KEYS` (a valid Fernet key) and `BOOTSTRAP_ADMIN_API_KEY`:
```powershell
Copy-Item .env.example .env
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 4. Boot Infrastructure & Migrate Database
```powershell
docker compose --profile infra up -d
uv run alembic upgrade head
```

### 5. Run the API, Workers, and UI Locally
Open separate terminals (with the same cache env vars and `.env` loaded):
```powershell
# Terminal 1: FastAPI Control Plane
uv run uvicorn api.main:create_app --factory --host 127.0.0.1 --port 8000

# Terminals 2–6: Workers (start whichever roles you need)
uv run python -m workers.runner probe
uv run python -m workers.runner poller
uv run python -m workers.runner matcher
uv run python -m workers.runner stream
uv run python -m workers.runner delivery

# Terminal 7: React Control Plane UI (proxies /v1, /health, /metrics to :8000)
npm --prefix web run dev
```
Open `http://localhost:5173`, paste your `BOOTSTRAP_ADMIN_API_KEY` into the header key box, and click **Connect**.

### 6. Run Tests & Linting
```powershell
uv run pytest -v
uv run ruff check core integrations workers api tests
npm --prefix web run build
```

---

## Full Production Stack (`--profile full`)

`Dockerfile.backend` builds three specialized Python targets so lightweight services never carry Chromium or ML caches:
- **`slim`**: `api`, `stream_worker`, `delivery_worker`
- **`ml`**: `matcher_worker` (shares `fastembed_cache` volume for ONNX models)
- **`browser`**: `probe_worker`, `poller_worker` (Chromium + `shm_size: 1gb` + `init: true`)

`Dockerfile.web` compiles `web/dist` with Node and serves it via Nginx (`:8080 -> :80`), proxying `/v1/`, `/health`, and `/metrics` to `api:8000` with buffering disabled for live SSE streams.

```powershell
# Validate compose configuration
docker compose --profile full config --quiet

# Build and start the full stack
docker compose --profile full up -d --build
```

---

## Extending Inofra: Adding New Adapters

Because `core/` depends only on `typing.Protocol` interfaces in `core/ports/`, adding a new integration never requires modifying `core/`.

### 1. Add a New L2 Curated Public API Adapter
1. Create or extend an adapter class implementing `SourceAdapterProtocol` (`core/ports/discovery.py`) in `integrations/source_adapters/` (for example, `l2_apis.py` or a new module).
2. Implement `layer = DetectionLayer.L2_PUBLIC_API`, `async def probe(self, url, *, tracking_mode_hint=..., extra_context=None) -> ProbeAttempt`, and `async def fetch_items(self, source) -> tuple[list[RawItem], dict[str, Any]]`.
3. Route all HTTP calls through the injected `HttpClientPort` (`SSRFHttpClient`) and enforce any compliance headers (such as `User-Agent`).
4. Register it in `integrations/source_adapters/registry.py` (`build_default_adapters`).

### 2. Add a New Tier-3 LLM Verifier Adapter
1. Implement `LLMVerifierPort` (`core/ports/llm.py`) in `integrations/llm/` (e.g., `integrations/llm/anthropic_or_local.py`).
2. Implement `async def verify_complex_rule(self, *, tenant_id, daily_quota, topic_prompt, complex_rule, item_title, item_text) -> LLMVerificationResult`.
3. Enforce a hard timeout, structured JSON parsing, per-tenant quota accounting via `QueuePort.incr_with_ttl`, and **fail-closed** behavior (`matched=False, failed_closed=True`) on errors.
4. Wire your new adapter into `workers/runner.py` inside the `matcher` role builder.

### 3. Add a New Queue / Event Bus Adapter
1. Implement `QueuePort` and `DistributedLeasePort` (`core/ports/queue.py`) in `integrations/queue/` (e.g., NATS JetStream or Kafka).
2. Preserve all guarantees required by `core/`: consumer-group `ack` + `reclaim_stalled` + DLQ routing, atomic `claim_and_publish_scrape_trigger` deduplication, `incr_with_ttl`, keyword version invalidation pub/sub, and per-tenant SSE pub/sub.
3. Swap the queue factory in `api/main.py` and `workers/runner.py`.
