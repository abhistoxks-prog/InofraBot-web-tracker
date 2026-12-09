# Inofra Web-Tracker Engine Implementation Plan (Audit-Hardened, Zero Compromises)

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build Inofra's full-power, audit-hardened 5-stage Event-Driven Web-Tracker Engine — **Shared Semantic Domain Map + Global Source Registry + Zero-Waste `DORMANT ↔ ACTIVE` Polling + Opt-in Guarded `DEEP_CRAWL`** + 7-Layer Auto-Probing (L1 Push/WebSub/SSE-WS, 5 Curated L2 APIs, L3 Feeds, L4 Streaming Sitemaps + `<lastmod>` `PAGE_DIFF`, Replay-Verified Read-Only L5 Hidden JSON/GraphQL Sniffer, L6 JSON-LD + `PAGE_DIFF`, L7 Playwright) + Calibrated Real Local ONNX 3-Tier Reverse Semantic Router + Race-Free 72h Story Clustering + Atomic Lua Split Delivery + Prometheus/DLQ Observability + 4-View Live React Control Plane UI.

**Architecture:** Option B — Event-Driven Pipeline + Hexagonal Adapters (`core/` pure domain logic, `integrations/` real Postgres 16 / Redis 7 Streams / Qdrant / ONNX / Playwright / Gemini adapters, 5 horizontally scalable `workers/`, lean `api/`, and React `web/`). Supports `docker compose --profile infra` (Postgres/Redis/Qdrant in Docker + Python workers natively via `uv` — ideal for 11.69 GB laptops!) and `docker compose --profile full` (multi-target slim/ml/browser containers for cloud production).

**Tech Stack:** Python 3.11 (`uv`, FastAPI, Pydantic v2, `httpx[http2]`, `websockets`, `trafilatura`, `feedparser`, `beautifulsoup4`, `lxml`, `jsonpath-ng`, `playwright`, `pyahocorasick>=2.1.0`, `fastembed`, `onnxruntime`, `numpy`, `SQLAlchemy 2.0`, `asyncpg`, `alembic`, `redis>=5.0`, `qdrant-client`, `google-genai`, `structlog`, `prometheus-client`, `cryptography`), Postgres 16, Redis 7, Qdrant (`v1.13.x`), React 19 + Vite + TypeScript + Tailwind CSS, Docker Compose, `pytest` + `pytest-asyncio` + `ruff`.

**Spec:** [docs/superpowers/specs/2026-12-08-inofra-web-tracker-design.md](../../specs/2026-12-08-inofra-web-tracker-design.md)

---

## Global Constraints

- **Zero Runtime Compromises:** Production adapters (`PostgresStorageAdapter`, `RedisStreamsQueueAdapter`, `QdrantVectorAdapter`, `OnnxEmbeddingAdapter`, `OnnxRerankerAdapter`, `PlaywrightBrowserAdapter`) are the ONLY runtime in `integrations/`. Test fakes live strictly under `tests/fakes/`.
- **Strict Hexagonal Isolation:** `core/` MUST NOT import `httpx`, `websockets`, `playwright`, `redis`, `qdrant_client`, `sqlalchemy`, `fastapi`, `onnxruntime`, or any LLM SDK directly; `build_default_probe_engine()` lives in `integrations/source_adapters/registry.py`.
- **IP-Pinned SSRF Mandatory Everywhere:** `SSRFHttpClient` (supporting `GET` and `POST`) resolves DNS, unwraps IPv4-mapped/6to4/Teredo IPv6, enforces `ip.is_global`, blocks `100.64.0.0/10` and `0.0.0.0/8`, pins TCP/TLS connection to the validated IP (preventing DNS rebinding), and re-validates every redirect hop (max 5). All outbound calls (`WebhookDispatcher`, WebSub, L5, `crt.sh`, `robots.txt`) use `SSRFHttpClient`; WebSockets pass a pre-validated socket with redirects disabled; L5 forbids replaying non-read `POST`/GraphQL `mutation`s.
- **Canonical UUIDs & Qdrant `query_points()`:** All Postgres & Qdrant point IDs are canonical UUIDs (`uuid4`/`uuid5`); Qdrant uses `AsyncQdrantClient.query_points()` exclusively (never removed `.search()`).
- **Zero Secrets in Code & Rotatable Keys:** Startup fail-fast validation; `MultiFernet` via `WEBHOOK_ENCRYPTION_KEYS`; `AUTH_MODE=standalone` ignores Gateway headers; `AUTH_MODE=gateway` fails fast without `GATEWAY_SHARED_SECRET`.
- **Atomic Split Delivery:** Single Redis Lua script atomically sets dedup key (`canonical_url|NEW_URL` for `FEED_DISCOVERY`, `canonical_url|PAGE_CHANGED|content_hash` for `PAGE_DIFF`) + `XADD inofra:scrape_triggers`, returning `{1, trigger_id}` or `{0, existing_trigger_id}`.
- **AsyncIO Safety & Low-Cardinality Telemetry:** Offload ONNX, `trafilatura`, and `lxml` via `asyncio.to_thread` on a bounded executor; restrict Prometheus labels strictly to enums (`layer`, `status`, `tier`, `event_type`, `stream`).

## Review Focus (All 10 High-Risk Failure Modes Pinned to Automated Tests)

1. **DNS-Rebinding / Redirect-to-Metadata / CGNAT SSRF (HTTP, POST Webhooks & WebSockets):** Redirect to `169.254.169.254`, `100.64.0.1`, `[::ffff:127.0.0.1]`, or L5 GraphQL `mutation` replay must be blocked before connecting. *(Pinned in Tasks 2, 3, 8, 9)*
2. **Oversized Gzipped Sitemap Index + Same-Domain `<loc>` Guard:** Streams safely via `lxml.etree.iterparse` respecting entry/age caps and drops off-domain `<loc>` URLs. *(Pinned in Task 3)*
3. **L5 Unreplayable `401` XHR & Mutation Guard:** Rejects `401` plain-HTTP replay or GraphQL `mutation` and falls cleanly to L6/L7. *(Pinned in Task 3)*
4. **Poll #1 Baseline (No Flood) + L1 Push First-Event Safety + HTTP `429` Backoff:** 10,000-item Poll #1 emits 0 historical alerts; L1 push source initialized with `baselined_at=now()` delivers event #1 immediately; HTTP `429` backs off via `Retry-After` without marking `RESTRICTED`. *(Pinned in Tasks 3, 5, 10)*
5. **`PAGE_DIFF` Real `diff_summary` & `<lastmod>` Queueing:** `last_text_snapshot` enables accurate line-level `difflib` summary on both L6 `PAGE_DIFF` and `CrawlFrontierPage` sweeps without holding DB locks across HTTP I/O. *(Pinned in Tasks 3, 4, 10)*
6. **Zero-Waste `DORMANT ↔ ACTIVE` Section Activation + Crawler Trap Protection:** Mapping `tsmc.com` once activates ONLY matching parent sections (0 polls on `/careers`); concurrent `map_domain_once` singleflights; unsubscribing last topic returns unused surface to `DORMANT`; infinite path/query traps blocked. *(Pinned in Tasks 4, 10)*
7. **Cryptic Headline + `403` Paywall Fallback & Text-Hashed Prompt Cache:** Cryptic HN title pointing to `403` Bloomberg link falls back (`FAILED_FALLBACK`) without looping; pre-peek drop never poisons post-peek Prompt Cache. *(Pinned in Tasks 5, 7)*
8. **100-Topic Real-ONNX Fan-Out, Word-Boundary Aho-Corasick & Atomic 1× `ScrapeTriggerEvent`:** Real `bge-small-en-v1.5` + calibrated `fastembed` Cross-Encoder (`sigmoid` + `rerank_pairs`) matches zero-overlap news across 100 topics (no `K=50` drop), `"TSM"` does NOT match `"sportsman"`, cross-source HN+Reuters sightings share 1 `trigger_id`, and concurrent `StoryCluster` writes emit 1 `NEW_STORY` + 1 `STORY_CORROBORATED`. *(Pinned in Task 7)*
9. **Redis `XAUTOCLAIM` Crash Recovery & Fenced Leases:** Crashed worker PEL message is reclaimed by another worker; expired lease cannot be deleted by stale owner token. *(Pinned in Tasks 6, 9)*
10. **Cross-Tenant Domain/Source Privacy, `complex_rule` Fail-Closed & Admin Governance:** Tenant B cannot see Tenant A's private domain/source or global section counts, gets `403` on admin/scope/DLQ endpoints, and `complex_rule` returns `422` if `GEMINI_API_KEY` is unset. *(Pinned in Task 11)*

---

### Task 1: Project Scaffold, Infra Compose, Config, Telemetry, Models, Ports, URL/Sitemap Primitives & Test Fakes

**Files:**
- Create: `pyproject.toml`, `.env.example`, `.gitignore`, `docker-compose.yml` (pinned `postgres:16-alpine`, `redis:7-alpine`, `qdrant/qdrant:v1.13.4` under `profiles: ["infra", "full"]`)
- Create: `core/{__init__,config,telemetry}.py`
- Create: `core/models/{__init__,domain,events,probing}.py`
- Create: `core/normalization/{__init__,url}.py` (`canonicalize_url`, `registrable_domain`)
- Create: `core/ports/{__init__,http,storage,queue,vector,ml,llm,delivery,discovery,politeness}.py` (including `SourceAdapterProtocol`, `SitemapEntry`, `PolitenessStorePort`)
- Create: `tests/fakes/{__init__,storage,queue,vector,ml,politeness}.py` (isolated pure-unit-test fakes ONLY)
- Test: `tests/core/test_models_config_and_url.py`

**Interfaces:**
- Produces: All unified Pydantic v2 models (UUID PKs, non-circular `sources.section_id`, `last_text_snapshot`, `DetectionLayer` with `L1_WEBHOOK`/`L1_WEBSUB`/`L1_STREAM`, `TrackingModeHint` vs `TrackingMode`), `Settings` (`MultiFernet` `WEBHOOK_ENCRYPTION_KEYS`, `AUTH_MODE`, `GATEWAY_SHARED_SECRET`, `PUBLIC_BASE_URL`, `INOFRA_CONTACT_EMAIL`, configurable ML thresholds), `canonicalize_url`, all Hexagonal `Protocol`s, and `tests/fakes/*`.

- [ ] **Step 1: Initialize Git repo, create `pyproject.toml` (with `websockets`, `jsonpath-ng`, `numpy`, `pyahocorasick>=2.1.0`, `fastembed`, `playwright`), run `uv sync --dev` & `uv run playwright install chromium`**
- [ ] **Step 2: Write failing tests for fail-fast `Settings` (`MultiFernet`, `AUTH_MODE=gateway`, production secrets), strict schema roundtrips, and `canonicalize_url`**
- [ ] **Step 3: Run `uv run pytest tests/core/test_models_config_and_url.py -v` (verify FAIL)**
- [ ] **Step 4: Implement `core/config.py`, `core/telemetry.py`, `core/models/*`, `core/normalization/url.py`, `core/ports/*`, `tests/fakes/*`, and base `docker-compose.yml`**
- [ ] **Step 5: Verify `uv run pytest tests/core/test_models_config_and_url.py -v; uv run ruff check core tests`**
- [ ] **Step 6: Commit**

---

### Task 2: IP-Pinned SSRF HTTP Client (`GET` + `POST`), RFC 9309 Politeness Limiter & Playwright Adapter

**Files:**
- Create: `integrations/__init__.py`, `integrations/http/{__init__,ssrf,client,politeness,browser}.py`
- Test: `tests/integrations/test_http_ssrf_and_politeness.py`

**Interfaces:**
- Consumes: `core.ports.{http,politeness}`, `core.config.Settings`
- Produces:
  - `validate_safe_url(url, allowed_schemes=("http","https"), resolver=None) -> SafeTarget` (unwraps IPv4-mapped/6to4/Teredo, enforces `ip.is_global`, blocks `100.64.0.0/10` & `0.0.0.0/8`)
  - `SSRFHttpClient.request(method, url, *, etag, last_modified, headers, json_body, raw_body, max_bytes, timeout_sec) -> HttpResponse` (IP-pinned TCP/TLS preventing DNS rebinding + manual SSRF-checked redirect loop up to 5 hops) & `stream_bytes(url)`
  - `DomainPolitenessLimiter` (injected `PolitenessStorePort` + RFC 9309 `robots.txt`: `404/410` allow, `5xx`/timeout temporary defer, `401/403` disallow)
  - `PlaywrightBrowserAdapter` (Chromium with `page.route("**/*", ssrf_guard)`, `--disable-dev-shm-usage`, `sniff_json_apis`, `render_html`)

- [ ] **Step 1: Write failing tests for IPv4/IPv6/CGNAT/`::ffff:127.0.0.1` SSRF, `302` redirect to `169.254.169.254` (Review Focus #1), IP-pinned `POST`, byte caps, `304`, and RFC 9309 `robots.txt`**
- [ ] **Step 2: Run `uv run pytest tests/integrations/test_http_ssrf_and_politeness.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `ssrf.py`, `client.py`, `politeness.py`, and `browser.py`**
- [ ] **Step 4: Run tests & `uv run ruff check integrations/http`**
- [ ] **Step 5: Commit**

---

### Task 3: Full 7-Layer Capability Probe, L1–L7 Adapters (5 Curated L2 APIs + Read-Only Replay-Verified L5 + JSON-LD/`PAGE_DIFF` L6) & Self-Healing

**Files:**
- Create: `integrations/source_adapters/{__init__,registry,l1_push,l2_apis,l3_feeds,l4_sitemap,l5_hidden_api,l6_html_diff,l7_browser}.py`
- Create: `core/probing/{__init__,engine}.py`
- Test: `tests/core/test_probing_and_adapters.py`

**Interfaces:**
- Consumes: `core.ports.http`, `core.models.*`, `core.normalization.url`
- Produces:
  - `CapabilityProbeEngine(adapters: list[SourceAdapterProtocol])` (pure `core/` — zero `integrations` imports!) & `build_default_probe_engine(...)` in `integrations/source_adapters/registry.py`
  - L1 (`L1_WEBHOOK`, `L1_WEBSUB`, `L1_STREAM`), L2 (Hacker News, GitHub, Reddit, ArXiv, SEC EDGAR validating non-empty `INOFRA_CONTACT_EMAIL`), L3 (RSS/Atom/JSON Feed), L4 (streaming gzip/XML `lxml.etree.iterparse` via `asyncio.to_thread` + same-registrable-domain `<loc>` guard + `<lastmod>`), L5 (read-only XHR/GraphQL sniffer blocking `mutation`/non-read `POST`, stripping auth headers, verifying plain-HTTP replay via `SSRFHttpClient`), L6 (JSON-LD + link-density cards + `PAGE_DIFF` computing real `difflib` `diff_summary` against `last_text_snapshot` via `asyncio.to_thread`), L7 (Playwright fallback)
  - `SelfHealingPolicy` (`401/403/451/CAPTCHA` → `RESTRICTED`; **`429` → `RETRY_BACKOFF`**, never `RESTRICTED`; 3 parse failures → `REPROBE`)

- [ ] **Step 1: Write failing tests covering 5 L2 APIs + SEC EDGAR email check, L4 streaming gzip + off-domain `<loc>` drop (Review Focus #2), L5 `401` replay rejection & GraphQL `mutation` rejection (Review Focus #3), L6 JSON-LD + `PAGE_DIFF` `diff_summary` (Review Focus #5), and `429` vs `403` Self-Healing (Review Focus #4)**
- [ ] **Step 2: Run `uv run pytest tests/core/test_probing_and_adapters.py -v` (verify FAIL)**
- [ ] **Step 3: Implement L1–L7 adapters, `registry.py`, and `core/probing/engine.py`**
- [ ] **Step 4: Run tests & `uv run ruff check core/probing integrations/source_adapters`**
- [ ] **Step 5: Commit**

---

### Task 4: Semantic Domain Mapper, Global Source Registry, Demand-Driven Section Router (`DORMANT ↔ ACTIVE`), Linked-Page Discovery & Guarded Deep-Crawl

**Files:**
- Create: `integrations/discovery/{__init__,ct_subdomains}.py`
- Create: `core/domain_mapping/{__init__,traps,frontier,mapper,section_router}.py`
- Test: `tests/core/test_domain_mapper_and_frontier.py`

**Interfaces:**
- Consumes: `core.ports.{http,vector,ml,storage,queue}`, `core.models.domain.*`, `core.normalization.url`
- Produces:
  - `is_crawler_trap(url, *, allow_patterns, deny_patterns, root_domain) -> bool` (path repetition, query explosion, binary extensions, login/cart traps, off-domain guard)
  - `CTSubdomainAdapter` (best-effort `crt.sh` via `SSRFHttpClient`, 5s timeout, 24h Redis cache, circuit breaker — never blocks onboarding if `crt.sh` is down!)
  - `SemanticDomainMapper.map_domain_once(domain)` (singleflight lock, `UNMAPPED -> MAPPING -> MAPPED | FAILED`, sitemap URL-prefix grouping + nav/footer/breadcrumbs + CT subdomains, embeds `section_title + nav + breadcrumb + sample_child_titles` once into `inofra_domain_sections`, seeds `crawl_frontier_pages` for no-sitemap / `DEEP_CRAWL` domains, sets `last_mapped_at` only on completion)
  - `DomainSectionRouter.route_and_activate_topic(topic, domain)` (queries `inofra_domain_sections`, writes `topic_source_links`, activates ONLY matching sections via `status=PROBING` + `inofra:probe_jobs`, leaves `/careers` `DORMANT`; `deactivate_unused_surfaces()` flips `Source` to `DORMANT` only when total links == 0)
  - `ChangeGraphFrontier.step(domain, page_url, html, prev_hash, prev_text) -> FrontierStepResult` (returns `new_linked_urls`, `page_changed`, `new_hash`, `new_text_snapshot`, `diff_summary`, `updated_heat_score`, `next_check_sec`) & `SitemapLastmodDiffTrigger`

- [ ] **Step 1: Write failing tests for Crawler Trap Protection, best-effort `crt.sh` timeout resilience, Semantic Domain Map built once + `DORMANT ↔ ACTIVE` zero-waste routing + deactivation (Review Focus #6), and `ChangeGraphFrontier.step` `diff_summary` + linked-page discovery (Review Focus #5)**
- [ ] **Step 2: Run `uv run pytest tests/core/test_domain_mapper_and_frontier.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `ct_subdomains.py`, `traps.py`, `frontier.py`, `mapper.py`, and `section_router.py`**
- [ ] **Step 4: Run tests & `uv run ruff check core/domain_mapping integrations/discovery`**
- [ ] **Step 5: Commit**

---

### Task 5: Adaptive Rhythm Scheduler, Cross-Source Dedup & Redis-Cached Smart Peek

**Files:**
- Create: `core/scheduling/{__init__,rhythm}.py`
- Create: `core/normalization/{__init__,peek,dedup}.py`
- Test: `tests/core/test_scheduling_and_normalization.py`

**Interfaces:**
- Consumes: `core.ports.{http,storage,queue}`, `core.models.events.RawSighting`
- Produces:
  - `compute_next_poll_interval(...) -> int` (honors `Retry-After` & `Cache-Control`)
  - `is_cryptic_title(title, snippet) -> bool`
  - `SmartPeekService.peek(canonical_url) -> PeekResult` (500 KB / 5s cap via `SSRFHttpClient`, HTML-only check, `trafilatura` via `asyncio.to_thread` capped at 2,000 chars, 1h Redis cache, graceful `FAILED_FALLBACK` on `403`/timeout/PDF)
  - `PollerBaseliner.apply_poll_batch(source, raw_items) -> list[RawSighting]` (Poll #1 bulk `seen_items` baseline inside `poller_worker`, honoring `emit_recent_hours`) & `CrossSourceDedupChecker`

- [ ] **Step 1: Write failing tests for adaptive rhythm + `Retry-After`, Poll #1 1,000-item baseline emitting 0 alerts (Review Focus #4), L1 `baselined_at=now()` emitting event #1, and Smart Peek `403`/PDF `FAILED_FALLBACK` (Review Focus #7)**
- [ ] **Step 2: Run `uv run pytest tests/core/test_scheduling_and_normalization.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `rhythm.py`, `peek.py`, and `dedup.py`**
- [ ] **Step 4: Run tests & `uv run ruff check core/scheduling core/normalization`**
- [ ] **Step 5: Commit**

---

### Task 6: Production Storage (Postgres 16 + Alembic), Queue (Redis 7 Streams + `XAUTOCLAIM` + Lua + Fenced Leases) & Vector (Qdrant `query_points()`)

**Files:**
- Create: `integrations/storage/{__init__,models,postgres}.py`
- Create: `alembic.ini`, `alembic/env.py`, `alembic/versions/0001_initial_schema.py`
- Create: `integrations/queue/{__init__,redis_streams,leases}.py`
- Create: `integrations/vector/{__init__,qdrant}.py`
- Test: `tests/integrations/test_real_infra_adapters.py`

**Interfaces:**
- Consumes: `core.ports.{storage,queue,vector,politeness}`, `core.models.*`
- Produces:
  - `PostgresStorageAdapter` (all unified Section 5 tables, UUID PKs, non-circular `sources.section_id`, `topic_source_links`, `last_text_snapshot`, `story_clusters.centroid_embedding BYTEA` + `entities TEXT[]`, `pg_advisory_xact_lock`, `MultiFernet` secret encryption, short-transaction `claim_frontier_batch()` stamping `leased_until` and committing before HTTP I/O)
  - `RedisStreamsQueueAdapter` (streams `inofra:probe_jobs`, `inofra:raw_sightings`, `inofra:scrape_triggers`, `inofra:match_events`, DLQs, **`XAUTOCLAIM` crash reaper**, atomic **Lua `claim_and_publish_scrape_trigger`**, `DistributedLease` with UUID `owner_token` + `PEXPIRE` heartbeat + Lua release, Redis Pub/Sub `inofra:kw_invalidations` & `inofra:sse:{tenant_id}`, reverse pack lookup cache, `RedisPolitenessStore`)
  - `QdrantVectorAdapter` (collections `inofra_topics` indexed on `source_ids`/`domain_ids`/`global_pack_ids` & `inofra_domain_sections` indexed on `domain_id`, canonical UUID point IDs, **`AsyncQdrantClient.query_points(limit=1000, hnsw_ef=512)`**)

- [ ] **Step 1: Boot real infra (`docker compose --profile infra up -d`), write failing live integration tests for Postgres migrations/advisory locks/frontier leases, Redis `XAUTOCLAIM` + fenced lease + atomic Lua `ScrapeTrigger` dedup (Review Focus #9), and Qdrant `query_points()` returning all 75 UUID topics**
- [ ] **Step 2: Run `uv run pytest tests/integrations/test_real_infra_adapters.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `postgres.py`, Alembic `0001_initial_schema.py`, `redis_streams.py`, `leases.py`, and `qdrant.py`**
- [ ] **Step 4: Run `uv run alembic upgrade head; uv run pytest tests/integrations/test_real_infra_adapters.py -v; uv run ruff check integrations/storage integrations/queue integrations/vector`**
- [ ] **Step 5: Commit**

---

### Task 7: Real Local ONNX Semantic Brain (Calibrated Benchmark), Scoped Aho-Corasick, Gemini Tier-3 Verifier, Reverse Router & Race-Free Story Clusterer

**Files:**
- Create: `integrations/ml/{__init__,keyword_index,onnx_embedder,onnx_reranker}.py`
- Create: `integrations/llm/{__init__,gemini}.py`
- Create: `core/matching/{__init__,router}.py`
- Create: `core/clustering/{__init__,engine}.py`
- Test: `tests/core/test_semantic_router_and_clustering.py`
- Test: `tests/integrations/test_real_onnx_semantic_accuracy.py`

**Interfaces:**
- Consumes: `core.ports.{vector,ml,llm,storage,queue}`, `core.normalization.peek.SmartPeekService`
- Produces:
  - `ScopedKeywordEntityIndex` (partitioned by `source:{id}`, `domain:{id}`, `pack:{id}`, alphanumeric **word-boundary** matching, Redis pub/sub invalidation listener)
  - `OnnxEmbeddingAdapter` (`BAAI/bge-small-en-v1.5`, `FASTEMBED_CACHE_PATH`, `threads=2`, `asyncio.to_thread`)
  - `OnnxRerankerAdapter` (`Xenova/ms-marco-MiniLM-L-6-v2` — config-swappable to `BAAI/bge-reranker-base` / `jinaai/jina-reranker-v1-turbo-en`, calling `rerank_pairs([(topic_prompt, item_text)])` + **`sigmoid(logit)`**, `asyncio.to_thread`)
  - `GeminiVerifierAdapter` (`google-genai` structured JSON, timeout/retries, per-tenant Redis quota, fail-closed)
  - `SemanticRouter` (cryptic pre-peek + re-embed, Qdrant `domain_ids`/`source_ids`/`global_pack_ids` reverse lookup, **text-hashed Prompt Cache**, `keywords[]`/`must_contain[]`/`negative_keywords[]`, Tier 1→2→3)
  - `StoryClusterEngine` (`pg_advisory_xact_lock(hashtext(topic_id))`, 72h NumPy cosine `>= 0.88` + entity overlap, atomic Lua 1× `ScrapeTriggerEvent` returning canonical `trigger_id`)

- [ ] **Step 1: Run 20-pair empirical ONNX calibration benchmark (`BAAI/bge-small-en-v1.5` + `Xenova/ms-marco-MiniLM-L-6-v2` vs `BAAI/bge-reranker-base`) on real semiconductor/finance/noise pairs and lock calibrated defaults in `core/config.py`**
- [ ] **Step 2: Write failing unit & real-ONNX tests pinning Review Focus #7 & #8 (100 topics fan-out, zero-keyword-overlap semantic match, `"TSM"` vs `"sportsman"` word boundary, text-hashed Prompt Cache pre- vs post-peek, concurrent `StoryCluster` race → 1 `NEW_STORY` + 1 `STORY_CORROBORATED`, cross-source HN+Reuters sharing 1 `trigger_id`)**
- [ ] **Step 3: Run `uv run pytest tests/core/test_semantic_router_and_clustering.py tests/integrations/test_real_onnx_semantic_accuracy.py -v` (verify FAIL)**
- [ ] **Step 4: Implement ML/LLM adapters, `SemanticRouter`, and `StoryClusterEngine`**
- [ ] **Step 5: Run tests & `uv run ruff check core/matching core/clustering integrations/ml integrations/llm`**
- [ ] **Step 6: Commit**

---

### Task 8: IP-Pinned HMAC Webhook Dispatcher, Circuit Breaker & DLQ Replay (`delivery_worker`)

**Files:**
- Create: `integrations/delivery/{__init__,webhook}.py`
- Create: `workers/{__init__,delivery_worker}.py`
- Test: `tests/integrations/test_webhook_delivery.py`

**Interfaces:**
- Consumes: `integrations.http.client.SSRFHttpClient` (`POST`), `core.ports.{storage,queue}`, `core.models.domain.WebhookSubscription`
- Produces: `compute_hmac_signature(secret, timestamp, raw_body)`, `WebhookDispatcher` (always routes via IP-pinned `SSRFHttpClient.request("POST", ...)`, 5 retries + jitter, per-endpoint circuit breaker `ACTIVE -> CIRCUIT_OPEN`, DLQ routing), `DeliveryWorker` (with `XAUTOCLAIM` reaper & DLQ replay)

- [ ] **Step 1: Write failing tests for canonical HMAC-SHA256 signing, SSRF + redirect rejection on webhook targets (Review Focus #1), 5 retries → `CIRCUIT_OPEN` + DLQ, and DLQ replay**
- [ ] **Step 2: Run `uv run pytest tests/integrations/test_webhook_delivery.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `webhook.py` and `delivery_worker.py`**
- [ ] **Step 4: Run tests & `uv run ruff check integrations/delivery workers/delivery_worker.py`**
- [ ] **Step 5: Commit**

---

### Task 9: Stateful L1 SSE/WebSocket Stream Listener Worker (`stream_worker.py`)

**Files:**
- Create: `workers/stream_worker.py`
- Test: `tests/workers/test_stream_worker.py`

**Interfaces:**
- Consumes: `integrations.http.ssrf`, `integrations.queue.leases.DistributedLease`, `core.ports.{storage,queue}`
- Produces: `StreamListenerWorker` (claims ONLY `active_method == L1_STREAM` sources via fenced `DistributedLease` with background heartbeat; pre-validated IP socket for `websockets.connect` with redirects disabled (Review Focus #1); SSE via `SSRFHttpClient`; `Last-Event-ID` cursor persistence; immediate abort on lease renewal failure)

- [ ] **Step 1: Write failing tests for fenced leader lease election/loss abort, WebSocket SSRF pre-validated socket guard, SSE `Last-Event-ID` reconnect, and emission to `inofra:raw_sightings`**
- [ ] **Step 2: Run `uv run pytest tests/workers/test_stream_worker.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `workers/stream_worker.py`**
- [ ] **Step 4: Run tests & `uv run ruff check workers/stream_worker.py`**
- [ ] **Step 5: Commit**

---

### Task 10: Stage Workers (`probe`, `poller`, `matcher`) & Full Real-Infra E2E Pipeline Test

**Files:**
- Create: `workers/probe_worker.py` (consumes `inofra:probe_jobs`, runs WebSub lease renewals & periodic Domain Re-Mapping)
- Create: `workers/poller_worker.py` (adaptive source polls + Poll #1 baselining + short-tx `frontier_sweep_tick()` + `<lastmod>` enqueue)
- Create: `workers/matcher_worker.py` (consumes `inofra:raw_sightings` with `XAUTOCLAIM`, runs `SemanticRouter` + `StoryClusterEngine`, publishes Stream 2A/2B + per-tenant `inofra:sse:{tenant_id}`)
- Test: `tests/integrations/test_full_pipeline_e2e.py`

- [ ] **Step 1: Write failing real-infra E2E test covering: bare-domain mapping (`tsmc.com`) + `DORMANT ↔ ACTIVE` zero-waste polling (Review Focus #6) + Poll #1 baseline (Review Focus #4) + breaking semantic HN post + sitemap `<lastmod>` `PAGE_DIFF` + frontier linked-page sweep → strictly 1 `ScrapeTriggerEvent` + `VerifiedMatchEvent`s + signed HMAC webhook**
- [ ] **Step 2: Run `uv run pytest tests/integrations/test_full_pipeline_e2e.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `probe_worker.py`, `poller_worker.py`, and `matcher_worker.py`**
- [ ] **Step 4: Run full E2E test & `uv run ruff check workers`**
- [ ] **Step 5: Commit**

---

### Task 11: Control Plane FastAPI Server, Auth/Tenancy, Domains/Subscriptions/Packs APIs, SSE Tickets, Inbound L1 Auth, Metrics & DLQ Admin

**Files:**
- Create: `api/{__init__,auth,deps,main}.py`
- Create: `api/routes/{__init__,domains,topics,sources,packs,webhooks,events,ingest,admin}.py`
- Test: `tests/api/test_control_plane_and_security.py`

**Interfaces:**
- Produces: Lean FastAPI `create_app()` (zero Chromium, zero reranker):
  - `GET /health`, `GET /metrics` (low-cardinality Prometheus, optional `METRICS_BEARER_TOKEN`)
  - `POST /v1/domains/map` (rate-limited, dispatches/singleflights), `GET /v1/domains`, `GET /v1/domains/{id}/map` (tenant-scoped section counts; global for `admin`), `PATCH /v1/domains/{id}/scope` (`admin`-only)
  - `POST/GET/PATCH/DELETE /v1/topics` (rejects `complex_rule` with `422` when `GEMINI_API_KEY` is unset; bumps Redis `inofra:kw_ver` + publishes invalidation), `POST/DELETE /v1/topics/{id}/subscriptions`
  - `POST /v1/sources/probe` (rate-limited, offloads browser steps to `probe_worker` via `inofra:probe_jobs`), `POST/GET /v1/sources`, `POST /v1/sources/{id}/reprobe` & `PATCH /v1/sources/{id}/admin` (`admin`-only)
  - `POST/GET/PATCH/DELETE /v1/packs` (global packs `admin`-only; triggers `DomainSectionRouter` for `domain_ids`)
  - `POST/GET/DELETE /v1/webhooks` (`MultiFernet`-encrypted, SSRF-checked)
  - `POST /v1/events/ticket` (single-use 60s), `GET /v1/events/stream?ticket=...` (per-tenant Redis Pub/Sub SSE), `GET /v1/events`, `POST /v1/events/{id}/feedback` (Mark False Alarm + optional negative keyword + Redis kw invalidation)
  - `POST /v1/ingest/webhook/{source_id}` (HMAC verified + 1 MB cap) & `GET/POST /v1/ingest/websub/{source_id}` (persisted pending intent + `X-Hub-Signature`)
  - `GET /v1/admin/dlq` & `POST /v1/admin/dlq/{stream}/replay` (`admin`-only)

- [ ] **Step 1: Write failing API security & functional tests pinning Review Focus #10 (deny-by-default, `AUTH_MODE=standalone` ignoring Gateway headers, cross-tenant domain/source isolation, `403` admin checks, `422` `complex_rule` without Gemini key, single-use SSE ticket, HMAC inbound webhook + WebSub challenge, DLQ replay)**
- [ ] **Step 2: Run `uv run pytest tests/api/test_control_plane_and_security.py -v` (verify FAIL)**
- [ ] **Step 3: Implement `api/*`**
- [ ] **Step 4: Run tests & `uv run ruff check api`**
- [ ] **Step 5: Commit**

---

### Task 12: Live Control Plane UI (`web/` — React 19 + Vite + TypeScript + Tailwind)

**Files:**
- Create: `web/package.json`, `web/vite.config.ts`, `web/tsconfig.json`, `web/index.html`, `web/src/{main.tsx,index.css,App.tsx}`
- Create: `web/src/lib/api.ts` (typed REST + single-use SSE ticket client)
- Create: `web/src/components/{RadarFeed,TopicsManager,DomainMapAndProbeInspector,SourceHealthConsole}.tsx`

- [ ] **Step 1: Scaffold Vite + React 19 + TypeScript + Tailwind project (`npm --prefix web install`)**
- [ ] **Step 2: Implement all 4 views including the interactive **Semantic Domain Map & 7-Layer Probe Inspector** (enter bare domain → inspect parent sections, categories, `ACTIVE`/`DORMANT` pills, topic counts, plus single-URL live 7-layer waterfall trace), Radar Feed (SSE + Mark False Alarm + Add Negative Keyword), Topics & Packs Manager (many-to-many subscriptions), and Source Health & DLQ Console**
- [ ] **Step 3: Verify `npm --prefix web run build` passes with 0 TS/Vite errors**
- [ ] **Step 4: Commit**

---

### Task 13: Multi-Target Docker Stack (`--profile infra` & `--profile full`), Live Browser Verification & System Tour

**Files:**
- Create: `Dockerfile.backend` (3 targets: `slim` for `api`/`stream_worker`/`delivery_worker`, `ml` for `matcher_worker`, `browser` for `probe_worker`/`poller_worker` with `shm_size: "1gb"` & `init: true`), `Dockerfile.web`
- Modify: `docker-compose.yml` (add `fastembed_cache` shared volume, explicit `mem_limit` caps, `profiles: ["infra"]` vs `profiles: ["full"]`)
- Modify: `README.md` (plain-English system tour, local `--profile infra` + `uv` workflow, full production `--profile full` deployment, and how to add new L2/LLM/Queue adapters)

- [ ] **Step 1: Build multi-target Dockerfiles and complete `docker-compose.yml`**
- [ ] **Step 2: Run full automated suite (`uv run alembic upgrade head; uv run pytest -v; uv run ruff check core integrations workers api tests; npm --prefix web run build`)**
- [ ] **Step 3: Live `/browser` Verification against running API + Workers + UI (map a bare domain, probe live Hacker News, create `"TSMC supply chain"`, verify real-time SSE alerts, `"Mark False Alarm"`, and `/metrics`)**
- [ ] **Step 4: Commit & deliver Walkthrough Artifact**
