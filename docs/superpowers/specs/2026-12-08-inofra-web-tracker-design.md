# Inofra Web-Tracker Engine — Production Design Specification (Audit-Hardened)

**Date:** 2026-12-08  
**Project:** Inofra — Real-Time Universal Web Change & Semantic Topic Tracker (`d:\web-tracker`)  
**Status:** Audit-Hardened & Ready for Build  
**Selected Architecture:** Option B — Event-Driven Pipeline + Hexagonal Adapters  

---

## 1. Intent & The Why

**Inofra** is a production platform that tracks updates on any subject across the open internet, notifies users as fast as possible, and runs deep downstream analysis on what changed.

This repository (`web-tracker`) is **Inofra's Real-Time Radar Engine** — the sensing, domain-mapping, change-detection, and semantic-routing layer sitting right in front of Inofra's downstream **Scraper** and **Deep Analysis** pipeline:

> **Map & Detect (`web-tracker`) → Deep Collect Once (`Inofra Scraper`) → Analyze & Advise (`Inofra Analysis & UI`)**

### Measurable Upgrades Over Existing Tools
- **Shared Semantic Domain Map + Global Source Registry ("Map Once, Serve Millions"):** Onboarding a bare root domain (e.g., `tsmc.com`) discovers its parent section pages once (via sitemap URL-prefix grouping, nav/footer/breadcrumbs, and linked + Certificate Transparency subdomains), classifies & embeds every section once in Qdrant (`inofra_domain_sections`), and activates **only** sections matching active topics (`DORMANT ↔ ACTIVE` **zero-waste polling**).
- **85–95% Open-Web Coverage:** Automatic 7-layer capability probing (Push/WebSub/SSE-WS, 5 Curated L2 Public APIs, Feeds, Streaming Sitemaps, Replay-Verified Hidden JSON/GraphQL Sniffer, Conditional JSON-LD/HTML + `PAGE_DIFF`, Headless Browser Fallback) + automatic Self-Healing.
- **Watch Once, Scrape Once, Match Millions:** True many-to-many decoupling — every active surface is polled once, every unique matched URL/revision fires **strictly 1** `ScrapeTriggerEvent` via atomic Redis Lua deduplication, and verified alerts fan out to all matching topics in milliseconds.
- **High Recall + Near-Zero Fake Calls:** Two-Stage Smart Peek (with graceful `403` paywall fallback) + calibrated 3-tier ONNX/LLM semantic funnel + Cross-Tenant Prompt Canonicalization Cache + 72-hour Story Clustering.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- Support **many-to-many** relationships: one Topic can track many Domains, exact Sources, and reusable Source Packs; one Domain/Source can serve millions of Topics without duplicate fetching.
- Support **3 tracking scopes & 2 extraction modes**:
  1. **`EXACT_URL` (`FEED_DISCOVERY` or `PAGE_DIFF`):** Watch one specific feed/API/listing URL or detect in-place text edits (`difflib` `diff_summary` against persisted `last_text_snapshot`) on one exact page.
  2. **`DOMAIN_RADAR` + Semantic Domain Map (Default for bare root domains):** Maps a root domain once into the Global Source Registry, embeds parent sections in `inofra_domain_sections`, auto-routes topics with `DORMANT ↔ ACTIVE` zero-waste activation, runs targeted `PAGE_DIFF` whenever sitemap `<lastmod>` advances on existing pages, and uses a Bounded Adaptive Change-Graph (Linked-Page Discovery + Heat Scoring) on no-sitemap sites.
  3. **`DEEP_CRAWL` (Admin-governed opt-in per-domain mode):** Polite distributed frontier deep crawler (`max_depth` up to 8, `max_pages` up to 50k+) with Crawler Trap Protection, `ETag/304`, and heat-tiered sweeps.
- Run **directly on real Postgres 16, Redis 7 Streams, Qdrant, local ONNX Runtime AI, and Playwright Chromium** (with `--profile infra` for lean local dev on 11–16 GB laptops and `--profile full` for multi-container production).

### Non-Goals & Anti-Goals
- **No Bypassing Restricted Platforms:** Never bypass logins, paywalls, CAPTCHAs, or anti-bot gates (`401/403/451/CAPTCHA` → `RESTRICTED`; HTTP `429` → polite `Retry-After` backoff, never `RESTRICTED`).
- **Not a Full Archival Scraper / Deep LLM Report Engine:** Belongs to Inofra's downstream services.
- **No Toy Runtime Shortcuts:** No in-memory or hash-vector shortcuts in `integrations/` (isolated test fakes live strictly under `tests/fakes/`).
- **No SSRF, DNS Rebinding, or Cross-Tenant Leaks:** All outbound HTTP/Webhooks/WebSub/WebSockets enforce IP-pinned SSRF protection; tenants never see other tenants' private domains, sources, or global section counts.

---

## 3. Production Constraints & Security Invariants

1. **IP-Pinned SSRF Protection (HTTP, Webhooks, WebSub, L5, WebSockets & Playwright):**
   - Allow only `http://` and `https://` (`ws://`/`wss://` only for validated L1 stream sources).
   - Unwrap IPv4-mapped/6to4/Teredo IPv6 addresses, require `ip.is_global`, and explicitly block loopback (`127.0.0.0/8`, `::1`), RFC1918 private, link-local/cloud metadata (`169.254.0.0/16`, `fe80::/10`), CGNAT/K8s (`100.64.0.0/10`), and `0.0.0.0/8`.
   - `SSRFHttpClient` supports **`GET` and `POST`** with **IP-pinned connections** (connecting to the validated IP with `Host` header + TLS `sni_hostname` — eliminating DNS-rebinding TOCTOU) and manual redirect validation (max 5 hops). All outbound calls (`WebhookDispatcher`, WebSub subscribe, L5 replays, `crt.sh`, `robots.txt`) MUST go through `SSRFHttpClient`.
   - `StreamListenerWorker` WebSockets resolve & validate IP upfront and pass a pre-validated socket (`sock=`, `server_hostname=`) with upgrade redirects disabled.
   - Playwright enforces `page.route("**/*", ssrf_guard)` + Docker egress isolation; L5 **forbids replaying non-read `POST`/GraphQL `mutation`s**, strips cookies/auth/CSRF headers, and rate-limits the actual API host. Sitemap `<loc>` and frontier links enforce **same-registrable-domain** checks.
   - Enforce caps: 2 MB feeds/HTML, 500 KB + 5s + 2,000-char text for Smart Peek, streaming XML/gzip for sitemaps, 1 MB max on inbound webhooks.
2. **Politeness & RFC 9309 `robots.txt`:**
   - Redis-backed per-domain concurrency semaphores & token buckets; respect `ETag`, `If-Modified-Since`, `304`, `Retry-After`, and RFC 9309 `robots.txt` (`404/410` → allow; `5xx`/timeout → temporary defer; `401/403` → disallow; `admin`-only override).
   - Honest `User-Agent: InofraTracker/1.0 (+mailto:<INOFRA_CONTACT_EMAIL>)` (validated non-empty for SEC EDGAR).
3. **Auth, Multi-Tenancy, Governance & Secret Rotation:**
   - `AUTH_MODE=standalone` (deny-by-default SHA-256 hashed Bearer API keys; completely **ignores** `X-Tenant-Id`/`X-Tenant-Role` headers) OR `AUTH_MODE=gateway` (fails fast if `GATEWAY_SHARED_SECRET` is unset; validates via `hmac.compare_digest`).
   - Browser SSE uses single-use 60s tickets (`POST /v1/events/ticket` → `GET /v1/events/stream?ticket=...`) reading per-tenant Redis Pub/Sub `inofra:sse:{tenant_id}`.
   - Tenants only view domains/sources they subscribe to (or global `SourcePack`s); global section counts, `robots.txt` overrides, `DEEP_CRAWL` scope promotion, manual re-probes, and DLQ replay are strictly **`admin`-only**.
   - Webhook & L1 ingest secrets encrypted with **`MultiFernet`** (`WEBHOOK_ENCRYPTION_KEYS` comma-separated for zero-downtime key rotation); fail-fast startup validation.
   - Outgoing webhooks signed with `HMAC-SHA256(secret, "{timestamp}.{raw_body}")` (`X-Inofra-Signature`, `X-Inofra-Timestamp`, `X-Inofra-Event-Id`). Inbound `/v1/ingest/webhook/{source_id}` verifies per-source HMAC secret (`sources.ingest_secret_encrypted`) via `hmac.compare_digest`; WebSub verifies persisted pending subscription intent + `X-Hub-Signature` (`sha256`).

---

## 4. System Architecture & 5-Stage Pipeline

```mermaid
flowchart LR
    subgraph S1["Stage 1: Semantic Domain Map, Global Source Registry & Probing"]
        API["Control Plane API / UI"] --> DMAP["Semantic Domain Mapper (Sitemap Grouping + Nav/Footer/Breadcrumbs + CT Subdomains)"]
        DMAP --> SREG[("Global Source Registry (Postgres + Qdrant: inofra_domain_sections)")]
        SREG -->|"Topic Auto-Route -> Activate Matching Sections"| Q0[("Stream 0: inofra:probe_jobs")]
        Q0 --> PROBE["probe_worker: 7-Layer Probe, Self-Heal, WebSub Renewal & Re-Map"]
        PROBE --> SREG
    end

    subgraph S2["Stage 2: Parallel Watch Pool"]
        SREG --> POLL["poller_worker: Adaptive Polls, Poll #1 Baseline, Frontier Sweep & lastmod Diffs"]
        SREG --> STRM["stream_worker: Stateful L1 SSE/WS (Fenced Redis Leases)"]
        POLL -->|"RawSighting"| R1[("Stream 1: inofra:raw_sightings")]
        STRM -->|"RawSighting"| R1
    end

    subgraph S3["Stage 3: Normalize, Cross-Source Dedup & Smart Peek"]
        R1 --> NORM["Canonical URL + Cross-Source Check"]
        NORM -->|"Cryptic Headline"| PEEK["Cached Smart Peek (403 -> Title Fallback)"]
        NORM -->|"Normal Metadata"| VEC
        PEEK -->|"Re-embed Peeked Text"| VEC
    end

    subgraph S4["Stage 4: 3-Tier Semantic Brain & Story Clusterer"]
        VEC["Tier 1: Qdrant query_points + Scoped Aho-Corasick (Word Boundaries)"]
        VEC -->|"Borderline & Not Peeked"| PEEK
        VEC -->|"Candidates"| JUDGE["Tier 2: ONNX Cross-Encoder (Sigmoid) + Text-Hashed Prompt Cache"]
        JUDGE -->|"Ambiguous / Complex Rule (~2%)"| LLM["Tier 3: Gemini Flash Verifier (Fail-Closed + Quota)"]
        JUDGE -->|"Verified"| CLUS["Story Clusterer (pg_advisory_xact_lock + 72h NumPy Cosine)"]
        LLM -->|"Verified"| CLUS
    end

    subgraph S5["Stage 5: Split Delivery & Live UI"]
        CLUS -->|"Atomic Lua: 1x per URL/hash"| R2A[("Stream 2A: inofra:scrape_triggers")]
        CLUS -->|"Per tenant/topic"| R2B[("Stream 2B: inofra:match_events")]
        R2A --> DEL["delivery_worker: Signed Webhooks + Circuit Breaker + DLQ"]
        R2B --> DEL
        R2B --> PUB["Redis Pub/Sub inofra:sse:{tenant_id} -> Live React UI"]
    end
```

### Key Audit-Hardened Stage Contracts
1. **Stage 1 (`SemanticDomainMapper` + `DomainSectionRouter` + `probe_worker`):**
   - `SemanticDomainMapper.map_domain_once` acquires a Redis singleflight lock (`lock:domain_map:{root_domain}`), transitions `mapping_status: UNMAPPED -> MAPPING -> MAPPED | FAILED`, writes `last_mapped_at` only on completion, and queries `CTSubdomainAdapter` best-effort (5s timeout, 24h Redis cache, circuit breaker).
   - `DomainSectionRouter` manages normalized `topic_source_links` inside `SELECT ... FOR UPDATE`, activates matched sections (`status = PROBING` + enqueues `inofra:probe_jobs` — never blocking API requests on Playwright!), and only flips a `Source` back to `DORMANT` when total remaining links across all topics/direct subscriptions reach 0.
   - `probe_worker.py` owns: `inofra:probe_jobs` (initial probes + self-healing), periodic WebSub lease renewal (`websub_lease_expires_at`), and periodic Domain Re-Mapping (`remap_interval_hours`).
2. **Stage 2 (`poller_worker` + `stream_worker`):**
   - **Poll #1 Cold-Start Baselining** runs inside `poller_worker.py` under a fenced `DistributedLease` (UUID `owner_token` + background `PEXPIRE` heartbeat + Lua compare-and-delete): when `source.baselined_at IS NULL`, bulk inserts `seen_items` (`ON CONFLICT DO NOTHING`), saves initial `last_content_hash` + `last_text_snapshot` for `PAGE_DIFF`, sets `baselined_at = now()`, and emits zero historical alerts (except `emit_recent_hours > 0`). L1 sources (`L1_WEBHOOK`, `L1_WEBSUB`, `L1_STREAM`) initialize `baselined_at = now()` on creation.
   - **`frontier_sweep_tick()`** (inside `poller_worker.py`) sweeps `crawl_frontier_pages` ONLY for domains with `>= 1` active subscription using a **short transaction** (`SELECT ... FOR UPDATE SKIP LOCKED` → `UPDATE SET leased_until = now() + interval '60s'` → **`COMMIT` before HTTP I/O**). Sitemap `<lastmod>` advances enqueue up to `MAX_LASTMOD_DIFFS_PER_POLL = 25` high-priority rows into `crawl_frontier_pages`.
   - All Redis Streams consumers run an **`XAUTOCLAIM`** background reaper (reclaiming stalled PEL messages after `visibility_timeout_ms` and routing to DLQ after `max_retries`).
3. **Stage 3 & 4 (`matcher_worker`):**
   - **Canonical UUID Point IDs & `query_points()`:** All Postgres PKs (`topic_id`, `section_id`, etc.) are canonical UUIDs (or deterministic `uuid5` mapped for Qdrant). Qdrant uses `AsyncQdrantClient.query_points(limit=1000, score_threshold=..., search_params=SearchParams(hnsw_ef=512))` (never removed `.search()`).
   - **Complete Routing Filter:** `RawSighting` carries `source_id`, `domain_id`, and `section_id`. `inofra_topics` indexes `source_ids`, `domain_ids`, and `global_pack_ids`. `matcher_worker` resolves `source_id`/`domain_id -> global_pack_ids[]` via a Redis-cached reverse map so direct URLs, activated `DomainSection`s, `<lastmod>` `PAGE_DIFF`s, `CrawlFrontierPage`s, and global `SourcePack`s all route accurately without leaking dormant sections.
   - **Cross-Process Aho-Corasick:** Partitioned per scope (`source:{id}`, `domain:{id}`, `pack:{id}`), synchronized across replicas via Redis `INCR inofra:kw_ver:{scope_key}` + `PUBLISH inofra:kw_invalidations`, enforcing alphanumeric **word boundaries** (`TSM` never matches `sportsman`).
   - **Calibrated Real ONNX Models (`asyncio.to_thread` bounded pool):** Embedder `BAAI/bge-small-en-v1.5` (`fastembed`); Reranker `Xenova/ms-marco-MiniLM-L-6-v2` (swappable via config to `BAAI/bge-reranker-base` / `jinaai/jina-reranker-v1-turbo-en`), calling `rerank_pairs([(topic_prompt, item_text)])` + **`sigmoid(logit)`**. All thresholds configurable in `Settings` and empirically calibrated in Task 7.
   - **Text-Hashed Prompt Cache:** Keyed on `sha256(f"{canonical_url}|{sha256(evaluated_text)}|{normalized_prompt}|{complex_rule or ''}|{reranker_model_id}")`.
   - **Race-Free Story Clustering:** Serialized per `topic_id` via Postgres `pg_advisory_xact_lock(hashtext(topic_id))` + `UNIQUE(topic_id, primary_canonical_url)` for open clusters; stores 384-dim `float32` centroid (`BYTEA`) + `entities TEXT[]` in Postgres for `<1 ms` NumPy cosine similarity over 72h active clusters.
   - **Atomic 1× `ScrapeTriggerEvent` Lua Script:** Dedup key `sha256(f"{canonical_url}|NEW_URL")` for `FEED_DISCOVERY` and `sha256(f"{canonical_url}|PAGE_CHANGED|{content_hash}")` for `PAGE_DIFF`. Single Redis Lua script atomically runs `SET key trigger_id NX EX 259200` + `XADD inofra:scrape_triggers`, returning `{1, trigger_id}` or `{0, existing_trigger_id}` so `VerifiedMatchEvent.scrape_trigger_id` always points to the canonical trigger.
4. **Stage 5 (`delivery_worker`, `api`, `web`):**
   - `api` stays lightweight (no Chromium, no reranker): probes/maps dispatch to `probe_worker` via `inofra:probe_jobs`, rejects `complex_rule` (`422`) when `GEMINI_API_KEY` is unset, exposes `/v1/domains/*`, `/v1/topics/{id}/subscriptions`, `/v1/packs/{id}`, `/v1/events/ticket`, `/v1/events/stream`, `/v1/ingest/*`, `/v1/admin/dlq/*`, and low-cardinality Prometheus `/metrics` (optional `METRICS_BEARER_TOKEN`).
   - `web/` includes **4 views** including the interactive **Semantic Domain Map & 7-Layer Probe Inspector** (`ACTIVE`/`DORMANT` section grid).

---

## 5. Core Data Models (Unified, Non-Circular Schema)

- **`Tenant` & `ApiKey`:** `id (UUID)`, `name`, `role (tenant | admin)`, `key_hash`, `llm_daily_quota`, `created_at`.
- **`Topic`:** `id (UUID)`, `tenant_id`, `name`, `prompt`, `keywords[]`, `must_contain[]`, `negative_keywords[]`, `complex_rule`, `sensitivity (strict | balanced | broad)`, `status`, `created_at`.
- **`Domain`:** `id (UUID)`, `root_domain (UNIQUE)`, `scope (DOMAIN_RADAR | DEEP_CRAWL)`, `mapping_status (UNMAPPED | MAPPING | MAPPED | FAILED)`, `max_depth`, `max_pages`, `allow_patterns[]`, `deny_patterns[]`, `discovered_subdomains[]`, `robots_policy`, `politeness_rpm`, `reliability_score`, `last_mapped_at`, `remap_interval_hours`.
- **`DomainSection`:** `id (UUID)`, `domain_id`, `parent_url`, `url_prefix`, `section_title`, `category`, `discovery_origin`, `sample_child_titles[]`, `semantic_summary`, `activation_state (DORMANT | ACTIVE)`, `UNIQUE(domain_id, parent_url)`. *(No circular `source_id` column — linked via `sources.section_id`!)*
- **`Source` (`WatchSurface`):** `id (UUID)`, `domain_id`, `section_id (nullable UNIQUE FK -> domain_sections.id)`, `name`, `canonical_base_url (UNIQUE)`, `domain`, `surface_type`, `tracking_mode (FEED_DISCOVERY | PAGE_DIFF)`, `active_method (L1_WEBHOOK | L1_WEBSUB | L1_STREAM | L2_PUBLIC_API | L3_FEED | L4_SITEMAP | L5_HIDDEN_API | L6_HTML_DIFF | L7_BROWSER)`, `method_config`, `discovered_methods_history`, `etag`, `last_modified`, `last_content_hash`, `last_text_snapshot (BYTEA)`, `emit_recent_hours`, `websub_hub_url`, `websub_lease_expires_at`, `ingest_secret_encrypted`, `stream_cursor`, `avg_update_cadence_sec`, `cache_304_ratio`, `heat_score`, `poll_interval_sec`, `min_interval_sec`, `max_interval_sec`, `next_poll_at`, `status (DORMANT | PROBING | HEALTHY | DEGRADED | RESTRICTED)`, `consecutive_failures`, `baselined_at`.
- **`CrawlFrontierPage`:** `id (UUID)`, `domain_id`, `canonical_url`, `depth`, `discovered_from_url`, `etag`, `last_modified`, `content_hash`, `last_text_snapshot (BYTEA)`, `heat_score`, `change_count`, `leased_until`, `next_check_at`, `status`, `UNIQUE(domain_id, canonical_url)`.
- **`SourcePack` & `SourcePackItem`:** Normalized join rows (`pack_id`, `domain_id` or `source_id`).
- **`TopicSourceLink`:** Normalized many-to-many join (`topic_id`, `source_id`, `domain_id`, `section_id`, `pack_id`, `created_at`) — source of truth for `DORMANT ↔ ACTIVE` reference counts and tenant visibility.
- **`SeenItem`:** `(source_id, canonical_url)` PK, `content_hash`, `last_lastmod_at`, `last_text_snapshot (BYTEA)`, `first_seen_at`.
- **`StoryCluster`:** `id (UUID)`, `topic_id`, `primary_canonical_url`, `canonical_urls[]`, `representative_title`, `centroid_embedding (BYTEA)`, `entities TEXT[]`, `source_count`, `first_seen_at`, `last_seen_at`.
- **`WebhookSubscription`**, **`ScrapeTrigger`**, **`VerifiedMatchEvent`**, **`AlertFeedback`**, **`WebSubPendingIntent`**.
