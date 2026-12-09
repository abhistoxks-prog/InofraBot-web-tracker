export const API_KEY_STORAGE_KEY = "inofra_api_key";

// ---------------------------------------------------------------------------
// Canonical Enums & Types (aligned with SPEC.md Sections 3 & 6)
// ---------------------------------------------------------------------------

export type TrackingMode = "FEED_DISCOVERY" | "PAGE_DIFF";
export type TrackingModeHint = "AUTO" | "FEED_DISCOVERY" | "PAGE_DIFF";

export type DetectionLayer =
  | "L1_WEBHOOK"
  | "L1_WEBSUB"
  | "L1_STREAM"
  | "L2_PUBLIC_API"
  | "L3_FEED"
  | "L4_SITEMAP"
  | "L5_HIDDEN_API"
  | "L6_HTML_DIFF"
  | "L7_BROWSER";

export type SourceStatus =
  | "DORMANT"
  | "PROBING"
  | "HEALTHY"
  | "DEGRADED"
  | "RESTRICTED";

export type DomainScope = "DOMAIN_RADAR" | "DEEP_CRAWL";
export type MappingStatus = "UNMAPPED" | "MAPPING" | "MAPPED" | "FAILED";
export type ActivationState = "DORMANT" | "ACTIVE";
export type TopicSensitivity = "strict" | "balanced" | "broad";
export type TopicStatus = "ACTIVE" | "PAUSED" | "ARCHIVED";
export type WebhookStatus = "ACTIVE" | "CIRCUIT_OPEN" | "DISABLED";
export type StoryEventType = "NEW_STORY" | "STORY_CORROBORATED" | "PAGE_CHANGED";
export type RobotsPolicy = "RESPECT" | "ADMIN_ALLOW_OVERRIDE";
export type AlertFeedbackType = "FALSE_ALARM" | "USEFUL";
export type L1Mode = "NONE" | "WEBHOOK" | "WEBSUB" | "STREAM";

export type DlqStreamName =
  | "inofra:probe_jobs"
  | "inofra:raw_sightings"
  | "inofra:scrape_triggers"
  | "inofra:match_events";

export interface HealthResponse {
  status: string;
  auth_mode: "standalone" | "gateway";
}

export interface Topic {
  id: string;
  tenant_id: string;
  name: string;
  prompt: string;
  keywords: string[];
  must_contain: string[];
  negative_keywords: string[];
  complex_rule: string | null;
  sensitivity: TopicSensitivity;
  status: TopicStatus;
  created_at: string;
}

export interface Domain {
  id: string;
  root_domain: string;
  scope: DomainScope;
  mapping_status: MappingStatus;
  max_depth: number;
  max_pages: number;
  allow_patterns: string[];
  deny_patterns: string[];
  discovered_subdomains: string[];
  robots_policy: RobotsPolicy;
  politeness_rpm: number;
  reliability_score: number;
  last_mapped_at: string | null;
  remap_interval_hours: number;
  emit_recent_hours: number;
  created_at: string;
}

export interface DomainSection {
  id: string;
  domain_id: string;
  parent_url: string;
  url_prefix: string;
  section_title: string;
  category: string;
  discovery_origin: string;
  sample_child_titles: string[];
  semantic_summary: string;
  activation_state: ActivationState;
  created_at: string;
}

export interface DomainSectionMapItem {
  section: DomainSection;
  topic_count: number;
}

export interface ProbeAttempt {
  layer: DetectionLayer;
  succeeded: boolean;
  latency_ms: number;
  status_code: number | null;
  reason: string;
  candidate_config: Record<string, unknown>;
}

export interface Source {
  id: string;
  domain_id: string | null;
  section_id: string | null;
  owner_tenant_id: string | null;
  name: string;
  canonical_base_url: string;
  domain: string;
  surface_type: string;
  tracking_mode: TrackingMode;
  tracking_mode_hint: TrackingModeHint;
  active_method: DetectionLayer;
  method_config: Record<string, unknown>;
  discovered_methods_history: ProbeAttempt[];
  etag: string | null;
  last_modified: string | null;
  last_content_hash: string | null;
  emit_recent_hours: number;
  websub_hub_url: string | null;
  websub_lease_expires_at: string | null;
  stream_cursor: string | null;
  avg_update_cadence_sec: number | null;
  cache_304_ratio: number;
  heat_score: number;
  poll_interval_sec: number;
  min_interval_sec: number;
  max_interval_sec: number;
  next_poll_at: string | null;
  status: SourceStatus;
  consecutive_failures: number;
  baselined_at: string | null;
  created_at: string;
}

export interface SourcePack {
  id: string;
  name: string;
  description: string;
  is_global: boolean;
  tenant_id: string | null;
  created_at: string;
}

export interface SourcePackItem {
  id: string;
  pack_id: string;
  domain_id: string | null;
  source_id: string | null;
  created_at: string;
}

export interface TopicSourceLink {
  id: string;
  topic_id: string;
  source_id: string | null;
  domain_id: string | null;
  section_id: string | null;
  pack_id: string | null;
  created_at: string;
}

export interface WebhookPublicView {
  id: string;
  tenant_id: string;
  target_url: string;
  event_types: StoryEventType[];
  topic_ids: string[];
  status: WebhookStatus;
  consecutive_failures: number;
  circuit_opened_at: string | null;
  created_at: string;
}

export interface VerifiedMatchEvent {
  id: string;
  tenant_id: string;
  topic_id: string;
  source_id: string | null;
  domain_id: string | null;
  section_id: string | null;
  story_cluster_id: string;
  scrape_trigger_id: string;
  event_type: StoryEventType;
  canonical_url: string;
  title: string;
  snippet: string;
  diff_summary: string | null;
  confidence: number;
  matched_tier: number;
  matched_keywords: string[];
  created_at: string;
}

export type MatchEventMessage = VerifiedMatchEvent;

export interface AlertFeedback {
  id: string;
  event_id: string;
  tenant_id: string;
  topic_id: string;
  feedback_type: AlertFeedbackType;
  added_negative_keyword: string | null;
  created_at: string;
}

export interface StreamMessage {
  stream: string;
  message_id: string;
  payload: Record<string, unknown>;
  delivery_count: number;
}

export interface WorkerHeartbeatView {
  role: string;
  alive: boolean;
  consumer: string | null;
  pid: number | null;
  updated_at: string | null;
}

export interface QueueStreamView {
  stream: string;
  length: number;
  messages: StreamMessage[];
}

export type TrackingStrategy = "DIRECT_URL" | "DOMAIN_MAP";
export type TrackingModeOverride = "AUTO" | "DIRECT_URL" | "DOMAIN_MAP";

export interface TrackingPlan {
  strategy: TrackingStrategy;
  normalized_target: string;
  root_domain: string;
  reason: string;
  derived_name: string;
}

export interface UnifiedTrackResponse {
  plan: TrackingPlan;
  topic: Topic;
  source: Source | null;
  domain: Domain | null;
  activated_section_ids: string[];
}

export interface ManagerIncident {
  id: string;
  severity: "INFO" | "WARN" | "CRITICAL";
  category: string;
  title: string;
  detail: string;
  suggested_solution: string;
  auto_action_taken: string | null;
  detected_at: string;
}

export interface ManagerAuditSnapshot {
  audited_at: string;
  healthy: boolean;
  workers_alive: number;
  workers_total: number;
  queue_depths: Record<string, number>;
  dlq_depths: Record<string, number>;
  incidents: ManagerIncident[];
  auto_actions: string[];
}

export interface DailyDigestReport {
  generated_at: string;
  window_hours: number;
  active_topics: number;
  total_sources: number;
  healthy_sources: number;
  degraded_sources: number;
  detections_last_24h: number;
  open_incidents: number;
  summary: string;
  incidents: ManagerIncident[];
}

// ---------------------------------------------------------------------------
// API Key Storage Helpers (sessionStorage by default; clears when tab closes)
// ---------------------------------------------------------------------------

export function getStoredApiKey(): string {
  try {
    const sessionVal = window.sessionStorage.getItem(API_KEY_STORAGE_KEY);
    if (sessionVal) return sessionVal;
    // One-time migration from legacy localStorage into sessionStorage
    const legacyVal = window.localStorage.getItem(API_KEY_STORAGE_KEY);
    if (legacyVal) {
      window.sessionStorage.setItem(API_KEY_STORAGE_KEY, legacyVal);
      window.localStorage.removeItem(API_KEY_STORAGE_KEY);
      return legacyVal;
    }
    return "";
  } catch {
    return "";
  }
}

export function setStoredApiKey(key: string): void {
  try {
    const trimmed = key.trim();
    // Always clear legacy localStorage copy so keys never persist indefinitely
    window.localStorage.removeItem(API_KEY_STORAGE_KEY);
    if (trimmed) {
      window.sessionStorage.setItem(API_KEY_STORAGE_KEY, trimmed);
    } else {
      window.sessionStorage.removeItem(API_KEY_STORAGE_KEY);
    }
  } catch {
    // Ignore storage quota/privacy mode errors
  }
}

export function clearStoredApiKey(): void {
  try {
    window.sessionStorage.removeItem(API_KEY_STORAGE_KEY);
    window.localStorage.removeItem(API_KEY_STORAGE_KEY);
  } catch {
    // Ignore
  }
}

// ---------------------------------------------------------------------------
// Core Fetch Client
// ---------------------------------------------------------------------------

export class ApiError extends Error {
  readonly status: number;
  readonly detail: string;

  constructor(status: number, detail: string) {
    super(detail);
    this.name = "ApiError";
    this.status = status;
    this.detail = detail;
  }
}

async function parseErrorDetail(res: Response): Promise<string> {
  const contentType = res.headers.get("content-type") ?? "";
  try {
    if (contentType.includes("application/json")) {
      const data = (await res.json()) as { detail?: unknown; message?: unknown };
      if (typeof data.detail === "string") return data.detail;
      if (Array.isArray(data.detail)) {
        return data.detail
          .map((item) =>
            typeof item === "object" && item !== null && "msg" in item
              ? String((item as { msg: unknown }).msg)
              : JSON.stringify(item)
          )
          .join("; ");
      }
      if (typeof data.message === "string") return data.message;
    }
    const text = await res.text();
    return text || `HTTP ${res.status} ${res.statusText}`;
  } catch {
    return `HTTP ${res.status} ${res.statusText}`;
  }
}

const DEFAULT_REQUEST_TIMEOUT_MS = 15_000;

async function apiRequest<T>(
  path: string,
  options: RequestInit & { auth?: boolean; timeoutMs?: number } = {}
): Promise<T> {
  const {
    auth = true,
    timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
    headers: customHeaders,
    signal: externalSignal,
    ...rest
  } = options;
  const headers = new Headers(customHeaders);

  if (rest.body !== undefined && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  if (auth) {
    const apiKey = getStoredApiKey();
    if (apiKey) {
      headers.set("Authorization", `Bearer ${apiKey}`);
    }
  }

  const controller = new AbortController();
  let timedOut = false;
  const timer = window.setTimeout(() => {
    timedOut = true;
    controller.abort();
  }, timeoutMs);

  const onExternalAbort = () => controller.abort();
  if (externalSignal) {
    if (externalSignal.aborted) {
      window.clearTimeout(timer);
      controller.abort();
    } else {
      externalSignal.addEventListener("abort", onExternalAbort, { once: true });
    }
  }

  let res: Response;
  try {
    res = await fetch(path, {
      ...rest,
      headers,
      signal: controller.signal,
    });
  } catch (err) {
    if (timedOut) {
      throw new ApiError(408, `Request timed out after ${Math.round(timeoutMs / 1000)}s`);
    }
    throw err;
  } finally {
    window.clearTimeout(timer);
    if (externalSignal) {
      externalSignal.removeEventListener("abort", onExternalAbort);
    }
  }

  if (!res.ok) {
    const detail = await parseErrorDetail(res);
    throw new ApiError(res.status, detail);
  }

  if (res.status === 204) {
    return undefined as T;
  }

  return (await res.json()) as T;
}

// ---------------------------------------------------------------------------
// Health (6.1)
// ---------------------------------------------------------------------------

export function getHealth(): Promise<HealthResponse> {
  return apiRequest<HealthResponse>("/health", { auth: false });
}

// ---------------------------------------------------------------------------
// Domains (6.2)
// ---------------------------------------------------------------------------

export function mapDomain(
  root_domain: string,
  emit_recent_hours = 24
): Promise<{ domain: Domain; queued: boolean }> {
  return apiRequest("/v1/domains/map", {
    method: "POST",
    body: JSON.stringify({ root_domain, emit_recent_hours }),
  });
}

export function listDomains(): Promise<{ items: Domain[] }> {
  return apiRequest("/v1/domains");
}

export function getDomainMap(
  domainId: string
): Promise<{ domain: Domain; sections: DomainSectionMapItem[] }> {
  return apiRequest(`/v1/domains/${encodeURIComponent(domainId)}/map`);
}

export function updateDomainScope(
  domainId: string,
  body: {
    scope: DomainScope;
    max_depth?: number | null;
    max_pages?: number | null;
    robots_policy?: RobotsPolicy | null;
    emit_recent_hours?: number | null;
  }
): Promise<{ domain: Domain }> {
  return apiRequest(`/v1/domains/${encodeURIComponent(domainId)}/scope`, {
    method: "PATCH",
    body: JSON.stringify(body),
  });
}

export function backfillDomain(
  domainId: string,
  emit_recent_hours: number
): Promise<{ domain: Domain; affected_source_ids: string[] }> {
  return apiRequest(`/v1/domains/${encodeURIComponent(domainId)}/backfill`, {
    method: "POST",
    body: JSON.stringify({ emit_recent_hours }),
  });
}

// ---------------------------------------------------------------------------
// Topics & Subscriptions (6.3)
// ---------------------------------------------------------------------------

export interface CreateTopicPayload {
  name: string;
  prompt: string;
  keywords?: string[];
  must_contain?: string[];
  negative_keywords?: string[];
  complex_rule?: string | null;
  sensitivity?: TopicSensitivity;
}

export interface UpdateTopicPayload {
  name?: string;
  prompt?: string;
  keywords?: string[];
  must_contain?: string[];
  negative_keywords?: string[];
  complex_rule?: string | null;
  sensitivity?: TopicSensitivity;
  status?: TopicStatus;
}

export function createTopic(
  body: CreateTopicPayload
): Promise<{ topic: Topic }> {
  return apiRequest("/v1/topics", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function listTopics(): Promise<{ items: Topic[] }> {
  return apiRequest("/v1/topics");
}

export function getTopic(
  topicId: string
): Promise<{ topic: Topic; subscriptions: TopicSourceLink[] }> {
  return apiRequest(`/v1/topics/${encodeURIComponent(topicId)}`);
}

export function updateTopic(
  topicId: string,
  body: UpdateTopicPayload
): Promise<{ topic: Topic }> {
  return apiRequest(`/v1/topics/${encodeURIComponent(topicId)}`, {
    method: "PATCH",
    body: JSON.stringify(body),
  });
}

export function deleteTopic(topicId: string): Promise<void> {
  return apiRequest(`/v1/topics/${encodeURIComponent(topicId)}`, {
    method: "DELETE",
  });
}

export interface AddSubscriptionPayload {
  source_id?: string | null;
  domain_id?: string | null;
  pack_id?: string | null;
  url?: string | null;
  tracking_mode_hint?: TrackingModeHint;
}

export function addTopicSubscription(
  topicId: string,
  body: AddSubscriptionPayload
): Promise<{ links: TopicSourceLink[]; activated_section_ids: string[] }> {
  return apiRequest(`/v1/topics/${encodeURIComponent(topicId)}/subscriptions`, {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function removeTopicSubscription(
  topicId: string,
  linkId: string
): Promise<void> {
  return apiRequest(
    `/v1/topics/${encodeURIComponent(topicId)}/subscriptions/${encodeURIComponent(linkId)}`,
    {
      method: "DELETE",
    }
  );
}

// ---------------------------------------------------------------------------
// Sources & Probing (6.4)
// ---------------------------------------------------------------------------

export function probeSource(body: {
  url: string;
  name?: string | null;
  tracking_mode_hint?: TrackingModeHint;
  emit_recent_hours?: number;
}): Promise<{ source: Source; job_id: string }> {
  return apiRequest("/v1/sources/probe", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function createSource(body: {
  url: string;
  name: string;
  tracking_mode_hint?: TrackingModeHint;
  emit_recent_hours?: number;
  l1_mode?: L1Mode;
}): Promise<{ source: Source; ingest_secret_once: string | null }> {
  return apiRequest("/v1/sources", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function listSources(): Promise<{ items: Source[] }> {
  return apiRequest("/v1/sources");
}

export function getSource(sourceId: string): Promise<{ source: Source }> {
  return apiRequest(`/v1/sources/${encodeURIComponent(sourceId)}`);
}

export function reprobeSource(
  sourceId: string
): Promise<{ job_id: string; source_id: string }> {
  return apiRequest(`/v1/sources/${encodeURIComponent(sourceId)}/reprobe`, {
    method: "POST",
  });
}

export function adminUpdateSource(
  sourceId: string,
  body: {
    status?: SourceStatus | null;
    poll_interval_sec?: number | null;
    emit_recent_hours?: number | null;
  }
): Promise<{ source: Source }> {
  return apiRequest(`/v1/sources/${encodeURIComponent(sourceId)}/admin`, {
    method: "PATCH",
    body: JSON.stringify(body),
  });
}

export function backfillSource(
  sourceId: string,
  emit_recent_hours: number
): Promise<{ source: Source }> {
  return apiRequest(`/v1/sources/${encodeURIComponent(sourceId)}/backfill`, {
    method: "POST",
    body: JSON.stringify({ emit_recent_hours }),
  });
}

export function deleteSource(sourceId: string): Promise<void> {
  return apiRequest(`/v1/sources/${encodeURIComponent(sourceId)}`, {
    method: "DELETE",
  });
}

// ---------------------------------------------------------------------------
// Source Packs (6.5)
// ---------------------------------------------------------------------------

export function createPack(body: {
  name: string;
  description?: string;
  is_global?: boolean;
  source_ids?: string[];
  domain_ids?: string[];
}): Promise<{ pack: SourcePack; items: SourcePackItem[] }> {
  return apiRequest("/v1/packs", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function listPacks(): Promise<{ items: SourcePack[] }> {
  return apiRequest("/v1/packs");
}

export function getPack(
  packId: string
): Promise<{ pack: SourcePack; items: SourcePackItem[] }> {
  return apiRequest(`/v1/packs/${encodeURIComponent(packId)}`);
}

export function updatePack(
  packId: string,
  body: {
    name?: string;
    description?: string;
    source_ids?: string[];
    domain_ids?: string[];
  }
): Promise<{ pack: SourcePack; items: SourcePackItem[] }> {
  return apiRequest(`/v1/packs/${encodeURIComponent(packId)}`, {
    method: "PATCH",
    body: JSON.stringify(body),
  });
}

export function deletePack(packId: string): Promise<void> {
  return apiRequest(`/v1/packs/${encodeURIComponent(packId)}`, {
    method: "DELETE",
  });
}

// ---------------------------------------------------------------------------
// Webhooks (6.6)
// ---------------------------------------------------------------------------

export function createWebhook(body: {
  target_url: string;
  secret: string;
  event_types?: StoryEventType[];
  topic_ids?: string[];
}): Promise<{ webhook: WebhookPublicView }> {
  return apiRequest("/v1/webhooks", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function listWebhooks(): Promise<{ items: WebhookPublicView[] }> {
  return apiRequest("/v1/webhooks");
}

export function deleteWebhook(webhookId: string): Promise<void> {
  return apiRequest(`/v1/webhooks/${encodeURIComponent(webhookId)}`, {
    method: "DELETE",
  });
}

// ---------------------------------------------------------------------------
// Events, Single-Use SSE Tickets & Feedback (6.7)
// ---------------------------------------------------------------------------

export function createEventsTicket(): Promise<{
  ticket: string;
  expires_in_sec: number;
}> {
  return apiRequest("/v1/events/ticket", {
    method: "POST",
  });
}

export function listEvents(params?: {
  topic_id?: string | null;
  limit?: number;
  offset?: number;
}): Promise<{ items: VerifiedMatchEvent[] }> {
  const qs = new URLSearchParams();
  if (params?.topic_id) qs.set("topic_id", params.topic_id);
  if (params?.limit !== undefined) qs.set("limit", String(params.limit));
  if (params?.offset !== undefined) qs.set("offset", String(params.offset));
  const query = qs.toString();
  return apiRequest(`/v1/events${query ? `?${query}` : ""}`);
}

export function submitEventFeedback(
  eventId: string,
  body: {
    feedback_type: AlertFeedbackType;
    negative_keyword?: string | null;
  }
): Promise<{ feedback: AlertFeedback; topic: Topic }> {
  return apiRequest(`/v1/events/${encodeURIComponent(eventId)}/feedback`, {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export type SseConnectionState =
  | "DISCONNECTED"
  | "CONNECTING"
  | "LIVE"
  | "RECONNECTING"
  | "AUTH_ERROR";

export interface SseSubscriptionHandle {
  close: () => void;
}

/**
 * Acquires a single-use 60s SSE ticket (`POST /v1/events/ticket`), opens
 * `EventSource("/v1/events/stream?ticket=...")`, listens for `event: match`,
 * and automatically reconnects with exponential backoff (re-issuing a fresh
 * single-use ticket on every reconnect).
 */
export function connectMatchStream(callbacks: {
  onMatch: (event: MatchEventMessage) => void;
  onStateChange: (state: SseConnectionState, error?: string) => void;
}): SseSubscriptionHandle {
  let closed = false;
  let source: EventSource | null = null;
  let retryTimer: number | null = null;
  let attempt = 0;

  const cleanupSource = () => {
    if (source) {
      source.close();
      source = null;
    }
  };

  const MAX_RECONNECT_ATTEMPTS = 12;

  const scheduleReconnect = (reason: string) => {
    if (closed) return;
    attempt += 1;
    if (attempt > MAX_RECONNECT_ATTEMPTS) {
      callbacks.onStateChange(
        "DISCONNECTED",
        `Stopped reconnecting after ${MAX_RECONNECT_ATTEMPTS} attempts: ${reason}`
      );
      return;
    }
    const baseDelayMs = Math.min(30_000, 1000 * Math.pow(2, Math.min(attempt - 1, 4)));
    // Add +/-25% jitter to prevent thundering-herd reconnects on API restart
    const jitterFactor = 0.75 + Math.random() * 0.5;
    const delayMs = Math.round(baseDelayMs * jitterFactor);
    callbacks.onStateChange("RECONNECTING", reason);
    retryTimer = window.setTimeout(() => {
      void start();
    }, delayMs);
  };

  const start = async () => {
    if (closed) return;
    cleanupSource();

    const apiKey = getStoredApiKey();
    if (!apiKey) {
      callbacks.onStateChange("DISCONNECTED", "No API key configured");
      return;
    }

    callbacks.onStateChange(attempt === 0 ? "CONNECTING" : "RECONNECTING");

    try {
      const { ticket } = await createEventsTicket();
      if (closed) return;

      const streamUrl = `/v1/events/stream?ticket=${encodeURIComponent(ticket)}`;
      const es = new EventSource(streamUrl);
      source = es;

      es.onopen = () => {
        if (closed) return;
        attempt = 0;
        callbacks.onStateChange("LIVE");
      };

      es.addEventListener("match", (evt: MessageEvent<string>) => {
        if (closed) return;
        try {
          const parsed = JSON.parse(evt.data) as MatchEventMessage;
          callbacks.onMatch(parsed);
        } catch {
          // Ignore malformed event frame without dropping stream
        }
      });

      es.onerror = () => {
        if (closed) return;
        cleanupSource();
        scheduleReconnect("SSE stream disconnected; re-acquiring ticket");
      };
    } catch (err) {
      if (closed) return;
      if (err instanceof ApiError && (err.status === 401 || err.status === 403)) {
        callbacks.onStateChange("AUTH_ERROR", err.detail);
        return;
      }
      const message = err instanceof Error ? err.message : "Failed to acquire SSE ticket";
      scheduleReconnect(message);
    }
  };

  void start();

  return {
    close: () => {
      closed = true;
      if (retryTimer !== null) {
        window.clearTimeout(retryTimer);
        retryTimer = null;
      }
      cleanupSource();
      callbacks.onStateChange("DISCONNECTED");
    },
  };
}

// ---------------------------------------------------------------------------
// Admin DLQ (6.9)
// ---------------------------------------------------------------------------

export function getAdminDlq(): Promise<{
  streams: Record<string, StreamMessage[]>;
}> {
  return apiRequest("/v1/admin/dlq");
}

export function replayAdminDlq(
  stream: DlqStreamName | string,
  body?: { message_ids?: string[] | null; count?: number }
): Promise<{ stream: string; replayed_count: number }> {
  return apiRequest(`/v1/admin/dlq/${encodeURIComponent(stream)}/replay`, {
    method: "POST",
    body: JSON.stringify(body ?? {}),
  });
}

export function getAdminWorkers(): Promise<{ workers: WorkerHeartbeatView[] }> {
  return apiRequest("/v1/admin/workers");
}

export function getAdminQueues(): Promise<{ queues: QueueStreamView[] }> {
  return apiRequest("/v1/admin/queues");
}

export function purgeAdminQueue(
  stream: DlqStreamName | string,
  body?: { message_ids?: string[] | null }
): Promise<{ stream: string; purged_count: number }> {
  return apiRequest(`/v1/admin/queues/${encodeURIComponent(stream)}/purge`, {
    method: "POST",
    body: JSON.stringify(body ?? {}),
  });
}

// ---------------------------------------------------------------------------
// Manager Agent & Unified Track
// ---------------------------------------------------------------------------

export function trackTarget(body: {
  prompt: string;
  target: string;
  lookback_hours?: number;
  mode?: TrackingModeOverride;
  name?: string | null;
  keywords?: string[];
  negative_keywords?: string[];
  sensitivity?: TopicSensitivity;
  tracking_mode_hint?: TrackingModeHint;
}): Promise<UnifiedTrackResponse> {
  return apiRequest("/v1/track", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

export function getManagerStatus(): Promise<ManagerAuditSnapshot> {
  return apiRequest("/v1/manager/status");
}

export function runManagerAudit(auto_heal = true): Promise<ManagerAuditSnapshot> {
  return apiRequest("/v1/manager/audit", {
    method: "POST",
    body: JSON.stringify({ auto_heal }),
  });
}

export function getManagerReport(): Promise<DailyDigestReport> {
  return apiRequest("/v1/manager/report");
}
