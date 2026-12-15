/**
 * Zero-dependency TypeScript client & webhook verifier for Inofra Web-Tracker.
 *
 * Drop this single file into any Node.js (18+/20+) / TypeScript backend
 * to plug in web-tracker as a standalone service with zero extra npm dependencies.
 */

import crypto from 'node:crypto';

export type TrackerAuthConfig =
  | { mode: 'standalone'; apiKey: string }
  | { mode: 'gateway'; sharedSecret: string; tenantId: string; role?: 'MEMBER' | 'ADMIN' };

export interface TrackerClientConfig {
  baseUrl: string;
  auth: TrackerAuthConfig;
  timeoutMs?: number;
}

export interface TrackRequest {
  prompt: string;
  target: string;
  lookback_hours?: number;
  mode?: 'AUTO' | 'DIRECT_URL' | 'DOMAIN_MAP';
  name?: string;
  keywords?: string[];
  negative_keywords?: string[];
  sensitivity?: 'HIGH_RECALL' | 'BALANCED' | 'HIGH_PRECISION';
  tracking_mode_hint?: 'AUTO' | 'FEED_DISCOVERY' | 'PAGE_DIFF';
}

export interface TrackResponse {
  plan: {
    strategy: 'DIRECT_URL' | 'DOMAIN_MAP';
    normalized_target: string;
    root_domain: string;
    reason: string;
    derived_name: string;
  };
  topic: { id: string; name: string; prompt: string; status: string };
  source?: { id: string; canonical_base_url: string; status: string } | null;
  domain?: { id: string; root_domain: string; mapping_status: string } | null;
  activated_section_ids: string[];
}

export interface BatchTrackResponse {
  results: TrackResponse[];
  errors: Array<{ index: number; target: string; detail: string }>;
}

export interface RegisterWebhookRequest {
  target_url: string;
  secret: string;
  event_types?: Array<'NEW_STORY' | 'STORY_CORROBORATED' | 'PAGE_CHANGED'>;
  topic_ids?: string[];
}

export interface WebhookTestResult {
  succeeded: boolean;
  status_code: number | null;
  error: string;
}

export class TrackerApiError extends Error {
  readonly status: number;
  readonly body: unknown;

  constructor(status: number, message: string, body: unknown) {
    super(`WebTracker HTTP ${status}: ${message}`);
    this.name = 'TrackerApiError';
    this.status = status;
    this.body = body;
  }
}

/**
 * Verify an inbound `X-Inofra-Signature` + `X-Inofra-Timestamp` webhook request.
 * Uses constant-time comparison and enforces a replay skew window (default 300s).
 */
export function verifyWebhookSignature(opts: {
  secret: string;
  rawBody: string | Buffer;
  signatureHeader: string | undefined | null;
  timestampHeader: string | undefined | null;
  maxSkewSec?: number;
  nowEpochSec?: number;
}): boolean {
  const { secret, rawBody, signatureHeader, timestampHeader } = opts;
  if (!secret || !signatureHeader || !timestampHeader) return false;

  const ts = Number.parseInt(timestampHeader.trim(), 10);
  if (!Number.isFinite(ts)) return false;

  const nowSec = opts.nowEpochSec ?? Math.floor(Date.now() / 1000);
  const maxSkew = opts.maxSkewSec ?? 300;
  if (Math.abs(nowSec - ts) > maxSkew) return false;

  const bodyBuf = typeof rawBody === 'string' ? Buffer.from(rawBody, 'utf8') : rawBody;
  const signedPayload = Buffer.concat([Buffer.from(`${ts}.`, 'utf8'), bodyBuf]);
  const expected = `sha256=${crypto.createHmac('sha256', secret).update(signedPayload).digest('hex')}`;

  const expectedBuf = Buffer.from(expected, 'utf8');
  const providedBuf = Buffer.from(signatureHeader.trim(), 'utf8');
  if (expectedBuf.length !== providedBuf.length) return false;
  return crypto.timingSafeEqual(expectedBuf, providedBuf);
}

export class InofraWebTrackerClient {
  private readonly baseUrl: string;
  private readonly auth: TrackerAuthConfig;
  private readonly timeoutMs: number;

  constructor(config: TrackerClientConfig) {
    this.baseUrl = config.baseUrl.replace(/\/+$/, '');
    this.auth = config.auth;
    this.timeoutMs = config.timeoutMs ?? 15_000;
  }

  private buildAuthHeaders(): Record<string, string> {
    if (this.auth.mode === 'standalone') {
      return { Authorization: `Bearer ${this.auth.apiKey}` };
    }
    const ts = String(Math.floor(Date.now() / 1000));
    const role = this.auth.role ?? 'MEMBER';
    const sig = crypto
      .createHmac('sha256', this.auth.sharedSecret)
      .update(`${ts}.${this.auth.tenantId}.${role}`)
      .digest('hex');
    return {
      'X-Tenant-Id': this.auth.tenantId,
      'X-Tenant-Role': role,
      'X-Gateway-Timestamp': ts,
      'X-Gateway-Signature': sig,
    };
  }

  private async request<T>(
    method: string,
    path: string,
    opts?: { body?: unknown; extraHeaders?: Record<string, string> }
  ): Promise<T> {
    const headers: Record<string, string> = {
      Accept: 'application/json',
      ...this.buildAuthHeaders(),
      ...(opts?.extraHeaders ?? {}),
    };
    let serialized: string | undefined;
    if (opts?.body !== undefined) {
      headers['Content-Type'] = 'application/json';
      serialized = JSON.stringify(opts.body);
    }

    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: serialized,
      signal: AbortSignal.timeout(this.timeoutMs),
    });

    if (res.status === 204) return undefined as T;

    const text = await res.text();
    let parsed: unknown = text;
    try {
      parsed = text ? JSON.parse(text) : null;
    } catch {
      // Keep raw text for error diagnostics
    }

    if (!res.ok) {
      const detail =
        typeof parsed === 'object' && parsed !== null && 'detail' in parsed
          ? String((parsed as { detail: unknown }).detail)
          : res.statusText;
      throw new TrackerApiError(res.status, detail, parsed);
    }
    return parsed as T;
  }

  health(): Promise<{ status: string }> {
    return this.request('GET', '/health');
  }

  ready(): Promise<{ status: string; dependencies: Record<string, boolean> }> {
    return this.request('GET', '/ready');
  }

  track(payload: TrackRequest, opts?: { idempotencyKey?: string }): Promise<TrackResponse> {
    const extraHeaders = opts?.idempotencyKey
      ? { 'Idempotency-Key': opts.idempotencyKey }
      : undefined;
    return this.request('POST', '/v1/track', { body: payload, extraHeaders });
  }

  batchTrack(items: TrackRequest[]): Promise<BatchTrackResponse> {
    return this.request('POST', '/v1/track/batch', { body: { items } });
  }

  registerWebhook(payload: RegisterWebhookRequest): Promise<{ webhook: { id: string; status: string } }> {
    return this.request('POST', '/v1/webhooks', { body: payload });
  }

  resetWebhook(webhookId: string): Promise<{ webhook: { id: string; status: string } }> {
    return this.request('POST', `/v1/webhooks/${encodeURIComponent(webhookId)}/reset`);
  }

  testWebhook(webhookId: string): Promise<WebhookTestResult> {
    return this.request('POST', `/v1/webhooks/${encodeURIComponent(webhookId)}/test`);
  }

  deleteWebhook(webhookId: string): Promise<void> {
    return this.request('DELETE', `/v1/webhooks/${encodeURIComponent(webhookId)}`);
  }
}
