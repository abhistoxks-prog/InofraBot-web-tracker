# Inofra Web-Tracker Plug-and-Play SDK

Plug `web-tracker` into **Inofra** (or any parent backend) as a single standalone unit — no copy-pasting internal modules.

## 1. Run as a Single Unified Plug-in Service

1. Configure `.env`:
   - Set `WEBHOOK_ALLOWED_INTERNAL_HOSTS=localhost,inofra-backend` (if delivering webhooks to a local/Docker/VPC service; defaults to empty/fail-closed).
   - Optionally set `AUTH_MODE=gateway` + `GATEWAY_SHARED_SECRET=<secret>` for seamless multi-tenant HMAC auth.
2. Start the API + unified worker (1 worker process sharing DB, Redis, ONNX, and Playwright pools):
   ```bash
   uvicorn api.main:create_app --factory --host 0.0.0.0 --port 8000
   python -m workers.runner all
   ```

## 2. TypeScript Client (`sdk/ts/inofra-tracker-client.ts`)

Zero npm dependencies (uses Node 18+/20+ `fetch` and `node:crypto`):

```ts
import { InofraWebTrackerClient, verifyWebhookSignature } from './inofra-tracker-client';

const tracker = new InofraWebTrackerClient({
  baseUrl: process.env.WEB_TRACKER_URL!,
  auth: { mode: 'standalone', apiKey: process.env.WEB_TRACKER_API_KEY! },
});

// Idempotent registration (safe to retry)
await tracker.track(
  { prompt: 'OpenAI model launches and pricing changes', target: 'openai.com', lookback_hours: 24 },
  { idempotencyKey: `stream:${streamId}:openai.com` }
);

// Verify inbound signed webhooks in Express/Fastify
const ok = verifyWebhookSignature({
  secret: process.env.WEB_TRACKER_WEBHOOK_SECRET!,
  rawBody: req.rawBody,
  signatureHeader: req.header('x-inofra-signature'),
  timestampHeader: req.header('x-inofra-timestamp'),
});
```

## 3. Python Client (`sdk/python/client.py`)

```python
from sdk.python import InofraWebTrackerClient, verify_webhook_signature
```
