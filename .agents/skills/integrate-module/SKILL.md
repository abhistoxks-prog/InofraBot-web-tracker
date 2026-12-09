---
name: integrate-module
description: >-
  Cleanly integrates a new API, MCP server, AI model, database, or external tool
  into an existing system using isolated adapters, strict schema validation,
  timeouts, retries, and secret safety. Use when connecting multiple tools or
  adding a new integration.
---

# Integrate New Module / Service Safely

1. **Define the Contract First:**
   - Decide what the core system needs from this integration (inputs, outputs, error states) without leaking vendor-specific quirks into the core.
2. **Build an Isolated Adapter:**
   - Create a dedicated module under `integrations/<service_name>/` (or matching project structure).
   - Load credentials strictly from environment variables (never hardcode keys).
3. **Add Reliability & Security Rails:**
   - Enforce request timeouts, explicit error handling, rate-limit awareness, and response schema validation.
   - If the integration fetches user-supplied URLs, guard against SSRF; if it receives webhooks, verify signatures.
   - Add a dry-run or mock mode for fast local testing.
4. **Test & Document:**
   - Write unit tests (mocked responses + failure/timeout cases) and verify integration cleanly without breaking existing modules.
