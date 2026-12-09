# Reusable Architecture Patterns (Plain-English Reference)

Use these patterns to design tools that stay clean even as you plug in many APIs, AI models, UIs, and automations.

## 1. Core + Adapters (Hexagonal / Ports & Adapters)
- **Plain-English Idea:** Put your tool's real brain in a `core/` folder that knows nothing about outside apps. Create an `integrations/` folder where each outside service (OpenAI/Gemini, Postgres, GitHub, Slack, Broker API) implements the same simple contract (e.g., `fetch()`, `execute()`, `healthCheck()`).
- **Why it beats messy scripts:** You can add 5 new integrations or swap databases without touching your core logic.

## 2. Pipeline + Stage Contracts (For Data, Research & AI Tools)
- **Plain-English Idea:** Break complex work into small, single-purpose stages: `Ingest -> Normalize -> Analyze/Enrich -> Verify -> Output`. Each stage takes a strictly validated input and returns a strictly validated output.
- **Why it beats monolithic scripts:** You can cache intermediate results, retry a failed stage without restarting from zero, and test every stage in isolation.

## 3. Multi-Surface Tool (Same Core, 3 Interfaces)
- **Plain-English Idea:** Build the core once as a clean library, then expose thin wrappers on top of it:
  - `cli/` for fast terminal usage & scripting
  - `web/` or `api/` for dashboards & team usage
  - `mcp/` (or `mcp-app-development`) so AI agents like Antigravity can call your tool directly
- **Why it's powerful:** You never maintain duplicate logic between your UI, CLI, and AI agent tools.

## 4. Safety & Reliability Wrappers for Every Integration
- Always wrap external calls with:
  - **Timeout** (never hang forever)
  - **Bounded Retry + Backoff** (only on safe/idempotent reads or with idempotency keys)
  - **Schema Validation** (reject malformed external responses at the border)
  - **Dry-Run Mode** (simulate side effects before touching live data)
