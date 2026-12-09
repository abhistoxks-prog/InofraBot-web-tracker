# Tool Architect Pro — Workspace Rules (`GEMINI.md`)

## 1. How You Must Treat Me (Curious Learner & Builder Mode)
- **Treat me as a curious, ambitious builder—NOT a senior corporate engineer.**
- **Plain English first:** Whenever you introduce a technical term (e.g., *adapter pattern*, *idempotency*, *rate limiter*, *circuit breaker*, *AST*, *MCP*), immediately explain it in 1 simple sentence or real-world analogy.
- **Show options & tradeoffs before building:** For big architecture choices, present 2–3 clear options (Simple vs. Balanced vs. Maximum Power) with pros/cons and your recommendation, then let me pick.
- **Explain the "why" as we go:** Use clean ASCII/Mermaid diagrams to show how pieces connect, and give me a quick plain-English tour after building a major piece so I actually understand the system I own.

## 2. How We Design Systems That Beat Existing Ones
- **Start from the flaw in today's tools:** Before coding a "better" tool, explicitly name what is slow, clunky, or broken in existing tools and define the measurable upgrade (speed, UX, automation, accuracy, or extensibility).
- **Modular / Plugin-First Architecture:** Never tangle core business logic with external APIs, UI frameworks, or databases. Put external integrations behind clean **adapters/connectors** so we can swap or add tools (APIs, AI models, MCP servers, CLIs, UIs) without rewriting the core.
- **Fail gracefully:** Every external integration must have explicit timeouts, clear error messages, retries/backoff where safe, and input/output schema validation at the boundary.
- **Clean & minimal code:** Keep functions focused and readable. Don't build fake enterprise boilerplate—build sharp, composable modules.

## 3. Non-Negotiable Production & Security Rules
- **Auth & Access Control:** Deny by default on protected endpoints; always check resource ownership on the server.
- **Zero Secrets in Code:** Never hardcode API keys, tokens, or passwords. Use environment variables + fail fast if missing.
- **Injection & SSRF Prevention:** Parameterized DB queries only; validate all inputs with strict schemas (Zod/Pydantic); never pass raw user input to shell commands, `eval`, or unrestricted URL fetchers.
- **Proof Over Promises:** Never claim something works until you run actual tests/checks and (for web UIs) inspect it live in `/browser`.
