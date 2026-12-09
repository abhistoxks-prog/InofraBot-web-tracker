---
name: architect-new-tool
description: >-
  Designs and builds advanced, modular, multi-integration tools and new system
  architectures that improve on existing solutions, while guiding the user in
  plain English as a curious builder. Use when inventing a new tool, system,
  platform, or multi-integration product from scratch.
---

# Architect New Tool (Curious Builder Edition)

Follow these 4 stages in order. Never skip straight to coding a large tool.

## Stage 1: Plain-English Discovery (Why & What)
Ask the user 4–6 clear, jargon-free questions to lock down:
1. **What problem are we solving?** What existing tool/workflow sucks today, and why?
2. **What makes ours noticeably better?** (e.g., 10x faster, combines 3 tools into 1, smarter automation, cleaner UI).
3. **What needs to plug in?** (APIs, databases, AI models, local files, CLI, web dashboard, MCP server).
4. **Who uses it & how?** (just you locally, your team, or public customers?).

## Stage 2: Architecture Options & Visual Blueprint
Before writing implementation code:
1. Read [architecture-patterns.md](./references/architecture-patterns.md) if designing a multi-integration system, plugin engine, or hybrid CLI+UI+MCP tool.
2. Present **2–3 architecture options** in plain English (e.g., *Lean Core + Adapters* vs. *Event Pipeline* vs. *Plugin Registry*) with:
   - A simple ASCII or Mermaid diagram showing how data flows from input -> core -> integrations -> output.
   - Pros, cons, and why you recommend one option.
   - Plain-English explanation of any technical concept used.
3. Wait for the user to choose or approve the plan.

## Stage 3: Build in Verifiable Slices
Build from the inside out so each layer works independently:
1. **Core Engine + Contracts:** Define data models, validation schemas, and adapter interfaces first, with unit tests.
2. **Integrations / Connectors:** Build each external connector behind its adapter interface with timeouts, retries, and mock/dry-run tests.
3. **Surface Layer (CLI / Web UI / MCP):** Connect the user-facing interface cleanly to the core engine without duplicating logic.
4. **Security Pass:** Verify auth/ownership (if multi-user), no hardcoded secrets, input validation, and safe error handling.

## Stage 4: Verification & Plain-English System Tour
1. Run all unit/integration tests and builds; if there is a web UI, verify it live using `/browser`.
2. Give the user a **short, plain-English tour** of the folders created, how the pieces talk to each other, and how to add a new integration later.
