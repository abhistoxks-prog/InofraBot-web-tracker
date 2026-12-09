---
name: upgrade-system
description: >-
  Audits an existing tool, script, or codebase to identify bottlenecks, design
  flaws, and UX friction, then designs and builds a cleaner, faster, more
  reliable v2 architecture in plain English. Use when improving an existing tool
  into something significantly better.
---

# Upgrade Existing System (v1 -> v2)

1. **Diagnose Today's Tool Honestly:**
   - Inspect the current codebase/tool and list the top 3–5 real problems (tight coupling, slow I/O, fragile error handling, security gaps, clunky UX, hard-to-add integrations).
   - Explain each problem in plain English with exact file/line evidence.
2. **Design the v2 Upgrade:**
   - Show a side-by-side comparison: **Current v1 vs. Proposed v2** (speed, modularity, safety, developer/user experience).
   - Keep a safe migration path so existing features don't break mid-upgrade.
3. **Execute Incrementally:**
   - Add tests around current behavior first (characterization tests) before refactoring.
   - Extract core logic from external integrations, remove dead complexity (`ponytail`), and add proper validation/error handling.
4. **Prove the Improvement:**
   - Run tests/benchmarks before and after, and summarize in plain English what improved and why.
