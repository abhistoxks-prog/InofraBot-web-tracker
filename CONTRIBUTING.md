# Contributing to Inofrabot Web-Tracker

Thank you for contributing! We welcome bug fixes, new L2 site adapters, performance improvements, and documentation updates.

## Quick Development Setup

```bash
git clone https://github.com/abhistoxks-prog/InofraBot-web-tracker.git
cd InofraBot-web-tracker
python scripts/setup.py
```

## Running Tests & Linters

Before opening a pull request, make sure all backend and frontend checks pass:

```bash
# Backend
uv run ruff check core integrations workers api tests scripts
uv run pytest tests/core tests/api tests/workers -q

# Frontend
npm --prefix web run lint
npm --prefix web run test
npm --prefix web run build
```

## Architecture Guidelines

- **`core/`** must stay pure and dependency-light: depend only on `typing.Protocol` interfaces in `core/ports/`.
- **`integrations/`** holds all external I/O (Postgres, Redis, Qdrant, ONNX ML, Playwright, SSRF-safe HTTP, L1–L7 adapters).
- **Adding a new L2 Curated Public API Provider:**
  1. Implement `CuratedApiProvider` in `integrations/source_adapters/providers/`.
  2. Register it in `DEFAULT_PROVIDERS` in `integrations/source_adapters/providers/__init__.py`.
  3. Add unit tests in `tests/core/test_probing_and_adapters.py`.
- Never commit secrets, `.env` files, or local cache directories.

## Pull Request Process

1. Fork the repository and create a branch from `main`.
2. Keep PRs focused and include tests for new behavior or bug fixes.
3. Verify CI passes on your branch and open a pull request with a clear summary.
