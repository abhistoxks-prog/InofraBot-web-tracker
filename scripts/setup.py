"""Cross-platform one-command setup script for Semantic Web-Tracker.

Usage:
    python scripts/setup.py
    python scripts/setup.py --skip-install
"""

from __future__ import annotations

import argparse
import base64
import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def _generate_fernet_key() -> str:
    """Generate a URL-safe base64 32-byte Fernet key using stdlib only."""
    return base64.urlsafe_b64encode(os.urandom(32)).decode("ascii")


def _check_tools() -> None:
    print("[1/3] Checking prerequisites...")
    missing: list[str] = []
    for tool in ("docker", "uv", "npm"):
        if shutil.which(tool) is None:
            missing.append(tool)
    if missing:
        print(f"  WARNING: Missing tools on PATH: {', '.join(missing)}")
        print("  Install Docker Desktop, uv (https://docs.astral.sh/uv/), and Node.js 20+.")
    else:
        print("  All prerequisites found (docker, uv, npm).")


def _create_env_file() -> str | None:
    """Create .env from .env.example with fresh random secrets if missing."""
    env_path = REPO_ROOT / ".env"
    example_path = REPO_ROOT / ".env.example"

    if env_path.exists():
        print("[2/3] Existing .env found — keeping your current configuration untouched.")
        return None

    if not example_path.exists():
        raise FileNotFoundError(f"Missing {example_path}")

    fernet_key = _generate_fernet_key()
    admin_key = f"wt_{secrets.token_urlsafe(24)}"
    metrics_token = secrets.token_urlsafe(24)

    content = example_path.read_text(encoding="utf-8")
    # Match docker-compose local Postgres defaults so fresh local setup works out of the box
    content = content.replace(
        "postgresql+asyncpg://tracker:CHANGE_ME_DB_PASSWORD@localhost:5432/web_tracker",
        "postgresql+asyncpg://inofra:inofra@localhost:5432/inofra",
    )
    content = content.replace("CHANGE_ME_GENERATE_WITH_FERNET", fernet_key)
    content = content.replace("CHANGE_ME_STRONG_ADMIN_API_KEY", admin_key)
    content = content.replace("CHANGE_ME_METRICS_TOKEN", metrics_token)

    env_path.write_text(content, encoding="utf-8")
    print("[2/3] Generated .env with fresh encryption, admin, and metrics keys.")
    return admin_key


def _install_dependencies() -> None:
    print("[3/3] Installing Python, Playwright Chromium, and frontend dependencies...")
    steps = [
        (["uv", "sync", "--dev"], REPO_ROOT),
        (["uv", "run", "playwright", "install", "chromium"], REPO_ROOT),
        (["npm", "--prefix", "web", "install"], REPO_ROOT),
    ]
    for cmd, cwd in steps:
        print(f"  Running: {' '.join(cmd)}")
        res = subprocess.run(cmd, cwd=cwd, check=False)
        if res.returncode != 0:
            print(f"  ERROR: Command failed ({res.returncode}): {' '.join(cmd)}")
            sys.exit(res.returncode)


def main() -> None:
    parser = argparse.ArgumentParser(description="Set up Semantic Web-Tracker locally.")
    parser.add_argument(
        "--skip-install",
        action="store_true",
        help="Only generate .env and check prerequisites; skip dependency installation.",
    )
    args = parser.parse_args()

    _check_tools()
    admin_key = _create_env_file()
    if not args.skip_install:
        _install_dependencies()
    else:
        print("[3/3] Skipped dependency installation (--skip-install).")

    print("\nSetup complete!")
    if admin_key:
        print(f"\n  Your Admin API Key (save this):  {admin_key}\n")
    print("Next steps:")
    print("  • Local dev (Windows):  .\\start-backend.ps1 -WithWeb")
    print("  • Full Docker stack:    docker compose --profile full up -d --build")
    print("  • Open UI:              http://localhost:5173 (local) or :8080 (Docker)")


if __name__ == "__main__":
    main()
