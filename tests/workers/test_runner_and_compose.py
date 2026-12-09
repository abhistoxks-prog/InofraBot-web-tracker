"""Fast tests for workers.runner wiring, Dockerfiles, and docker-compose profiles."""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from cryptography.fernet import Fernet

from core.config import Settings
from workers.delivery_worker import DeliveryWorker
from workers.matcher_worker import MatcherWorker
from workers.poller_worker import PollerWorker
from workers.probe_worker import ProbeWorker
from workers.runner import VALID_ROLES, build_arg_parser, build_worker_runtime
from workers.stream_worker import StreamListenerWorker

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_test_settings() -> Settings:
    key = Fernet.generate_key().decode("ascii")
    return Settings(
        DATABASE_URL="postgresql+asyncpg://inofra:inofra@localhost:5432/inofra",
        REDIS_URL="redis://localhost:6379/0",
        QDRANT_URL="http://localhost:6333",
        WEBHOOK_ENCRYPTION_KEYS=key,
        AUTH_MODE="standalone",
        INOFRA_CONTACT_EMAIL="test@inofra.local",
        PUBLIC_BASE_URL="http://localhost:8000",
    )


@pytest.mark.parametrize(
    ("role", "expected_cls"),
    [
        ("probe", ProbeWorker),
        ("poller", PollerWorker),
        ("matcher", MatcherWorker),
        ("stream", StreamListenerWorker),
        ("delivery", DeliveryWorker),
    ],
)
async def test_build_worker_runtime_wires_all_roles_cleanly(
    role: str,
    expected_cls: type[object],
) -> None:
    """Every CLI role constructs its real worker + adapters cleanly without infinite loops."""
    settings = _make_test_settings()
    runtime = build_worker_runtime(role, settings=settings, consumer_name=f"test-{role}")  # type: ignore[arg-type]
    try:
        assert runtime.role == role
        assert isinstance(runtime.worker, expected_cls)
        if role in {"probe", "matcher"}:
            assert runtime.vector_store is not None
            assert runtime.embedder is not None
        else:
            assert runtime.vector_store is None
    finally:
        await runtime.close()


async def test_worker_runtime_run_stops_immediately_when_stop_event_is_set() -> None:
    """WorkerRuntime.run exits cleanly when stop_event is already set."""
    settings = _make_test_settings()
    runtime = build_worker_runtime("delivery", settings=settings, consumer_name="test-stop")
    runtime.worker.run_forever = AsyncMock()  # type: ignore[method-assign]
    stop = asyncio.Event()
    stop.set()
    try:
        await runtime.run(stop)
        runtime.worker.run_forever.assert_awaited_once_with(stop)
    finally:
        await runtime.close()


def test_runner_arg_parser_accepts_all_roles() -> None:
    parser = build_arg_parser()
    for role in VALID_ROLES:
        parsed = parser.parse_args([role, "--consumer-name", "c1", "--json-logs"])
        assert parsed.role == role
        assert parsed.consumer_name == "c1"
        assert parsed.json_logs is True

    with pytest.raises(SystemExit):
        parser.parse_args(["unknown-role"])


def test_dockerfiles_and_compose_profiles_validate() -> None:
    dockerfile_backend = (REPO_ROOT / "Dockerfile.backend").read_text(encoding="utf-8")
    for target in ("AS slim", "AS ml", "AS browser"):
        assert target in dockerfile_backend
    assert '"workers.runner"' in dockerfile_backend

    dockerfile_web = (REPO_ROOT / "Dockerfile.web").read_text(encoding="utf-8")
    assert "npm run build" in dockerfile_web
    assert "location /v1/" in dockerfile_web
    assert "location = /health" in dockerfile_web
    assert "location = /metrics" in dockerfile_web
    assert "proxy_pass http://api:8000" in dockerfile_web

    compose_text = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for required in (
        "fastembed_cache:",
        'shm_size: "1gb"',
        "init: true",
        "mem_limit:",
        "probe_worker:",
        "poller_worker:",
        "matcher_worker:",
        "stream_worker:",
        "delivery_worker:",
        "web:",
    ):
        assert required in compose_text

    docker_bin = shutil.which("docker")
    if docker_bin is None:
        local_app_data = os.environ.get("LOCALAPPDATA")
        if local_app_data:
            win_docker = (
                Path(local_app_data)
                / "Programs"
                / "DockerDesktop"
                / "resources"
                / "bin"
                / "docker.exe"
            )
            if win_docker.exists():
                docker_bin = str(win_docker)
    if docker_bin is None:
        pytest.skip("docker CLI not available in PATH")

    for profile in ("infra", "full"):
        proc = subprocess.run(
            [docker_bin, "compose", "--profile", profile, "config", "--quiet"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"compose --profile {profile} failed: {proc.stderr}"
