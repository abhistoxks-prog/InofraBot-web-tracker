"""Application configuration with fail-fast startup validation."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from cryptography.fernet import Fernet, MultiFernet
from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_REPO_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_CACHE_ROOT = _REPO_ROOT / ".cache"


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables / .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=True,
    )

    # Infrastructure
    DATABASE_URL: str = "postgresql+asyncpg://tracker:CHANGE_ME_DB_PASSWORD@localhost:5432/web_tracker"
    REDIS_URL: str = "redis://localhost:6379/0"
    QDRANT_URL: str = "http://localhost:6333"

    # Local caches (portable defaults anchored to repo root)
    FASTEMBED_CACHE_PATH: str = str(_DEFAULT_CACHE_ROOT / "fastembed")
    PLAYWRIGHT_BROWSERS_PATH: str = str(_DEFAULT_CACHE_ROOT / "playwright")
    UV_CACHE_DIR: str = str(_DEFAULT_CACHE_ROOT / "uv")

    # Security & Auth (fail-fast startup validation)
    AUTH_MODE: Literal["standalone", "gateway"] = "standalone"
    GATEWAY_SHARED_SECRET: str = ""
    WEBHOOK_ENCRYPTION_KEYS: str = ""
    BOOTSTRAP_ADMIN_API_KEY: str = ""
    PUBLIC_BASE_URL: str = "http://localhost:8000"
    INOFRA_CONTACT_EMAIL: str = "alerts@example.com"
    METRICS_BEARER_TOKEN: str = ""
    CORS_ORIGINS: str = "http://localhost:5173"

    # Observability
    LOG_FORMAT: Literal["console", "json"] = "console"
    LOG_LEVEL: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    READINESS_TIMEOUT_SEC: float = 2.0

    # ML / LLM Models & Thresholds
    EMBEDDING_MODEL_ID: str = "BAAI/bge-small-en-v1.5"
    RERANKER_MODEL_ID: str = "Xenova/ms-marco-MiniLM-L-6-v2"
    NLI_MODEL_DIR: str = ""
    NLI_ENABLED: bool = False
    GEMINI_API_KEY: str = ""
    GEMINI_MODEL_ID: str = "gemini-2.5-flash"

    TIER1_COSINE_THRESHOLD: float = 0.42
    TIER1_QUERY_LIMIT: int = 1000
    TIER1_HNSW_EF: int = 512
    TIER2_PASS_THRESHOLD: float = 0.65
    TIER2_AMBIGUOUS_LOW: float = 0.35
    STORY_CLUSTER_COSINE_THRESHOLD: float = 0.88
    STORY_CLUSTER_WINDOW_HOURS: int = 72
    SECTION_ROUTE_THRESHOLD: float = 0.38
    MAX_LASTMOD_DIFFS_PER_POLL: int = 25
    ONNX_EXECUTOR_WORKERS: int = 2
    CPU_EXECUTOR_WORKERS: int = 4

    # Concurrency, SSE & Worker Liveness Limits
    POLLER_MAX_CONCURRENCY: int = 12
    FRONTIER_MAX_CONCURRENCY: int = 8
    DELIVERY_MAX_CONCURRENCY: int = 8
    SSE_MAX_CONNECTIONS_PER_TENANT: int = 10
    SSE_QUEUE_MAXSIZE: int = 256
    WORKER_HEARTBEAT_TTL_SEC: int = 45

    # Webhook Resilience & Opt-In Internal Host Allowlist (fail-closed by default)
    WEBHOOK_CIRCUIT_COOLDOWN_SEC: int = 300
    WEBHOOK_ALLOWED_INTERNAL_HOSTS: str = ""

    # Playwright L7 Guardrails (concurrency cap, asset blocking, memory recycling)
    PLAYWRIGHT_MAX_CONCURRENT_PAGES: int = 4
    PLAYWRIGHT_MAX_PAGES_BEFORE_RECYCLE: int = 100
    PLAYWRIGHT_BLOCK_HEAVY_ASSETS: bool = True

    @field_validator("WEBHOOK_ENCRYPTION_KEYS")
    @classmethod
    def _validate_webhook_encryption_keys(cls, value: str) -> str:
        raw_keys = [part.strip() for part in value.split(",") if part.strip()]
        if not raw_keys:
            raise ValueError(
                "WEBHOOK_ENCRYPTION_KEYS must contain at least one valid Fernet key"
            )
        for key in raw_keys:
            try:
                Fernet(key.encode("ascii"))
            except Exception as exc:
                raise ValueError(f"Invalid Fernet key in WEBHOOK_ENCRYPTION_KEYS: {exc}") from exc
        return ",".join(raw_keys)

    @field_validator("INOFRA_CONTACT_EMAIL")
    @classmethod
    def _validate_contact_email(cls, value: str) -> str:
        email = value.strip()
        if not email or "@" not in email:
            raise ValueError("INOFRA_CONTACT_EMAIL must be a valid non-empty email address")
        local, _, domain = email.partition("@")
        if not local or not domain or "." not in domain:
            raise ValueError("INOFRA_CONTACT_EMAIL must contain a valid domain")
        return email

    @field_validator("PUBLIC_BASE_URL")
    @classmethod
    def _validate_public_base_url(cls, value: str) -> str:
        url = value.strip().rstrip("/")
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("PUBLIC_BASE_URL must be a valid http:// or https:// URL")
        return url

    @field_validator("BOOTSTRAP_ADMIN_API_KEY")
    @classmethod
    def _reject_placeholder_admin_key(cls, value: str) -> str:
        if value.strip().startswith("CHANGE_ME"):
            raise ValueError("BOOTSTRAP_ADMIN_API_KEY must not use the example placeholder value")
        return value

    @model_validator(mode="after")
    def _validate_gateway_secret(self) -> Settings:
        if self.AUTH_MODE == "gateway" and not self.GATEWAY_SHARED_SECRET.strip():
            raise ValueError(
                "GATEWAY_SHARED_SECRET is required when AUTH_MODE is set to 'gateway'"
            )
        return self

    def build_multifernet(self) -> MultiFernet:
        """Return a MultiFernet instance supporting zero-downtime key rotation."""
        fernets = [
            Fernet(key.strip().encode("ascii"))
            for key in self.WEBHOOK_ENCRYPTION_KEYS.split(",")
            if key.strip()
        ]
        return MultiFernet(fernets)

    @property
    def cors_origins_list(self) -> list[str]:
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]

    @property
    def webhook_allowed_internal_hosts_set(self) -> frozenset[str]:
        return frozenset(
            host.strip().lower().rstrip(".")
            for host in self.WEBHOOK_ALLOWED_INTERNAL_HOSTS.split(",")
            if host.strip()
        )

    @property
    def user_agent(self) -> str:
        return f"WebTracker/1.0 (+mailto:{self.INOFRA_CONTACT_EMAIL})"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached runtime Settings instance."""
    return Settings()
