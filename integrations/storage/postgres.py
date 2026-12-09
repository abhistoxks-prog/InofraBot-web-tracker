"""Production Postgres 16 adapter implementing StoragePort."""

from __future__ import annotations

from cryptography.fernet import Fernet, MultiFernet
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from core.config import get_settings
from integrations.storage.repos import (
    DomainRepoMixin,
    EventsRepoMixin,
    PacksWebhooksRepoMixin,
    SourceRepoMixin,
    TenantRepoMixin,
    TopicRepoMixin,
)
from integrations.storage.repos.mappers import (
    _normalize_embedding,
    _strip_bpchar,
)

__all__ = [
    "PostgresStorageAdapter",
    "_normalize_embedding",
    "_strip_bpchar",
]


class PostgresStorageAdapter(
    TenantRepoMixin,
    TopicRepoMixin,
    DomainRepoMixin,
    SourceRepoMixin,
    PacksWebhooksRepoMixin,
    EventsRepoMixin,
):
    """Async SQLAlchemy 2.0 + asyncpg implementation of StoragePort."""

    def __init__(
        self,
        database_url_or_engine: str | AsyncEngine | None = None,
        *,
        fernet: MultiFernet | None = None,
        encryption_keys: str | None = None,
        pool_size: int = 10,
        max_overflow: int = 10,
    ) -> None:
        if isinstance(database_url_or_engine, AsyncEngine):
            self._engine = database_url_or_engine
            self._owns_engine = False
        else:
            url = database_url_or_engine or get_settings().DATABASE_URL
            if url.startswith("postgresql://"):
                url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
            self._engine = create_async_engine(
                url,
                pool_size=pool_size,
                max_overflow=max_overflow,
                pool_pre_ping=True,
            )
            self._owns_engine = True

        self._session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
            self._engine, expire_on_commit=False
        )

        if fernet is not None:
            self._fernet = fernet
        elif encryption_keys is not None:
            fernets = [
                Fernet(part.strip().encode("ascii"))
                for part in encryption_keys.split(",")
                if part.strip()
            ]
            if not fernets:
                raise ValueError("encryption_keys must contain at least one valid Fernet key")
            self._fernet = MultiFernet(fernets)
        else:
            self._fernet = get_settings().build_multifernet()

    @property
    def engine(self) -> AsyncEngine:
        return self._engine

    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession]:
        return self._session_factory

    async def close(self) -> None:
        if self._owns_engine:
            await self._engine.dispose()

    # -----------------------------------------------------------------------
    # Secret Encryption Helpers (MultiFernet)
    # -----------------------------------------------------------------------

    def encrypt_secret(self, plaintext: str) -> str:
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt_secret(self, ciphertext: str) -> str:
        return self._fernet.decrypt(ciphertext.encode("ascii")).decode("utf-8")
