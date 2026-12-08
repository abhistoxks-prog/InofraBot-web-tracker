"""Postgres 16 persistence adapter exports."""

from integrations.storage.models import Base
from integrations.storage.postgres import PostgresStorageAdapter

__all__ = ["Base", "PostgresStorageAdapter"]
