"""Isolated pure-unit-test fakes implementing core port protocols."""

from tests.fakes.ml import FakeEmbeddingAdapter, FakeKeywordIndex, FakeRerankerAdapter
from tests.fakes.politeness import FakePolitenessLimiter, FakePolitenessStore
from tests.fakes.queue import FakeDistributedLease, FakeQueueAdapter
from tests.fakes.storage import FakeStorageAdapter
from tests.fakes.vector import FakeVectorStoreAdapter

__all__ = [
    "FakeDistributedLease",
    "FakeEmbeddingAdapter",
    "FakeKeywordIndex",
    "FakePolitenessLimiter",
    "FakePolitenessStore",
    "FakeQueueAdapter",
    "FakeRerankerAdapter",
    "FakeStorageAdapter",
    "FakeVectorStoreAdapter",
]
