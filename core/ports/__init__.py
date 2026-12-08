"""Hexagonal port protocols for Inofra Web-Tracker."""

from core.ports.delivery import DeliveryResult, WebhookDispatcherPort
from core.ports.discovery import CTSubdomainPort, SitemapEntry, SourceAdapterProtocol
from core.ports.http import (
    BrowserPort,
    HttpClientPort,
    HttpResponse,
    SafeTarget,
    SniffedApiEndpoint,
)
from core.ports.llm import LLMVerificationResult, LLMVerifierPort
from core.ports.ml import EmbeddingPort, KeywordIndexPort, KeywordMatch, RerankerPort
from core.ports.politeness import PolitenessDecision, PolitenessLimiterPort, PolitenessStorePort
from core.ports.queue import DistributedLeasePort, QueuePort, StreamMessage
from core.ports.storage import StoragePort
from core.ports.vector import DomainSectionVectorMatch, TopicVectorMatch, VectorStorePort

__all__ = [
    "BrowserPort",
    "CTSubdomainPort",
    "DeliveryResult",
    "DistributedLeasePort",
    "DomainSectionVectorMatch",
    "EmbeddingPort",
    "HttpClientPort",
    "HttpResponse",
    "KeywordIndexPort",
    "KeywordMatch",
    "LLMVerificationResult",
    "LLMVerifierPort",
    "PolitenessDecision",
    "PolitenessLimiterPort",
    "PolitenessStorePort",
    "QueuePort",
    "RerankerPort",
    "SafeTarget",
    "SitemapEntry",
    "SniffedApiEndpoint",
    "SourceAdapterProtocol",
    "StoragePort",
    "StreamMessage",
    "TopicVectorMatch",
    "VectorStorePort",
    "WebhookDispatcherPort",
]
