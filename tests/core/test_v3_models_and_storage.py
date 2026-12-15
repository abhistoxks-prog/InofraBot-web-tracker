"""Task 1 TDD: SiteDnaType, FeedbackOrigin, idempotent AlertFeedback, and v3 registry fields."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

from core.models.domain import (
    AlertFeedback,
    AlertFeedbackType,
    FeedbackOrigin,
    SiteDnaType,
    Source,
    Topic,
)
from tests.fakes.storage import FakeStorageAdapter


async def test_alert_feedback_idempotency_and_v3_registry_defaults() -> None:
    storage = FakeStorageAdapter()
    now = datetime.now(UTC)

    src = Source(
        id=uuid4(),
        name="SEC Press",
        canonical_base_url="https://www.sec.gov/news/pressreleases.rss",
        domain="sec.gov",
        created_at=now,
    )
    assert src.site_dna == SiteDnaType.UNKNOWN
    assert src.bandit_alpha == 2.0
    assert src.bandit_beta == 2.0
    assert src.useful_events_count == 0
    assert src.noise_events_count == 0
    assert src.publish_hour_histogram == {}

    topic = Topic(
        id=uuid4(),
        tenant_id=uuid4(),
        name="AI Launches",
        prompt="New AI model releases",
        created_at=now,
    )
    assert topic.intent_hypothesis is None
    assert topic.positive_centroid is None
    assert topic.negative_centroid is None
    assert topic.positive_feedback_count == 0
    assert topic.negative_feedback_count == 0

    event_id = uuid4()
    fb = AlertFeedback(
        id=uuid4(),
        event_id=event_id,
        tenant_id=topic.tenant_id,
        topic_id=topic.id,
        feedback_type=AlertFeedbackType.USEFUL,
        origin=FeedbackOrigin.PIPELINE_AUTO,
        reason="published_card",
        created_at=now,
    )
    saved1, is_new1 = await storage.record_alert_feedback_idempotent(fb)
    saved2, is_new2 = await storage.record_alert_feedback_idempotent(
        fb.model_copy(update={"id": uuid4()})
    )
    assert is_new1 is True
    assert is_new2 is False
    assert saved2.id == saved1.id

    # Different origin (USER_EXPLICIT) on the same event_id is independent
    user_fb = fb.model_copy(update={"id": uuid4(), "origin": FeedbackOrigin.USER_EXPLICIT})
    _saved3, is_new3 = await storage.record_alert_feedback_idempotent(user_fb)
    assert is_new3 is True
