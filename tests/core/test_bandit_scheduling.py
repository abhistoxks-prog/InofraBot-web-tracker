"""Task 5 TDD: Bayesian Bandit source multiplier, peak-hour boost, and quiet-newsroom safety."""

from __future__ import annotations

from core.learning.bandit import compute_bandit_multiplier, update_bandit_stats
from core.models.domain import AlertFeedbackType
from core.scheduling.rhythm import compute_next_poll_interval


def test_bandit_speeds_up_high_signal_cools_noisy_and_never_starves_quiet_newsroom() -> None:
    high_signal = compute_bandit_multiplier(alpha=18.0, beta=2.0)
    noisy = compute_bandit_multiplier(alpha=2.0, beta=20.0)
    quiet_clean = compute_bandit_multiplier(alpha=5.0, beta=2.0)

    assert 0.65 <= high_signal < 0.90
    assert 1.35 < noisy <= 1.85
    assert quiet_clean <= 1.0

    # Peak UTC hour boost speeds up polling further (within bounds)
    hist = {"14": 12, "15": 10, "03": 0}
    peak_mult = compute_bandit_multiplier(
        alpha=10.0, beta=2.0, publish_hour_histogram=hist, now_utc_hour=14
    )
    offpeak_mult = compute_bandit_multiplier(
        alpha=10.0, beta=2.0, publish_hour_histogram=hist, now_utc_hour=3
    )
    assert peak_mult < offpeak_mult

    # Online Beta updates
    a1, b1 = update_bandit_stats(2.0, 2.0, verdict=AlertFeedbackType.USEFUL)
    assert a1 > 2.0 and b1 <= 2.0
    a2, b2 = update_bandit_stats(2.0, 2.0, verdict=AlertFeedbackType.NOISE)
    assert b2 > 2.0 and a2 <= 2.0

    # Rhythm respects bandit_multiplier and stays within [min, max]
    fast = compute_next_poll_interval(
        current_interval_sec=600,
        heat_score=0.5,
        bandit_multiplier=high_signal,
    )
    slow = compute_next_poll_interval(
        current_interval_sec=600,
        heat_score=0.5,
        bandit_multiplier=noisy,
    )
    assert fast < slow
