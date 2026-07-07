"""调度器间隔算法单元测试。"""

from __future__ import annotations

from core.models import Source
from scheduler.stats import (
    SourceMetrics,
    SchedulerTuning,
    compute_adaptive_interval_minutes,
    initial_quality_score,
)


def test_initial_quality_score_official_github() -> None:
    source = Source(
        id="gh",
        name="GH",
        url="https://example.com",
        type="github_release",
        fetch_interval_minutes=30,
        is_official=True,
        is_blocked=False,
    )
    assert initial_quality_score(source) == 5.0


def test_compute_interval_clamped_to_bounds() -> None:
    tuning = SchedulerTuning(alpha=0.5, beta=0.3, gamma=0.2, base_interval_minutes=30)
    low_quality = SourceMetrics(
        source_id="s1",
        avg_score=1.0,
        engagement_rate=0.0,
        noise_rate=1.0,
        sample_size=10,
        feedback_count=5,
        used_cold_start_prior=False,
    )
    high_quality = SourceMetrics(
        source_id="s2",
        avg_score=5.0,
        engagement_rate=1.0,
        noise_rate=0.0,
        sample_size=10,
        feedback_count=5,
        used_cold_start_prior=False,
    )
    low_interval = compute_adaptive_interval_minutes(metrics=low_quality, tuning=tuning)
    high_interval = compute_adaptive_interval_minutes(metrics=high_quality, tuning=tuning)
    assert 10 <= low_interval <= 1440
    assert 10 <= high_interval <= 1440
    assert low_interval >= high_interval


def test_cold_start_prior_uses_default_score() -> None:
    tuning = SchedulerTuning(alpha=0.5, beta=0.3, gamma=0.2, base_interval_minutes=30)
    metrics = SourceMetrics(
        source_id="s3",
        avg_score=4.0,
        engagement_rate=0.0,
        noise_rate=0.0,
        sample_size=0,
        feedback_count=0,
        used_cold_start_prior=True,
    )
    interval = compute_adaptive_interval_minutes(metrics=metrics, tuning=tuning)
    assert interval == 33
