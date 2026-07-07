"""订阅源调度指标与间隔计算（阶段 1.7）。"""

from __future__ import annotations

from dataclasses import dataclass

from core.models import Source
from pipeline.scraper import SourceType

MIN_INTERVAL_MINUTES = 10
MAX_INTERVAL_MINUTES = 1440
RECENT_ARTICLE_LIMIT = 50


@dataclass(frozen=True, slots=True)
class SchedulerTuning:
    alpha: float
    beta: float
    gamma: float
    base_interval_minutes: int


@dataclass(frozen=True, slots=True)
class SourceMetrics:
    source_id: str
    avg_score: float
    engagement_rate: float
    noise_rate: float
    sample_size: int
    feedback_count: int
    used_cold_start_prior: bool


def initial_quality_score(source: Source) -> float:
    if source.is_official and source.type == SourceType.GITHUB_RELEASE.value:
        return 5.0
    if source.is_official:
        return 4.0
    return 3.0


def compute_adaptive_interval_minutes(
    *,
    metrics: SourceMetrics,
    tuning: SchedulerTuning,
) -> int:
    avg_score = max(1.0, min(5.0, metrics.avg_score))
    engagement = max(0.0, min(1.0, metrics.engagement_rate))
    noise = max(0.0, min(1.0, metrics.noise_rate))
    multiplier = 1.0 + tuning.alpha * (1.0 - avg_score / 5.0) + tuning.beta * noise - tuning.gamma * engagement
    raw_interval = tuning.base_interval_minutes * multiplier
    rounded = int(round(raw_interval))
    return max(MIN_INTERVAL_MINUTES, min(MAX_INTERVAL_MINUTES, rounded))
