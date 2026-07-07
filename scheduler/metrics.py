"""订阅源指标聚合（最近 50 篇 + 反馈率）。"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.models import Article, Source, UserFeedback
from scheduler.stats import RECENT_ARTICLE_LIMIT, SourceMetrics, initial_quality_score


async def collect_source_metrics(
    session: AsyncSession,
    *,
    user_id: str,
    source: Source,
) -> SourceMetrics:
    score_rows = await session.execute(
        select(Article.raw_score)
        .where(
            Article.user_id == user_id,
            Article.subscription_id == source.id,
            Article.is_active.is_(True),
        )
        .order_by(Article.created_at.desc())
        .limit(RECENT_ARTICLE_LIMIT)
    )
    scores = [row[0] for row in score_rows.all()]

    feedback_rows = await session.execute(
        select(UserFeedback.feedback_type)
        .join(Article, UserFeedback.article_id == Article.id)
        .where(
            UserFeedback.user_id == user_id,
            Article.subscription_id == source.id,
            Article.user_id == user_id,
        )
    )
    feedback_types = [row[0] for row in feedback_rows.all()]

    used_prior = not scores
    if scores:
        avg_score = sum(scores) / len(scores)
    else:
        avg_score = initial_quality_score(source)

    feedback_count = len(feedback_types)
    if feedback_count == 0:
        engagement_rate = 0.0
        noise_rate = 0.0
    else:
        useful_count = sum(1 for item in feedback_types if item == "useful")
        useless_count = sum(1 for item in feedback_types if item == "useless")
        engagement_rate = useful_count / feedback_count
        noise_rate = useless_count / feedback_count

    return SourceMetrics(
        source_id=source.id,
        avg_score=avg_score,
        engagement_rate=engagement_rate,
        noise_rate=noise_rate,
        sample_size=len(scores),
        feedback_count=feedback_count,
        used_cold_start_prior=used_prior,
    )
