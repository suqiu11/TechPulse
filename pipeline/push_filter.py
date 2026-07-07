"""用户推送过滤拦截器（阶段 1.5）。"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from core.logger import get_logger
from core.models import Article, UserConfig
from core.schema_validator import validate_instance
from pipeline.rules import HardcoreUserConfig

logger = get_logger("pipeline.push_filter")


class PushFilterReason(StrEnum):
    PASSED = "passed"
    SCORE_BELOW_THRESHOLD = "score_below_threshold"
    MUTED_SOURCE = "muted_source"
    MUTED_KEYWORD = "muted_keyword"
    INACTIVE_ARTICLE = "inactive_article"
    USER_MISMATCH = "user_mismatch"


@dataclass(frozen=True, slots=True)
class PushFilterDecision:
    allowed: bool
    reason: PushFilterReason
    matched_keyword: str | None = None


def load_push_user_config(user_config: UserConfig) -> HardcoreUserConfig:
    return HardcoreUserConfig.from_schema_dict(
        {
            "user_id": user_config.user_id,
            "score_threshold": user_config.score_threshold,
            "hardcore_keywords": user_config.hardcore_keywords,
            "muted_sources": user_config.muted_sources,
            "muted_keywords": user_config.muted_keywords,
        }
    )


def validate_push_user_config_dict(payload: dict[str, Any]) -> HardcoreUserConfig:
    return HardcoreUserConfig.from_schema_dict(payload)


def should_push_article(
    article: Article,
    user_config: HardcoreUserConfig | UserConfig,
) -> PushFilterDecision:
    config = (
        user_config
        if isinstance(user_config, HardcoreUserConfig)
        else load_push_user_config(user_config)
    )

    if article.user_id != config.user_id:
        return PushFilterDecision(False, PushFilterReason.USER_MISMATCH)

    if not article.is_active:
        return PushFilterDecision(False, PushFilterReason.INACTIVE_ARTICLE)

    if article.raw_score < config.score_threshold:
        return PushFilterDecision(False, PushFilterReason.SCORE_BELOW_THRESHOLD)

    if article.subscription_id in set(config.muted_sources):
        return PushFilterDecision(False, PushFilterReason.MUTED_SOURCE)

    searchable = f"{article.title}\n{article.summary}".lower()
    for keyword in config.muted_keywords:
        normalized = keyword.strip().lower()
        if normalized and normalized in searchable:
            return PushFilterDecision(
                False,
                PushFilterReason.MUTED_KEYWORD,
                matched_keyword=keyword,
            )

    return PushFilterDecision(True, PushFilterReason.PASSED)


def filter_pushable_articles(
    articles: list[Article],
    user_config: HardcoreUserConfig | UserConfig,
) -> tuple[list[Article], list[tuple[Article, PushFilterDecision]]]:
    config = (
        user_config
        if isinstance(user_config, HardcoreUserConfig)
        else load_push_user_config(user_config)
    )
    validate_push_user_config_dict(
        {
            "user_id": config.user_id,
            "score_threshold": config.score_threshold,
            "hardcore_keywords": config.hardcore_keywords,
            "muted_sources": config.muted_sources,
            "muted_keywords": config.muted_keywords,
        }
    )
    passed: list[Article] = []
    rejected: list[tuple[Article, PushFilterDecision]] = []
    for article in articles:
        decision = should_push_article(article, user_config)
        if decision.allowed:
            passed.append(article)
        else:
            rejected.append((article, decision))
            logger.info(
                "push_filter_rejected",
                stage="push_filter",
                source=article.subscription_id,
                article_id=article.id,
                user_id=article.user_id,
                reason=decision.reason.value,
                matched_keyword=decision.matched_keyword,
                raw_score=article.raw_score,
                score_threshold=config.score_threshold,
            )
    return passed, rejected
