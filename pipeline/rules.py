"""硬核置顶规则引擎（阶段 1.3）。"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from core.logger import get_logger
from core.models import Article, Source, UserConfig
from core.schema_validator import validate_instance
from pipeline.scraper import SourceRecord, SourceType

HARDCORE_PRIORITY_LEVEL = 5
HARDCORE_RAW_SCORE = 5
ELIGIBLE_SOURCE_TYPES = frozenset({"official_blog", "github_release"})


class HardcoreSourceType(StrEnum):
    RSS = "rss"
    OFFICIAL_BLOG = "official_blog"
    GITHUB_RELEASE = "github_release"


@dataclass(slots=True)
class ArticleSourceContext:
    id: str
    type: HardcoreSourceType
    schema_type: str
    is_official: bool

    @classmethod
    def from_schema_dict(cls, payload: dict[str, Any]) -> ArticleSourceContext:
        validated = validate_instance(payload, "sources.json")
        schema_type = validated["type"]
        is_official = validated["is_official"]
        return cls(
            id=validated["id"],
            type=HardcoreSourceType(resolve_hardcore_source_type(schema_type, is_official)),
            schema_type=schema_type,
            is_official=is_official,
        )

    @classmethod
    def from_source_record(cls, source: SourceRecord) -> ArticleSourceContext:
        return cls.from_schema_dict(source.to_schema_dict())

    @classmethod
    def from_orm(cls, source: Source) -> ArticleSourceContext:
        return cls.from_schema_dict(
            {
                "id": source.id,
                "name": source.name,
                "url": source.url,
                "type": source.type,
                "fetch_interval_minutes": source.fetch_interval_minutes,
                "is_official": source.is_official,
                "is_blocked": source.is_blocked,
            }
        )


@dataclass(slots=True)
class HardcoreUserConfig:
    user_id: str
    score_threshold: int
    hardcore_keywords: list[str]
    muted_sources: list[str]
    muted_keywords: list[str]

    @classmethod
    def from_schema_dict(cls, payload: dict[str, Any]) -> HardcoreUserConfig:
        validated = validate_instance(payload, "user_configs.json")
        return cls(
            user_id=validated["user_id"],
            score_threshold=validated["score_threshold"],
            hardcore_keywords=list(validated["hardcore_keywords"]),
            muted_sources=list(validated["muted_sources"]),
            muted_keywords=list(validated["muted_keywords"]),
        )

    @classmethod
    def from_orm(cls, config: UserConfig) -> HardcoreUserConfig:
        return cls.from_schema_dict(
            {
                "user_id": config.user_id,
                "score_threshold": config.score_threshold,
                "hardcore_keywords": config.hardcore_keywords,
                "muted_sources": config.muted_sources,
                "muted_keywords": config.muted_keywords,
            }
        )


@dataclass(slots=True)
class HardcoreArticle:
    title: str
    priority_level: int
    raw_score: int
    source: ArticleSourceContext
    skip_llm_scoring: bool = False
    article_id: str | None = None
    user_id: str | None = None
    subscription_id: str | None = None

    @classmethod
    def from_orm(cls, article: Article, source: Source) -> HardcoreArticle:
        return cls(
            article_id=article.id,
            user_id=article.user_id,
            subscription_id=article.subscription_id,
            title=article.title,
            priority_level=article.priority_level,
            raw_score=article.raw_score,
            source=ArticleSourceContext.from_orm(source),
            skip_llm_scoring=False,
        )


def resolve_hardcore_source_type(schema_type: str, is_official: bool) -> str:
    """将 sources.json 的 type 映射为硬核规则可用的源类型。"""
    if schema_type == SourceType.GITHUB_RELEASE.value:
        return HardcoreSourceType.GITHUB_RELEASE.value
    if schema_type == SourceType.RSS.value and is_official:
        return HardcoreSourceType.OFFICIAL_BLOG.value
    return HardcoreSourceType.RSS.value


def normalize_hardcore_text(text: str) -> str:
    """大小写与 `-`/空格不敏感的标准化（约束 7、25）。"""
    lowered = text.lower()
    return lowered.replace("-", "").replace(" ", "")


def normalize_hardcore_keywords(keywords: list[str]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for keyword in keywords:
        processed = normalize_hardcore_text(keyword)
        if processed and processed not in seen:
            seen.add(processed)
            normalized.append(processed)
    return normalized


def check_hardcore(article: HardcoreArticle, user_config: HardcoreUserConfig) -> bool:
    """检查是否命中硬核置顶规则；命中则设置 priority_level=5 并标记跳过 LLM 评分。"""
    logger = get_logger("pipeline.rules")

    if article.user_id is not None and article.user_id != user_config.user_id:
        raise ValueError("article.user_id 与 user_config.user_id 不一致")

    source_type = article.source.type.value
    if source_type not in ELIGIBLE_SOURCE_TYPES:
        return False

    title_processed = normalize_hardcore_text(article.title)
    keywords_processed = normalize_hardcore_keywords(user_config.hardcore_keywords)
    if not keywords_processed:
        return False

    matched_keyword = next(
        (keyword for keyword in keywords_processed if keyword in title_processed),
        None,
    )
    if matched_keyword is None:
        return False

    article.priority_level = HARDCORE_PRIORITY_LEVEL
    article.raw_score = HARDCORE_RAW_SCORE
    article.skip_llm_scoring = True

    logger.info(
        "hardcore_rule_matched",
        stage="hardcore_check",
        source=article.source.id,
        article_id=article.article_id,
        user_id=user_config.user_id,
        matched_keyword=matched_keyword,
        source_type=source_type,
        title_processed=title_processed,
        priority_level=article.priority_level,
        skip_llm_scoring=article.skip_llm_scoring,
    )
    return True


def apply_hardcore_to_orm(
    article: Article,
    source: Source,
    user_config: UserConfig,
) -> bool:
    """对 ORM 模型执行硬核置顶检查并写回 priority_level / raw_score。"""
    pipeline_article = HardcoreArticle.from_orm(article, source)
    pipeline_user_config = HardcoreUserConfig.from_orm(user_config)
    matched = check_hardcore(pipeline_article, pipeline_user_config)
    if matched:
        article.priority_level = pipeline_article.priority_level
        article.raw_score = pipeline_article.raw_score
    return matched
