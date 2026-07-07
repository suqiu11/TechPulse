"""内容增强管道拦截器（阶段 1.8）：GitHub 项目总结与英译中。"""

from __future__ import annotations

import re
from typing import Callable

from core.config import Settings, get_settings
from core.logger import async_trace_span, get_logger
from core.models import Article, Source, UserConfig
from core.schema_validator import validate_instance
from pipeline.deduplicator import article_to_schema_dict
from pipeline.llm_client import (
    DeepSeekLLMClient,
    LLMUnavailableError,
    build_deepseek_client,
    format_project_summary_text,
)
from pipeline.push_filter import should_push_article
from pipeline.scraper import SourceType

CJK_PATTERN = re.compile(r"[\u4e00-\u9fff]")
ENGLISH_TEXT_THRESHOLD = 0.9


def is_predominantly_english(title: str, summary: str) -> bool:
    """非中文字符占比 > 90% 判定为全英文文本。"""
    text = f"{title}\n{summary}"
    meaningful = [char for char in text if not char.isspace()]
    if not meaningful:
        return False
    chinese_count = sum(1 for char in meaningful if CJK_PATTERN.match(char))
    non_chinese_ratio = (len(meaningful) - chinese_count) / len(meaningful)
    return non_chinese_ratio > ENGLISH_TEXT_THRESHOLD


async def enhance_content(
    article: Article,
    user_config: UserConfig,
    *,
    source: Source,
    llm_client: DeepSeekLLMClient | None = None,
    settings: Settings | None = None,
    settings_provider: Callable[[], Settings] | None = None,
) -> Article:
    """对通过推送阈值的文章进行 LLM 内容增强；失败时非致命降级。"""
    resolved_settings = settings or (settings_provider() if settings_provider else get_settings())
    logger = get_logger("pipeline.content_enhancer")

    if article.user_id != user_config.user_id:
        raise ValueError("article.user_id 与 user_config.user_id 不一致")
    if article.user_id != resolved_settings.current_user_id:
        raise ValueError("article.user_id 与当前配置用户不一致")

    decision = should_push_article(article, user_config)
    if not decision.allowed:
        logger.info(
            "content_enhance_skipped_filtered",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
            reason=decision.reason.value,
        )
        return article

    try:
        client = llm_client or _resolve_llm_client(resolved_settings)
    except LLMUnavailableError as exc:
        logger.warning(
            "content_enhance_skipped_no_llm",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
            error_type=type(exc).__name__,
            error_message=str(exc),
        )
        return article

    async with async_trace_span("content_enhance", source.id):
        if source.type == SourceType.GITHUB_RELEASE.value:
            await _apply_github_summary(article, source, client, logger)
        elif source.type != SourceType.GITHUB_RELEASE.value and is_predominantly_english(
            article.title,
            article.summary,
        ):
            await _apply_translation(article, source, client, logger)

    schema_payload = article_to_schema_dict(article)
    validate_instance(schema_payload, "articles.json")
    return article


def _resolve_llm_client(settings: Settings) -> DeepSeekLLMClient:
    if not settings.llm_api_key:
        raise LLMUnavailableError("未配置 LLM API Key")
    return build_deepseek_client(settings)


async def _apply_github_summary(
    article: Article,
    source: Source,
    client: DeepSeekLLMClient,
    logger,
) -> None:
    body = article.summary.strip()
    if not body:
        logger.info(
            "content_enhance_github_empty_body",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
        )
        return
    try:
        payload = await client.summarize_project(article.title, body)
        article.project_summary = format_project_summary_text(payload)
        logger.info(
            "content_enhance_github_summary_applied",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
            circuit_breaker_state=client.circuit_breaker.state.value,
        )
    except Exception as exc:
        logger.warning(
            "content_enhance_github_summary_degraded",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
            error_type=type(exc).__name__,
            error_message=str(exc),
            circuit_breaker_state=client.circuit_breaker.state.value,
        )


async def _apply_translation(
    article: Article,
    source: Source,
    client: DeepSeekLLMClient,
    logger,
) -> None:
    try:
        payload = await client.translate(article.title, article.summary)
        article.title_zh = payload["title_zh"][:1024]
        article.summary_zh = payload["summary_zh"][:8192]
        logger.info(
            "content_enhance_translation_applied",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
            circuit_breaker_state=client.circuit_breaker.state.value,
        )
    except Exception as exc:
        logger.warning(
            "content_enhance_translation_degraded",
            stage="content_enhance",
            source=source.id,
            article_id=article.id,
            user_id=article.user_id,
            error_type=type(exc).__name__,
            error_message=str(exc),
            circuit_breaker_state=client.circuit_breaker.state.value,
        )
