"""核心数据管道：抓取 -> 去重 -> 置顶 -> 评分 -> 增强 -> 推送。"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.config import Settings, get_settings
from core.logger import async_trace_span, get_logger
from core.models import Article, Source, UserConfig
from core.user_context import user_context
from notifier.base import Notifier
from notifier.email_notifier import EmailNotifier, build_email_notifier_from_env
from pipeline.content_enhancer import enhance_content
from pipeline.deduplicator import ArticleDeduplicator, DeduplicationAction
from pipeline.llm_client import ArticleScoringService
from pipeline.pusher import PushService
from pipeline.rules import apply_hardcore_to_orm
from pipeline.scraper import ScraperEngine, SourceRecord

logger = get_logger("pipeline.runner")


@dataclass(slots=True)
class PipelineRunResult:
    scraped_count: int = 0
    dedup_inserted: int = 0
    dedup_merged: int = 0
    dedup_duplicate_url: int = 0
    hardcore_hits: int = 0
    scored_count: int = 0
    enhanced_count: int = 0
    pushed_count: int = 0
    processed_article_ids: list[str] = field(default_factory=list)


class PipelineRunner:
    """单进程全链路管道执行器。"""

    __slots__ = (
        "_deduplicator",
        "_logger",
        "_notifier",
        "_push_service",
        "_scoring_service",
        "_scraper",
        "_session_factory",
        "_settings_provider",
    )

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        scraper: ScraperEngine | None = None,
        deduplicator: ArticleDeduplicator | None = None,
        scoring_service: ArticleScoringService | None = None,
        push_service: PushService | None = None,
        notifier: Notifier | None = None,
        settings_provider: Callable[[], Settings] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings_provider = settings_provider or get_settings
        settings = self._settings_provider()
        self._scraper = scraper or ScraperEngine(
            concurrency_limit=settings.fetch_concurrency_limit
        )
        self._deduplicator = deduplicator or ArticleDeduplicator(settings=settings)
        self._scoring_service = scoring_service or ArticleScoringService(settings=settings)
        self._push_service = push_service or PushService(settings=settings)
        self._notifier = notifier
        self._logger = logger

    async def run_for_sources(self, source_records: list[SourceRecord]) -> PipelineRunResult:
        if not source_records:
            return PipelineRunResult()

        settings = self._settings_provider()
        result = PipelineRunResult()

        with user_context(settings.current_user_id):
            async with async_trace_span("pipeline_run", "pipeline.runner"):
                raw_articles = await self._scraper.scrape_sources(source_records)
                result.scraped_count = len(raw_articles)

                async with self._session_factory() as session:
                    user_config = await session.scalar(
                        select(UserConfig).where(UserConfig.user_id == settings.current_user_id)
                    )
                    if user_config is None:
                        raise RuntimeError("user_configs 未初始化，请先运行 bootstrap")

                    dedup_result = await self._deduplicator.deduplicate_batch(
                        session,
                        settings.current_user_id,
                        raw_articles,
                    )
                    result.dedup_inserted = dedup_result.stats.inserted_count
                    result.dedup_merged = dedup_result.stats.merged_count
                    result.dedup_duplicate_url = dedup_result.stats.duplicate_url_count

                    articles_to_process: list[Article] = []
                    for outcome in dedup_result.outcomes:
                        if outcome.action is DeduplicationAction.DUPLICATE_URL:
                            continue
                        article = await session.get(Article, outcome.article_id)
                        if article is not None:
                            articles_to_process.append(article)

                    hardcore_article_ids: set[str] = set()
                    for article in articles_to_process:
                        source = await session.get(Source, article.subscription_id)
                        if source is None:
                            continue
                        if apply_hardcore_to_orm(article, source, user_config):
                            result.hardcore_hits += 1
                            hardcore_article_ids.add(article.id)
                        await self._scoring_service.score_article(
                            article,
                            source,
                            skip_llm_scoring=article.priority_level >= 5,
                        )
                        result.scored_count += 1
                        result.processed_article_ids.append(article.id)

                    for article in articles_to_process:
                        source = await session.get(Source, article.subscription_id)
                        if source is None:
                            continue
                        await enhance_content(
                            article,
                            user_config,
                            source=source,
                            settings_provider=self._settings_provider,
                        )
                        result.enhanced_count += 1

                    notifier = await self._resolve_notifier(settings)
                    if notifier is not None:
                        push_result = await self._push_service.push_articles(
                            session,
                            articles_to_process,
                            user_config,
                            notifier,
                            hardcore_article_ids=hardcore_article_ids,
                        )
                        result.pushed_count = push_result.sent_count

                    await session.commit()

                self._logger.info(
                    "pipeline_run_complete",
                    stage="pipeline",
                    source="pipeline.runner",
                    user_id=settings.current_user_id,
                    scraped_count=result.scraped_count,
                    dedup_inserted=result.dedup_inserted,
                    dedup_merged=result.dedup_merged,
                    hardcore_hits=result.hardcore_hits,
                    scored_count=result.scored_count,
                    enhanced_count=result.enhanced_count,
                    pushed_count=result.pushed_count,
                )

        return result

    async def _resolve_notifier(self, settings: Settings) -> Notifier | None:
        if self._notifier is not None:
            return self._notifier
        if not settings.smtp_user or not settings.smtp_pass:
            self._logger.warning(
                "pipeline_push_skipped_no_smtp",
                stage="pipeline",
                source="pipeline.runner",
            )
            return None
        return build_email_notifier_from_env(settings)

    async def aclose(self) -> None:
        await self._scraper.aclose()
        if isinstance(self._notifier, EmailNotifier):
            await self._notifier.aclose()

    async def __aenter__(self) -> PipelineRunner:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()
