"""SimHash 指纹去重与数据库事务级合并（阶段 1.2）。"""

from __future__ import annotations

import hashlib
import re
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

import jieba
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from core.bootstrap import cold_start_initialize
from core.config import Settings, get_settings
from core.logger import async_trace_span, get_logger
from core.models import Article, ArticleMerge, UserFeedback
from core.schema_validator import validate_instance
from pipeline.scraper import RawArticle

SIMHASH_BITS = 64
DEFAULT_HAMMING_THRESHOLD = 3
PENDING_RAW_SCORE = 3
PENDING_PRIORITY_LEVEL = 3

_PUNCTUATION_PATTERN = re.compile(
    r"[，。！？、；：""''（）【】《》〈〉「」『』—…·,!?;:'()\[\]{}<>@#$%^&*]+",
    re.UNICODE,
)
_WHITESPACE_PATTERN = re.compile(r"\s+")


class DeduplicationAction(StrEnum):
    INSERTED = "inserted"
    MERGED = "merged"
    DUPLICATE_URL = "duplicate_url"


@dataclass(frozen=True, slots=True)
class DeduplicationOutcome:
    article_id: str
    action: DeduplicationAction
    parent_article_id: str | None = None
    merged_article_id: str | None = None
    hamming_distance: int | None = None


@dataclass(slots=True)
class DeduplicationStats:
    total_incoming: int = 0
    inserted_count: int = 0
    merged_count: int = 0
    duplicate_url_count: int = 0
    fingerprint_comparisons: int = 0
    fingerprint_collisions: int = 0

    @property
    def collision_rate(self) -> float:
        if self.fingerprint_comparisons == 0:
            return 0.0
        return round(self.fingerprint_collisions / self.fingerprint_comparisons, 4)

    @property
    def merge_rate(self) -> float:
        if self.total_incoming == 0:
            return 0.0
        return round(self.merged_count / self.total_incoming, 4)


@dataclass(slots=True)
class DeduplicationBatchResult:
    outcomes: list[DeduplicationOutcome] = field(default_factory=list)
    stats: DeduplicationStats = field(default_factory=DeduplicationStats)


class FingerprintEngine(ABC):
    """可插拔指纹引擎抽象接口（约束 9、30）。"""

    @abstractmethod
    def compute(self, text: str) -> str:
        """对原始文本计算指纹，返回十六进制字符串。"""


def preprocess_text_for_fingerprint(text: str) -> str:
    """约束 37：小写化、去标点、jieba 分词、空格连接。"""
    cold_start_initialize()
    lowered = text.lower()
    de_punctuated = _PUNCTUATION_PATTERN.sub(" ", lowered)
    normalized = _WHITESPACE_PATTERN.sub(" ", de_punctuated).strip()
    if not normalized:
        return ""
    tokens = jieba.lcut(normalized)
    filtered = [token.strip() for token in tokens if token.strip()]
    return " ".join(filtered)


def _hash_token(token: str) -> int:
    digest = hashlib.md5(token.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=False)


def compute_simhash_value(tokenized_text: str, *, bits: int = SIMHASH_BITS) -> int:
    tokens = tokenized_text.split()
    if not tokens:
        return 0
    vector = [0] * bits
    for token in tokens:
        token_hash = _hash_token(token)
        for index in range(bits):
            bit = (token_hash >> index) & 1
            vector[index] += 1 if bit else -1
    result = 0
    for index, weight in enumerate(vector):
        if weight > 0:
            result |= 1 << index
    return result


def simhash_to_hex(value: int, *, bits: int = SIMHASH_BITS) -> str:
    mask = (1 << bits) - 1
    return format(value & mask, f"0{bits // 4}x")


def hamming_distance_hex(left: str, right: str) -> int:
    left_value = int(left, 16)
    right_value = int(right, 16)
    return (left_value ^ right_value).bit_count()


class SimHashEngine(FingerprintEngine):
    """基于 SimHash 的中英文混杂文本指纹引擎。"""

    __slots__ = ("_bits",)

    def __init__(self, *, bits: int = SIMHASH_BITS) -> None:
        self._bits = bits

    def compute(self, text: str) -> str:
        tokenized = preprocess_text_for_fingerprint(text)
        if not tokenized:
            return simhash_to_hex(0, bits=self._bits)
        value = compute_simhash_value(tokenized, bits=self._bits)
        return simhash_to_hex(value, bits=self._bits)


def build_fingerprint_input(title: str, summary: str) -> str:
    return f"{title.strip()}\n{summary.strip()}".strip()


def article_to_schema_dict(article: Article) -> dict[str, Any]:
    created_at = article.created_at
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    payload: dict[str, Any] = {
        "id": article.id,
        "user_id": article.user_id,
        "subscription_id": article.subscription_id,
        "title": article.title,
        "url": article.url,
        "summary": article.summary,
        "fingerprint": article.fingerprint,
        "url_hash": article.url_hash,
        "raw_score": article.raw_score,
        "priority_level": article.priority_level,
        "verdict": article.verdict,
        "ironic_review": article.ironic_review,
        "is_active": article.is_active,
        "created_at": created_at.isoformat().replace("+00:00", "Z"),
    }
    if article.llm_prompt_hash:
        payload["llm_prompt_hash"] = article.llm_prompt_hash
    if article.title_zh:
        payload["title_zh"] = article.title_zh
    if article.summary_zh:
        payload["summary_zh"] = article.summary_zh
    if article.project_summary:
        payload["project_summary"] = article.project_summary
    return payload


class ArticleDeduplicator:
    """库内指纹去重与事务级合并。"""

    __slots__ = ("_engine", "_hamming_threshold", "_logger", "_settings")

    def __init__(
        self,
        fingerprint_engine: FingerprintEngine | None = None,
        *,
        hamming_threshold: int | None = None,
        settings: Settings | None = None,
    ) -> None:
        cold_start_initialize()
        self._settings = settings or get_settings()
        self._engine = fingerprint_engine or SimHashEngine()
        self._hamming_threshold = (
            hamming_threshold
            if hamming_threshold is not None
            else self._settings.simhash_hamming_threshold
        )
        self._logger = get_logger("pipeline.deduplicator")

    @property
    def hamming_threshold(self) -> int:
        return self._hamming_threshold

    async def deduplicate_batch(
        self,
        session: AsyncSession,
        user_id: str,
        raw_articles: list[RawArticle],
    ) -> DeduplicationBatchResult:
        if not user_id or not user_id.strip():
            raise ValueError("user_id 不能为空")

        scoped_user_id = user_id.strip()
        stats = DeduplicationStats(total_incoming=len(raw_articles))
        outcomes: list[DeduplicationOutcome] = []

        async with async_trace_span("deduplicate", "pipeline.deduplicator"):
            for raw in raw_articles:
                outcome = await self._process_one(session, scoped_user_id, raw, stats)
                outcomes.append(outcome)

            self._logger.info(
                "dedup_batch_complete",
                stage="deduplicate",
                source="pipeline.deduplicator",
                user_id=scoped_user_id,
                total_incoming=stats.total_incoming,
                inserted_count=stats.inserted_count,
                merged_count=stats.merged_count,
                duplicate_url_count=stats.duplicate_url_count,
                fingerprint_comparisons=stats.fingerprint_comparisons,
                fingerprint_collisions=stats.fingerprint_collisions,
                collision_rate=stats.collision_rate,
                merge_rate=stats.merge_rate,
            )

        return DeduplicationBatchResult(outcomes=outcomes, stats=stats)

    async def _process_one(
        self,
        session: AsyncSession,
        user_id: str,
        raw: RawArticle,
        stats: DeduplicationStats,
    ) -> DeduplicationOutcome:
        existing_by_url = await self._find_active_by_url_hash(session, user_id, raw.url_hash)
        if existing_by_url is not None:
            stats.duplicate_url_count += 1
            self._logger.info(
                "dedup_duplicate_url",
                stage="deduplicate",
                source=raw.subscription_id,
                user_id=user_id,
                article_id=existing_by_url.id,
                url_hash=raw.url_hash,
            )
            return DeduplicationOutcome(
                article_id=existing_by_url.id,
                action=DeduplicationAction.DUPLICATE_URL,
            )

        fingerprint = self._engine.compute(build_fingerprint_input(raw.title, raw.summary))
        active_articles = await self._load_active_articles(session, user_id)
        match = self._find_fingerprint_match(fingerprint, raw.url_hash, active_articles, stats)

        if match is None:
            article = self._build_new_article(user_id, raw, fingerprint)
            validate_instance(article_to_schema_dict(article), "articles.json")
            session.add(article)
            await session.flush()
            stats.inserted_count += 1
            self._logger.info(
                "dedup_inserted",
                stage="deduplicate",
                source=raw.subscription_id,
                user_id=user_id,
                article_id=article.id,
                fingerprint=fingerprint,
                url_hash=raw.url_hash,
            )
            return DeduplicationOutcome(
                article_id=article.id,
                action=DeduplicationAction.INSERTED,
            )

        merged_article, distance = match
        parent_article = self._build_new_article(user_id, raw, fingerprint)
        validate_instance(article_to_schema_dict(parent_article), "articles.json")
        session.add(parent_article)
        await session.flush()

        await self._merge_in_transaction(
            session=session,
            user_id=user_id,
            parent_article_id=parent_article.id,
            merged_article_id=merged_article.id,
        )

        stats.merged_count += 1
        self._logger.info(
            "dedup_merged",
            stage="deduplicate",
            source=raw.subscription_id,
            user_id=user_id,
            parent_article_id=parent_article.id,
            merged_article_id=merged_article.id,
            hamming_distance=distance,
            parent_fingerprint=fingerprint,
            merged_fingerprint=merged_article.fingerprint,
            url_hash=raw.url_hash,
            merged_url_hash=merged_article.url_hash,
        )
        return DeduplicationOutcome(
            article_id=parent_article.id,
            action=DeduplicationAction.MERGED,
            parent_article_id=parent_article.id,
            merged_article_id=merged_article.id,
            hamming_distance=distance,
        )

    async def _find_active_by_url_hash(
        self,
        session: AsyncSession,
        user_id: str,
        url_hash: str,
    ) -> Article | None:
        stmt = select(Article).where(
            Article.user_id == user_id,
            Article.url_hash == url_hash,
            Article.is_active.is_(True),
        )
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

    async def _load_active_articles(
        self,
        session: AsyncSession,
        user_id: str,
    ) -> list[Article]:
        stmt = select(Article).where(
            Article.user_id == user_id,
            Article.is_active.is_(True),
        )
        result = await session.execute(stmt)
        return list(result.scalars().all())

    def _find_fingerprint_match(
        self,
        fingerprint: str,
        url_hash: str,
        active_articles: list[Article],
        stats: DeduplicationStats,
    ) -> tuple[Article, int] | None:
        best_match: tuple[Article, int] | None = None
        for article in active_articles:
            if article.url_hash == url_hash:
                continue
            stats.fingerprint_comparisons += 1
            distance = hamming_distance_hex(fingerprint, article.fingerprint)
            if distance <= self._hamming_threshold:
                stats.fingerprint_collisions += 1
                if best_match is None or distance < best_match[1]:
                    best_match = (article, distance)
        return best_match

    def _build_new_article(
        self,
        user_id: str,
        raw: RawArticle,
        fingerprint: str,
    ) -> Article:
        return Article(
            id=uuid.uuid4().hex,
            user_id=user_id,
            subscription_id=raw.subscription_id,
            title=raw.title,
            url=raw.url,
            summary=raw.summary,
            fingerprint=fingerprint,
            url_hash=raw.url_hash,
            raw_score=PENDING_RAW_SCORE,
            priority_level=PENDING_PRIORITY_LEVEL,
            verdict="",
            ironic_review="",
            is_active=True,
            created_at=datetime.now(tz=UTC),
        )

    async def _merge_in_transaction(
        self,
        *,
        session: AsyncSession,
        user_id: str,
        parent_article_id: str,
        merged_article_id: str,
    ) -> None:
        merge_payload = {
            "parent_article_id": parent_article_id,
            "merged_article_id": merged_article_id,
        }
        validate_instance(merge_payload, "article_merges.json")

        if parent_article_id == merged_article_id:
            raise ValueError("parent_article_id 与 merged_article_id 不能相同")

        async with session.begin_nested():
            feedback_update = (
                update(UserFeedback)
                .where(
                    UserFeedback.user_id == user_id,
                    UserFeedback.article_id == merged_article_id,
                )
                .values(article_id=parent_article_id)
            )
            await session.execute(feedback_update)

            session.add(
                ArticleMerge(
                    parent_article_id=parent_article_id,
                    merged_article_id=merged_article_id,
                )
            )

            article_update = (
                update(Article)
                .where(
                    Article.id == merged_article_id,
                    Article.user_id == user_id,
                )
                .values(is_active=False)
            )
            await session.execute(article_update)
