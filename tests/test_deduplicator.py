"""指纹去重与合并单元测试（约束 21）。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from core.bootstrap import cold_start_initialize
from core.models import Article, ArticleMerge, Base, Source, UserFeedback
from pipeline.deduplicator import (
    ArticleDeduplicator,
    DeduplicationAction,
    SimHashEngine,
    build_fingerprint_input,
    hamming_distance_hex,
    preprocess_text_for_fingerprint,
)
from pipeline.scraper import RawArticle


@pytest.fixture(scope="session", autouse=True)
def _init_jieba() -> None:
    cold_start_initialize()


def test_preprocess_text_mixed_language() -> None:
    result = preprocess_text_for_fingerprint("OpenAI 发布 GPT-4 Turbo，MCP 支持增强！")
    assert "openai" in result.lower()
    assert "gpt" in result.lower()
    assert "mcp" in result.lower()


def test_simhash_is_deterministic() -> None:
    engine = SimHashEngine()
    text = build_fingerprint_input("Hello World 你好", "Summary text 摘要")
    assert engine.compute(text) == engine.compute(text)


def test_hamming_distance_identical_is_zero() -> None:
    engine = SimHashEngine()
    fingerprint = engine.compute("same text")
    assert hamming_distance_hex(fingerprint, fingerprint) == 0


def test_hamming_distance_symmetry() -> None:
    left = "a" * 16
    right = "b" * 16
    assert hamming_distance_hex(left, right) == hamming_distance_hex(right, left)


@pytest.fixture
async def session_factory(tmp_path):
    db_path = tmp_path / "test.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with factory() as session:
        session.add(
            Source(
                id="test-source",
                name="Test Source",
                url="https://example.com/feed.xml",
                type="rss",
                fetch_interval_minutes=30,
                is_official=False,
                is_blocked=False,
            )
        )
        await session.commit()

    yield factory
    await engine.dispose()


def _raw(
    *,
    title: str,
    url: str,
    summary: str = "",
    subscription_id: str = "test-source",
) -> RawArticle:
    return RawArticle.create(
        subscription_id=subscription_id,
        title=title,
        url=url,
        summary=summary,
    )


@pytest.mark.asyncio
async def test_deduplicate_inserts_new_article(session_factory) -> None:
    deduplicator = ArticleDeduplicator(hamming_threshold=3)
    async with session_factory() as session:
        result = await deduplicator.deduplicate_batch(
            session,
            "user-a",
            [_raw(title="Article A", url="https://example.com/a")],
        )
        await session.commit()

    assert result.outcomes[0].action is DeduplicationAction.INSERTED
    assert result.stats.inserted_count == 1


@pytest.mark.asyncio
async def test_deduplicate_duplicate_url_is_idempotent(session_factory) -> None:
    deduplicator = ArticleDeduplicator(hamming_threshold=3)
    raw = _raw(title="Article A", url="https://example.com/a")

    async with session_factory() as session:
        first = await deduplicator.deduplicate_batch(session, "user-a", [raw])
        await session.commit()

    async with session_factory() as session:
        second = await deduplicator.deduplicate_batch(session, "user-a", [raw])
        await session.commit()

    assert first.outcomes[0].action is DeduplicationAction.INSERTED
    assert second.outcomes[0].action is DeduplicationAction.DUPLICATE_URL
    assert first.outcomes[0].article_id == second.outcomes[0].article_id


@pytest.mark.asyncio
async def test_deduplicate_merge_transaction(session_factory) -> None:
    deduplicator = ArticleDeduplicator(hamming_threshold=3)
    first_raw = _raw(
        title="OpenAI releases GPT-5 with MCP integration",
        url="https://example.com/original",
        summary="Official release notes",
    )
    second_raw = _raw(
        title="OpenAI releases GPT-5 with MCP integration!",
        url="https://mirror.example.com/copy",
        summary="Official release notes",
    )

    async with session_factory() as session:
        first_result = await deduplicator.deduplicate_batch(session, "user-a", [first_raw])
        await session.commit()
        old_article_id = first_result.outcomes[0].article_id

    async with session_factory() as session:
        feedback = UserFeedback(
            id=uuid.uuid4().hex,
            user_id="user-a",
            article_id=old_article_id,
            feedback_type="useful",
            updated_at=datetime.now(tz=UTC),
        )
        session.add(feedback)
        await session.commit()

    async with session_factory() as session:
        merge_result = await deduplicator.deduplicate_batch(session, "user-a", [second_raw])
        await session.commit()
        parent_id = merge_result.outcomes[0].article_id

    assert merge_result.outcomes[0].action is DeduplicationAction.MERGED
    assert merge_result.stats.merged_count == 1
    assert merge_result.stats.collision_rate > 0

    async with session_factory() as session:
        old_article = await session.get(Article, old_article_id)
        parent_article = await session.get(Article, parent_id)
        merge_rows = (await session.execute(select(ArticleMerge))).scalars().all()
        feedback_rows = (await session.execute(select(UserFeedback))).scalars().all()

    assert old_article is not None and old_article.is_active is False
    assert parent_article is not None and parent_article.is_active is True
    assert len(merge_rows) == 1
    assert merge_rows[0].parent_article_id == parent_id
    assert merge_rows[0].merged_article_id == old_article_id
    assert len(feedback_rows) == 1
    assert feedback_rows[0].article_id == parent_id
