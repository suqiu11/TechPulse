"""推送过滤、限流与死信队列单元测试。"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from core.feedback_token import verify_feedback_token
from core.models import Article, Base, DeadLetter, UserConfig
from notifier.base import NotificationPayload
from notifier.email_notifier import EmailNotifier, render_email_html
from pipeline.push_filter import (
    PushFilterReason,
    filter_pushable_articles,
    should_push_article,
)
from pipeline.pusher import (
    PushRateLimiter,
    PushService,
    build_notification_payload,
    enqueue_dead_letter,
)
from pipeline.rules import HardcoreUserConfig


def _user_config(**overrides) -> HardcoreUserConfig:
    payload = {
        "user_id": "user-a",
        "score_threshold": 3,
        "hardcore_keywords": [],
        "muted_sources": [],
        "muted_keywords": [],
    }
    payload.update(overrides)
    return HardcoreUserConfig.from_schema_dict(payload)


def _article(**overrides) -> Article:
    defaults = {
        "id": "article-1",
        "user_id": "user-a",
        "subscription_id": "openai-news",
        "title": "GPT release",
        "url": "https://example.com/a",
        "summary": "summary",
        "fingerprint": "abc",
        "url_hash": "d" * 64,
        "raw_score": 4,
        "priority_level": 4,
        "verdict": "llm:technical",
        "ironic_review": "Good technical depth.",
        "is_active": True,
        "created_at": datetime.now(tz=UTC),
    }
    defaults.update(overrides)
    return Article(**defaults)


def test_should_push_rejects_low_score() -> None:
    decision = should_push_article(_article(raw_score=2), _user_config(score_threshold=3))
    assert decision.allowed is False
    assert decision.reason is PushFilterReason.SCORE_BELOW_THRESHOLD


def test_should_push_rejects_muted_source() -> None:
    decision = should_push_article(
        _article(subscription_id="v2ex-hot"),
        _user_config(muted_sources=["v2ex-hot"]),
    )
    assert decision.reason is PushFilterReason.MUTED_SOURCE


def test_should_push_rejects_muted_keyword() -> None:
    decision = should_push_article(
        _article(title="Bitcoin price soars"),
        _user_config(muted_keywords=["bitcoin"]),
    )
    assert decision.reason is PushFilterReason.MUTED_KEYWORD


def test_build_notification_payload_and_token() -> None:
    article = _article()
    payload = build_notification_payload(
        article,
        secret_key="test-secret-key",
        feedback_gate_base_url="http://localhost:8000",
    )
    assert "feedback-gate" in payload.feedback_gate_url
    token = payload.feedback_gate_url.split("token=")[1].split("&")[0]
    verified = verify_feedback_token(secret_key="test-secret-key", token=token)
    assert verified["user_id"] == "user-a"
    assert verified["article_id"] == "article-1"


def test_render_email_html_contains_review_and_gate() -> None:
    payload = NotificationPayload(
        user_id="user-a",
        article_id="article-1",
        title="MCP Release",
        url="https://example.com/a",
        ironic_review="Strong engineering value.",
        feedback_gate_url="http://localhost:8000/feedback-gate?token=tok&article_id=article-1",
        idempotency_key="user-a:article-1",
    )
    html_body = render_email_html(payload)
    assert "Strong engineering value." in html_body
    assert "feedback-gate" in html_body


def test_push_rate_limiter_blocks_after_five() -> None:
    limiter = PushRateLimiter(max_per_minute=5)
    for _ in range(5):
        assert limiter.try_acquire("user-a") is True
    assert limiter.try_acquire("user-a") is False


@pytest.mark.asyncio
async def test_email_notifier_jitter_after_success() -> None:
    notifier = EmailNotifier(
        smtp_user="user@qq.com",
        smtp_pass="secret",
        apply_jitter=True,
    )
    payload = NotificationPayload(
        user_id="user-a",
        article_id="article-1",
        title="Test",
        url="https://example.com/a",
        ironic_review="Review",
        feedback_gate_url="http://localhost:8000/feedback-gate?token=t&article_id=article-1",
        idempotency_key="user-a:article-1",
    )
    with (
        patch("notifier.email_notifier.aiosmtplib.send", new_callable=AsyncMock) as mock_send,
        patch("notifier.email_notifier.asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
    ):
        await notifier.send(payload)
        mock_send.assert_awaited_once()
        mock_sleep.assert_awaited_once()


@pytest.fixture
async def session_factory(tmp_path):
    db_path = tmp_path / "push.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    yield factory
    await engine.dispose()


@pytest.mark.asyncio
async def test_push_service_dead_letter_on_failure(session_factory) -> None:
    article = _article()
    user_config = UserConfig(
        user_id="user-a",
        score_threshold=3,
        hardcore_keywords=[],
        muted_sources=[],
        muted_keywords=[],
    )
    notifier = AsyncMock()
    notifier.send = AsyncMock(side_effect=RuntimeError("smtp down"))

    class DummySettings:
        current_user_id = "user-a"
        secret_key = "test-secret-key"
        feedback_gate_base_url = "http://localhost:8000"
        push_rate_limit_per_minute = 5

    service = PushService(settings=DummySettings())
    async with session_factory() as session:
        result = await service.push_articles(session, [article], user_config, notifier)
        await session.commit()
        dead_letters = (await session.execute(select(DeadLetter))).scalars().all()

    assert result.dead_letter_count == 1
    assert len(dead_letters) == 1
