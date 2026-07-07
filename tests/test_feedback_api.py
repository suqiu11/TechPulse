"""反馈网关与 API 单元测试（约束 4、16、26）。"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from api.app import create_app
from core.database import get_session_factory
from core.feedback_token import build_feedback_token
from core.models import Article, Base, Source, UserConfig, UserFeedback
from pipeline.feedback_service import normalize_feedback_action, submit_feedback


@pytest.fixture
def secret_key() -> str:
    return "test-secret-key-for-feedback"


@pytest.fixture
async def test_app(tmp_path, secret_key, monkeypatch):
    db_path = tmp_path / "feedback_api.db"
    monkeypatch.setattr("core.config.load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("TECHPULSE_CURRENT_USER_ID", "user-a")
    monkeypatch.setenv("SECRET_KEY", secret_key)
    monkeypatch.setenv("TECHPULSE_SQLITE_PATH", str(db_path))

    from core.config import ConfigManager
    from core import database as db_module

    settings = ConfigManager().reload()
    db_module._engine = None
    db_module._session_factory = None

    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    db_module._engine = engine
    db_module._session_factory = factory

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
        session.add(
            UserConfig(
                user_id="user-a",
                score_threshold=3,
                hardcore_keywords=[],
                muted_sources=[],
                muted_keywords=[],
            )
        )
        session.add(
            Article(
                id="article-1",
                user_id="user-a",
                subscription_id="test-source",
                title="GPT MCP Release",
                url="https://example.com/a",
                summary="summary",
                fingerprint="abc123",
                url_hash="d" * 64,
                raw_score=4,
                priority_level=4,
                verdict="llm:technical",
                ironic_review="Useful release.",
                is_active=True,
                created_at=datetime.now(tz=UTC),
            )
        )
        await session.commit()

    app = create_app(settings)
    yield app, secret_key, factory
    await engine.dispose()
    db_module._engine = None
    db_module._session_factory = None


@pytest.mark.asyncio
async def test_feedback_gate_is_read_only_html(test_app) -> None:
    app, secret_key, _factory = test_app
    token = build_feedback_token(
        secret_key=secret_key,
        user_id="user-a",
        article_id="article-1",
    )
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get(
            "/feedback-gate",
            params={"token": token, "article_id": "article-1"},
        )
    assert response.status_code == 200
    assert "GPT MCP Release" in response.text
    assert "👍 有用" in response.text
    assert 'method: "POST"' in response.text or "method: 'POST'" in response.text


@pytest.mark.asyncio
async def test_post_feedback_writes_user_feedbacks(test_app) -> None:
    app, secret_key, factory = test_app
    token = build_feedback_token(
        secret_key=secret_key,
        user_id="user-a",
        article_id="article-1",
    )
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/feedback",
            json={"token": token, "article_id": "article-1", "action": "useful"},
        )
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "accepted"
    assert body["feedback_type"] == "useful"

    async with factory() as session:
        feedback = await session.scalar(select(UserFeedback))
    assert feedback is not None
    assert feedback.feedback_type == "useful"


@pytest.mark.asyncio
async def test_post_feedback_idempotent_duplicate(test_app) -> None:
    app, secret_key, factory = test_app
    token = build_feedback_token(
        secret_key=secret_key,
        user_id="user-a",
        article_id="article-1",
    )
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        first = await client.post(
            "/api/feedback",
            json={"token": token, "article_id": "article-1", "action": "useful"},
        )
        second = await client.post(
            "/api/feedback",
            json={"token": token, "article_id": "article-1", "action": "useful"},
        )
    assert first.json()["status"] == "accepted"
    assert second.json()["status"] == "already_recorded"

    async with factory() as session:
        rows = (await session.execute(select(UserFeedback))).scalars().all()
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_block_source_alias_blocks_source(test_app) -> None:
    app, secret_key, factory = test_app
    token = build_feedback_token(
        secret_key=secret_key,
        user_id="user-a",
        article_id="article-1",
    )
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/api/feedback",
            json={"token": token, "article_id": "article-1", "action": "block_source"},
        )
    assert response.status_code == 200
    body = response.json()
    assert body["feedback_type"] == "mute_source"
    assert body["source_blocked"] is True

    async with factory() as session:
        source = await session.get(Source, "test-source")
    assert source is not None
    assert source.is_blocked is True


def test_normalize_feedback_action_alias() -> None:
    assert normalize_feedback_action("block_source") == "mute_source"
