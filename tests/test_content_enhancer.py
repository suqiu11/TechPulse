"""内容增强（阶段 1.8）单元测试。"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import httpx
import pytest

from core.models import Article, Source, UserConfig
from core.config import Settings
from notifier.base import NotificationPayload
from notifier.email_notifier import render_email_html, render_email_plain
from pipeline.content_enhancer import enhance_content, is_predominantly_english
from pipeline.llm_client import (
    CircuitBreaker,
    DeepSeekLLMClient,
    format_project_summary_text,
)
from pipeline.pusher import build_notification_payload


def _article(**overrides) -> Article:
    defaults = {
        "id": "article-1",
        "user_id": "user-a",
        "subscription_id": "claude-code",
        "title": "Release v2.1",
        "url": "https://example.com/a",
        "summary": "Adds MCP discovery and fixes reconnect.",
        "fingerprint": "abc",
        "url_hash": "d" * 64,
        "raw_score": 4,
        "priority_level": 4,
        "verdict": "llm:technical",
        "ironic_review": "Solid engineering release.",
        "is_active": True,
        "created_at": datetime.now(tz=UTC),
    }
    defaults.update(overrides)
    return Article(**defaults)


def _source(**overrides) -> Source:
    defaults = {
        "id": "claude-code",
        "name": "Claude Code",
        "url": "https://github.com/anthropics/claude-code/releases",
        "type": "github_release",
        "fetch_interval_minutes": 30,
        "is_official": True,
        "is_blocked": False,
    }
    defaults.update(overrides)
    return Source(**defaults)


def _user_config(**overrides) -> UserConfig:
    defaults = {
        "user_id": "user-a",
        "score_threshold": 3,
        "hardcore_keywords": [],
        "muted_sources": [],
        "muted_keywords": [],
    }
    defaults.update(overrides)
    return UserConfig(**defaults)


@pytest.fixture
def test_settings(monkeypatch) -> Settings:
    monkeypatch.setattr("core.config.load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("TECHPULSE_CURRENT_USER_ID", "user-a")
    monkeypatch.setenv("SECRET_KEY", "secret")
    monkeypatch.setenv("TECHPULSE_LLM_API_KEY", "test-key")
    from core.config import ConfigManager

    return ConfigManager().reload()


def test_is_predominantly_english_detects_english() -> None:
    assert is_predominantly_english(
        "OpenAI GPT-5 Release Notes",
        "Major update with new API endpoints.",
    )


def test_is_predominantly_english_rejects_chinese() -> None:
    assert not is_predominantly_english("OpenAI 发布 GPT-5", "重大更新包含新 API。")


def test_format_project_summary_text() -> None:
    text = format_project_summary_text(
        {
            "project_name": "Claude Code",
            "one_liner": "发布 v2.1",
            "key_changes": ["新增 MCP 服务发现", "修复断线重连"],
            "breaking_changes": None,
        }
    )
    assert text.startswith("项目摘要：Claude Code")
    assert "主要变化" in text
    assert "无重大破坏性变更" in text


def test_format_project_summary_with_breaking_changes() -> None:
    text = format_project_summary_text(
        {
            "project_name": "SDK",
            "one_liner": "发布 v3",
            "key_changes": ["重构 API"],
            "breaking_changes": ["移除旧端点"],
        }
    )
    assert "存在不兼容变更" in text


@pytest.mark.asyncio
async def test_enhance_content_skips_low_score(test_settings) -> None:
    client = AsyncMock(spec=DeepSeekLLMClient)
    article = _article(raw_score=2)
    result = await enhance_content(
        article,
        _user_config(score_threshold=3),
        source=_source(),
        llm_client=client,
        settings=test_settings,
    )
    assert result.project_summary is None
    client.summarize_project.assert_not_called()


@pytest.mark.asyncio
async def test_enhance_content_github_summary_applied(test_settings) -> None:
    summary_payload = {
        "project_name": "Claude Code",
        "one_liner": "发布 v2.1",
        "key_changes": ["新增 MCP"],
        "breaking_changes": None,
    }
    client = AsyncMock(spec=DeepSeekLLMClient)
    client.summarize_project = AsyncMock(return_value=summary_payload)
    client.circuit_breaker = CircuitBreaker()

    article = _article()
    result = await enhance_content(
        article,
        _user_config(),
        source=_source(type="github_release"),
        llm_client=client,
        settings=test_settings,
    )
    assert result.project_summary is not None
    assert "Claude Code" in result.project_summary
    client.summarize_project.assert_awaited_once()


@pytest.mark.asyncio
async def test_enhance_content_translation_degraded_on_failure(test_settings) -> None:
    client = AsyncMock(spec=DeepSeekLLMClient)
    client.translate = AsyncMock(side_effect=RuntimeError("timeout"))
    client.circuit_breaker = CircuitBreaker()

    article = _article(
        subscription_id="openai-news",
        title="GPT-5 is here",
        summary="OpenAI announces GPT-5 with new capabilities.",
    )
    source = _source(id="openai-news", type="rss")
    result = await enhance_content(
        article,
        _user_config(),
        source=source,
        llm_client=client,
        settings=test_settings,
    )
    assert result.title_zh is None
    assert result.summary_zh is None
    assert result.title == "GPT-5 is here"


@pytest.mark.asyncio
async def test_enhance_content_translation_success(test_settings) -> None:
    client = AsyncMock(spec=DeepSeekLLMClient)
    client.translate = AsyncMock(
        return_value={"title_zh": "GPT-5 正式发布", "summary_zh": "OpenAI 宣布 GPT-5。"}
    )
    client.circuit_breaker = CircuitBreaker()

    article = _article(
        subscription_id="openai-news",
        title="GPT-5 is here",
        summary="OpenAI announces GPT-5 with new capabilities.",
    )
    source = _source(id="openai-news", type="rss")
    result = await enhance_content(
        article,
        _user_config(),
        source=source,
        llm_client=client,
        settings=test_settings,
    )
    assert result.title_zh == "GPT-5 正式发布"
    assert result.summary_zh == "OpenAI 宣布 GPT-5。"


def test_build_notification_payload_includes_enhancement_fields() -> None:
    article = _article(
        title="GPT-5 is here",
        summary="English summary",
        title_zh="GPT-5 正式发布",
        summary_zh="中文摘要",
        project_summary="项目摘要：Claude Code 发布 v2.1。",
    )
    payload = build_notification_payload(
        article,
        secret_key="test-secret-key",
        feedback_gate_base_url="http://localhost:8000",
        is_hardcore=True,
    )
    assert payload.title == "GPT-5 正式发布"
    assert payload.title_zh == "GPT-5 正式发布"
    assert payload.original_title == "GPT-5 is here"
    assert payload.project_summary is not None
    assert payload.is_hardcore is True


def test_render_email_html_enhanced_layout() -> None:
    payload = NotificationPayload(
        user_id="user-a",
        article_id="article-1",
        title="GPT-5 正式发布",
        url="https://example.com/a",
        ironic_review="Strong technical value.",
        feedback_gate_url="http://localhost:8000/feedback-gate?token=tok",
        idempotency_key="user-a:article-1",
        is_hardcore=True,
        project_summary="项目摘要：Claude Code 发布 v2.1，主要变化：新增 MCP。",
        title_zh="GPT-5 正式发布",
        summary_zh="OpenAI 宣布 GPT-5。",
        original_title="GPT-5 is here",
        original_summary="OpenAI announces GPT-5.",
    )
    html_body = render_email_html(payload)
    assert "【硬核置顶】" in html_body
    assert "项目摘要（仅 GitHub）" in html_body
    assert "中文标题" in html_body
    assert "中文摘要" in html_body
    assert "原文" in html_body
    assert "Strong technical value." in html_body
    assert "feedback-gate" in html_body


def test_render_email_plain_enhanced_layout() -> None:
    payload = NotificationPayload(
        user_id="user-a",
        article_id="article-1",
        title="GPT-5 正式发布",
        url="https://example.com/a",
        ironic_review="Strong technical value.",
        feedback_gate_url="http://localhost:8000/feedback-gate?token=tok",
        idempotency_key="user-a:article-1",
        is_hardcore=True,
        project_summary="项目摘要：Claude Code 发布 v2.1。",
        title_zh="GPT-5 正式发布",
        summary_zh="OpenAI 宣布 GPT-5。",
        original_title="GPT-5 is here",
        original_summary="OpenAI announces GPT-5.",
    )
    plain = render_email_plain(payload)
    assert "【硬核置顶】" in plain
    assert "中文标题" in plain
    assert "Strong technical value." in plain


@pytest.mark.asyncio
async def test_deepseek_summarize_project_validates_schema() -> None:
    response_payload = {
        "choices": [
            {
                "message": {
                    "content": json.dumps(
                        {
                            "project_name": "MCP Servers",
                            "one_liner": "发布 v1.2",
                            "key_changes": ["新增传输层"],
                            "breaking_changes": None,
                        }
                    )
                }
            }
        ]
    }
    mock_response = httpx.Response(
        200,
        json=response_payload,
        request=httpx.Request("POST", "https://api.deepseek.com/v1/chat/completions"),
    )
    client = DeepSeekLLMClient(
        api_key="test-key",
        base_url="https://api.deepseek.com",
        model="deepseek-v4-pro",
        circuit_breaker=CircuitBreaker(failure_threshold=5),
    )
    client._client.post = AsyncMock(return_value=mock_response)

    result = await client.summarize_project("v1.2", "Adds transports")
    assert result["project_name"] == "MCP Servers"
