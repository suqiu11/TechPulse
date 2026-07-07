"""LLM 评分与熔断器单元测试（约束 15、21、32、33）。"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from core.models import Article, Source
from pipeline.llm_client import (
    ArticleScoringService,
    CircuitBreaker,
    CircuitState,
    DeepSeekLLMClient,
    LLMUnavailableError,
    ScoringMethod,
    build_scoring_prompt,
    compute_fallback_score,
    compute_prompt_hash,
    parse_json_content,
)


def test_parse_json_content_validates_schema() -> None:
    payload = parse_json_content(
        '{"score": 4, "comment": "Solid engineering write-up.", "is_marketing": false}'
    )
    assert payload["score"] == 4
    assert payload["is_marketing"] is False


def test_compute_prompt_hash_is_sha256() -> None:
    digest = compute_prompt_hash("hello")
    assert len(digest) == 64


def test_compute_fallback_score_official_source() -> None:
    result = compute_fallback_score(
        title="OpenAI GPT-5 MCP release",
        is_official=True,
        source_type="github_release",
    )
    assert 1 <= result.score <= 5
    assert result.scoring_method is ScoringMethod.FALLBACK


@pytest.mark.asyncio
async def test_circuit_breaker_opens_after_failures() -> None:
    breaker = CircuitBreaker(failure_threshold=3, cooldown_seconds=60)
    for _ in range(3):
        await breaker.record_failure()
    assert breaker.state is CircuitState.OPEN
    with pytest.raises(LLMUnavailableError):
        await breaker.before_call()


@pytest.mark.asyncio
async def test_deepseek_client_success() -> None:
    response_payload = {
        "choices": [
            {
                "message": {
                    "content": json.dumps(
                        {
                            "score": 5,
                            "comment": "Deep technical release notes.",
                            "is_marketing": False,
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

    prompt = build_scoring_prompt(
        title="MCP servers update",
        summary="Adds new transports",
        source_name="MCP Servers",
        source_type="github_release",
        is_official=True,
    )
    result = await client.score_content(prompt)
    assert result.score == 5
    assert result.scoring_method is ScoringMethod.LLM
    assert result.prompt_hash == compute_prompt_hash(prompt)
    await client.aclose()


@pytest.mark.asyncio
async def test_article_scoring_service_fallback_without_api_key() -> None:
    article = Article(
        id="article-1",
        user_id="user-a",
        subscription_id="test-source",
        title="Routine patch release",
        url="https://example.com/a",
        summary="Minor fixes",
        fingerprint="abc",
        url_hash="d" * 64,
        raw_score=3,
        priority_level=3,
        verdict="",
        ironic_review="",
        is_active=True,
        created_at=datetime.now(tz=UTC),
    )
    source = Source(
        id="test-source",
        name="Test",
        url="https://example.com/feed",
        type="rss",
        fetch_interval_minutes=30,
        is_official=False,
        is_blocked=False,
    )

    class DummySettings:
        current_user_id = "user-a"
        llm_api_key = ""

    service = ArticleScoringService(settings=DummySettings())
    outcome = await service.score_article(article, source)
    assert outcome.scoring_method is ScoringMethod.FALLBACK
    assert 1 <= article.raw_score <= 5
    assert article.llm_prompt_hash is None


@pytest.mark.asyncio
async def test_article_scoring_service_skips_hardcore() -> None:
    article = Article(
        id="article-2",
        user_id="user-a",
        subscription_id="test-source",
        title="Claude Code MCP",
        url="https://example.com/b",
        summary="Release",
        fingerprint="def",
        url_hash="e" * 64,
        raw_score=5,
        priority_level=5,
        verdict="",
        ironic_review="",
        is_active=True,
        created_at=datetime.now(tz=UTC),
    )
    source = Source(
        id="test-source",
        name="Test",
        url="https://example.com/feed",
        type="github_release",
        fetch_interval_minutes=30,
        is_official=True,
        is_blocked=False,
    )

    class DummySettings:
        current_user_id = "user-a"
        llm_api_key = ""

    service = ArticleScoringService(settings=DummySettings())
    with patch.object(ArticleScoringService, "_get_llm_client") as mock_client:
        outcome = await service.score_article(article, source, skip_llm_scoring=True)
        mock_client.assert_not_called()
    assert outcome.scoring_method is ScoringMethod.SKIPPED
