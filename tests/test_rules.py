"""硬核置顶规则单元测试（约束 5、7、11、21）。"""

from __future__ import annotations

import pytest

from pipeline.rules import (
    ArticleSourceContext,
    HardcoreArticle,
    HardcoreSourceType,
    HardcoreUserConfig,
    check_hardcore,
    normalize_hardcore_text,
    resolve_hardcore_source_type,
)
from pipeline.scraper import SourceType


def _source(
    *,
    source_id: str = "github-anthropics-claude-code",
    schema_type: str = SourceType.GITHUB_RELEASE.value,
    is_official: bool = True,
) -> ArticleSourceContext:
    return ArticleSourceContext.from_schema_dict(
        {
            "id": source_id,
            "name": "Test Source",
            "url": "https://api.github.com/repos/anthropics/claude-code/releases",
            "type": schema_type,
            "fetch_interval_minutes": 30,
            "is_official": is_official,
            "is_blocked": False,
        }
    )


def _user_config(*keywords: str) -> HardcoreUserConfig:
    return HardcoreUserConfig.from_schema_dict(
        {
            "user_id": "user-a",
            "score_threshold": 3,
            "hardcore_keywords": list(keywords),
            "muted_sources": [],
            "muted_keywords": [],
        }
    )


def _article(*, title: str, source: ArticleSourceContext) -> HardcoreArticle:
    return HardcoreArticle(
        article_id="article-1",
        user_id="user-a",
        subscription_id=source.id,
        title=title,
        priority_level=3,
        raw_score=3,
        source=source,
    )


def test_normalize_hardcore_text_equivalence() -> None:
    assert normalize_hardcore_text("Claude-Code") == normalize_hardcore_text("claude code")
    assert normalize_hardcore_text("Claude-Code") == normalize_hardcore_text("claudecode")


def test_resolve_hardcore_source_type_mapping() -> None:
    assert resolve_hardcore_source_type(SourceType.GITHUB_RELEASE.value, True) == "github_release"
    assert resolve_hardcore_source_type(SourceType.RSS.value, True) == "official_blog"
    assert resolve_hardcore_source_type(SourceType.RSS.value, False) == "rss"


def test_check_hardcore_matches_github_release_with_mcp() -> None:
    source = _source()
    article = _article(title="Release v1.0 with MCP support", source=source)
    config = _user_config("MCP")

    assert check_hardcore(article, config) is True
    assert article.priority_level == 5
    assert article.raw_score == 5
    assert article.skip_llm_scoring is True


def test_check_hardcore_matches_claude_code_variants() -> None:
    source = _source()
    config = _user_config("Claude Code")

    for title in ("Claude Code v2", "claude-code update", "CLAUDECODE nightly"):
        article = _article(title=title, source=source)
        assert check_hardcore(article, config) is True
        assert article.skip_llm_scoring is True


def test_check_hardcore_rejects_non_official_rss() -> None:
    source = _source(
        source_id="v2ex-hot",
        schema_type=SourceType.RSS.value,
        is_official=False,
    )
    article = _article(title="Claude Code on V2EX", source=source)
    config = _user_config("Claude Code")

    assert check_hardcore(article, config) is False
    assert article.priority_level == 3
    assert article.skip_llm_scoring is False


def test_check_hardcore_matches_official_blog_rss() -> None:
    source = _source(
        source_id="openai-news",
        schema_type=SourceType.RSS.value,
        is_official=True,
    )
    source = ArticleSourceContext(
        id=source.id,
        type=HardcoreSourceType.OFFICIAL_BLOG,
        schema_type=source.schema_type,
        is_official=source.is_official,
    )
    article = _article(title="GPT-5 announcement", source=source)
    config = _user_config("GPT")

    assert check_hardcore(article, config) is True
    assert article.priority_level == 5


def test_check_hardcore_no_keyword_match() -> None:
    source = _source()
    article = _article(title="Regular maintenance release", source=source)
    config = _user_config("OpenClaw")

    assert check_hardcore(article, config) is False
    assert article.skip_llm_scoring is False


def test_check_hardcore_rejects_mismatched_user_id() -> None:
    source = _source()
    article = _article(title="MCP release", source=source)
    article.user_id = "user-b"
    config = _user_config("MCP")

    with pytest.raises(ValueError, match="user_id"):
        check_hardcore(article, config)
