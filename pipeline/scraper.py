"""异步并发抓取引擎：SourceManager 加载种子源，ScraperEngine 调度 RSS/GitHub 抓取。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import time
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

import feedparser
import httpx
import yaml
from jsonschema.exceptions import ValidationError

from core.logger import async_trace_span, get_logger
from core.schema_validator import format_validation_error, validate_instance

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_SOURCES_PATH = _PROJECT_ROOT / "config" / "sources.yaml"

REQUEST_TIMEOUT_SECONDS = 15.0
MAX_RETRIES = 2
CONCURRENCY_LIMIT = 5
SUMMARY_MAX_LENGTH = 8192
GITHUB_ACCEPT_HEADER = "application/vnd.github+json"
USER_AGENT = "TechPulse/0.1.0 (+https://github.com/techpulse/techpulse)"


class SourceType(StrEnum):
    RSS = "rss"
    GITHUB_RELEASE = "github_release"


@dataclass(frozen=True, slots=True)
class SourceRecord:
    id: str
    name: str
    url: str
    type: SourceType
    fetch_interval_minutes: int
    is_official: bool
    is_blocked: bool

    def to_schema_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "url": self.url,
            "type": self.type.value,
            "fetch_interval_minutes": self.fetch_interval_minutes,
            "is_official": self.is_official,
            "is_blocked": self.is_blocked,
        }

    @classmethod
    def from_schema_dict(cls, payload: dict[str, Any]) -> SourceRecord:
        validated = validate_instance(payload, "sources.json")
        return cls(
            id=validated["id"],
            name=validated["name"],
            url=validated["url"],
            type=SourceType(validated["type"]),
            fetch_interval_minutes=validated["fetch_interval_minutes"],
            is_official=validated["is_official"],
            is_blocked=validated["is_blocked"],
        )


@dataclass(frozen=True, slots=True)
class RawArticle:
    subscription_id: str
    title: str
    url: str
    summary: str
    url_hash: str

    @staticmethod
    def compute_url_hash(url: str) -> str:
        return hashlib.sha256(url.encode("utf-8")).hexdigest()

    @classmethod
    def create(
        cls,
        *,
        subscription_id: str,
        title: str,
        url: str,
        summary: str,
    ) -> RawArticle:
        normalized_url = url.strip()
        normalized_title = title.strip()
        if not normalized_url:
            raise ValueError("文章 URL 不能为空")
        if not normalized_title:
            raise ValueError("文章标题不能为空")
        clipped_summary = summary.strip()[:SUMMARY_MAX_LENGTH]
        return cls(
            subscription_id=subscription_id,
            title=normalized_title,
            url=normalized_url,
            summary=clipped_summary,
            url_hash=cls.compute_url_hash(normalized_url),
        )


class SourceManager:
    """从 config/sources.yaml 加载订阅源，并对照 sources.json 做 Schema 校验。"""

    __slots__ = ("_sources_path",)

    def __init__(self, sources_path: Path | None = None) -> None:
        self._sources_path = sources_path or _DEFAULT_SOURCES_PATH

    @property
    def sources_path(self) -> Path:
        return self._sources_path

    def load_all(self) -> list[SourceRecord]:
        if not self._sources_path.is_file():
            raise FileNotFoundError(f"种子源配置文件不存在: {self._sources_path}")

        payload = yaml.safe_load(self._sources_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("sources.yaml 顶层必须是映射对象")

        raw_sources = payload.get("sources")
        if not isinstance(raw_sources, list) or not raw_sources:
            raise ValueError("sources.yaml 必须包含非空的 sources 列表")

        records: list[SourceRecord] = []
        for index, item in enumerate(raw_sources):
            if not isinstance(item, dict):
                raise ValueError(f"sources[{index}] 必须是映射对象")
            try:
                records.append(SourceRecord.from_schema_dict(item))
            except ValidationError as exc:
                detail = format_validation_error(exc)
                raise ValueError(f"sources[{index}] Schema 校验失败: {detail}") from exc

        return records

    def load_active(self) -> list[SourceRecord]:
        return [source for source in self.load_all() if not source.is_blocked]


class ScraperEngine:
    """并发抓取引擎：Semaphore(5) 限流，15 秒超时，失败重试 2 次。"""

    __slots__ = (
        "_client",
        "_concurrency_limit",
        "_logger",
        "_max_retries",
        "_owns_client",
        "_semaphore",
        "_timeout_seconds",
    )

    def __init__(
        self,
        *,
        client: httpx.AsyncClient | None = None,
        concurrency_limit: int = CONCURRENCY_LIMIT,
        timeout_seconds: float = REQUEST_TIMEOUT_SECONDS,
        max_retries: int = MAX_RETRIES,
    ) -> None:
        self._concurrency_limit = concurrency_limit
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._semaphore = asyncio.Semaphore(concurrency_limit)
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            headers={"User-Agent": USER_AGENT},
            follow_redirects=True,
        )
        self._logger = get_logger("pipeline.scraper")

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> ScraperEngine:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    async def scrape_sources(self, sources: list[SourceRecord]) -> list[RawArticle]:
        if not sources:
            return []

        async with async_trace_span("scrape", "pipeline.scraper"):
            tasks = [self._scrape_source(source) for source in sources]
            batches = await asyncio.gather(*tasks)
            articles: list[RawArticle] = []
            for batch in batches:
                articles.extend(batch)
            return articles

    async def scrape_active_sources(self, manager: SourceManager) -> list[RawArticle]:
        return await self.scrape_sources(manager.load_active())

    async def _scrape_source(self, source: SourceRecord) -> list[RawArticle]:
        async with self._semaphore:
            started_at = time.perf_counter()
            try:
                if source.type is SourceType.RSS:
                    articles = await self._fetch_rss_source(source)
                elif source.type is SourceType.GITHUB_RELEASE:
                    articles = await self._fetch_github_releases(source)
                else:
                    raise ValueError(f"不支持的源类型: {source.type}")

                duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
                self._logger.info(
                    "scrape_success",
                    stage="scrape",
                    source=source.id,
                    source_type=source.type.value,
                    source_url=source.url,
                    article_count=len(articles),
                    duration_ms=duration_ms,
                )
                return articles
            except Exception as exc:
                duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
                self._logger.error(
                    "scrape_dead_letter",
                    stage="scrape",
                    source=source.id,
                    source_type=source.type.value,
                    source_url=source.url,
                    source_name=source.name,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                    duration_ms=duration_ms,
                    dead_letter=True,
                )
                return []

    async def _fetch_with_retry(
        self,
        source: SourceRecord,
        url: str,
        *,
        extra_headers: dict[str, str] | None = None,
    ) -> httpx.Response:
        headers = {"User-Agent": USER_AGENT}
        if extra_headers:
            headers.update(extra_headers)

        last_error: Exception | None = None
        total_attempts = self._max_retries + 1

        for attempt in range(1, total_attempts + 1):
            try:
                response = await self._client.get(url, headers=headers)
                response.raise_for_status()
                return response
            except (httpx.TimeoutException, httpx.HTTPError, httpx.TransportError) as exc:
                last_error = exc
                self._logger.warning(
                    "scrape_retry",
                    stage="scrape",
                    source=source.id,
                    source_url=url,
                    attempt=attempt,
                    max_attempts=total_attempts,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )
                if attempt < total_attempts:
                    await asyncio.sleep(min(0.5 * attempt, 2.0))

        assert last_error is not None
        raise last_error

    async def _fetch_rss_source(self, source: SourceRecord) -> list[RawArticle]:
        response = await self._fetch_with_retry(source, source.url)
        parsed = await asyncio.to_thread(feedparser.parse, response.content)
        if getattr(parsed, "bozo", False):
            bozo_exception = getattr(parsed, "bozo_exception", None)
            self._logger.warning(
                "rss_parse_warning",
                stage="scrape",
                source=source.id,
                source_url=source.url,
                bozo_exception=str(bozo_exception) if bozo_exception else "unknown",
            )

        entries = getattr(parsed, "entries", [])
        articles: list[RawArticle] = []
        for entry in entries:
            article = self._entry_to_raw_article(source, entry)
            if article is not None:
                articles.append(article)
        return articles

    async def _fetch_github_releases(self, source: SourceRecord) -> list[RawArticle]:
        headers = {
            "Accept": GITHUB_ACCEPT_HEADER,
            "X-GitHub-Api-Version": "2022-11-28",
        }
        github_token = os.getenv("GITHUB_TOKEN", "").strip() or os.getenv(
            "TECHPULSE_GITHUB_TOKEN", ""
        ).strip()
        if github_token:
            headers["Authorization"] = f"Bearer {github_token}"

        response = await self._fetch_with_retry(
            source,
            source.url,
            extra_headers=headers,
        )
        releases = json.loads(response.text)
        if not isinstance(releases, list):
            raise ValueError("GitHub Releases API 响应不是 JSON 数组")

        articles: list[RawArticle] = []
        for release in releases:
            if not isinstance(release, dict):
                continue
            article = self._github_release_to_raw_article(source, release)
            if article is not None:
                articles.append(article)
        return articles

    def _entry_to_raw_article(self, source: SourceRecord, entry: Any) -> RawArticle | None:
        title = self._first_non_empty(
            self._extract_text(getattr(entry, "title", None)),
            self._extract_text(entry.get("title") if isinstance(entry, dict) else None),
        )
        url = self._first_non_empty(
            self._extract_text(getattr(entry, "link", None)),
            self._extract_link_from_entry(entry),
        )
        summary = self._extract_summary(entry)
        if not title or not url:
            return None
        return RawArticle.create(
            subscription_id=source.id,
            title=title,
            url=url,
            summary=summary,
        )

    def _github_release_to_raw_article(
        self,
        source: SourceRecord,
        release: dict[str, Any],
    ) -> RawArticle | None:
        url = self._first_non_empty(
            self._extract_text(release.get("html_url")),
            self._extract_text(release.get("url")),
        )
        title = self._first_non_empty(
            self._extract_text(release.get("name")),
            self._extract_text(release.get("tag_name")),
        )
        summary = self._first_non_empty(
            self._extract_text(release.get("body")),
            "",
        )
        if not title or not url:
            return None
        return RawArticle.create(
            subscription_id=source.id,
            title=title,
            url=url,
            summary=summary,
        )

    @staticmethod
    def _extract_text(value: Any) -> str:
        if value is None:
            return ""
        return str(value).strip()

    @staticmethod
    def _first_non_empty(*values: str) -> str:
        for value in values:
            if value:
                return value
        return ""

    def _extract_summary(self, entry: Any) -> str:
        if isinstance(entry, dict):
            candidates = [
                entry.get("summary"),
                entry.get("description"),
                entry.get("content"),
            ]
        else:
            candidates = [
                getattr(entry, "summary", None),
                getattr(entry, "description", None),
                getattr(entry, "content", None),
            ]

        for candidate in candidates:
            if isinstance(candidate, list) and candidate:
                first = candidate[0]
                if isinstance(first, dict):
                    text = self._extract_text(first.get("value"))
                    if text:
                        return text
            text = self._extract_text(candidate)
            if text:
                return text
        return ""

    @staticmethod
    def _extract_link_from_entry(entry: Any) -> str:
        links = getattr(entry, "links", None)
        if not links and isinstance(entry, dict):
            links = entry.get("links")
        if not isinstance(links, list):
            return ""
        for link in links:
            if isinstance(link, dict) and link.get("rel") in (None, "alternate"):
                href = link.get("href")
                if href:
                    return str(href).strip()
        return ""


def source_record_to_log_dict(source: SourceRecord) -> dict[str, Any]:
    return source.to_schema_dict()
