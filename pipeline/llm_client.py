"""DeepSeek LLM 评分客户端、熔断器与规则降级（阶段 1.4）。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

import httpx

from core.config import Settings, get_settings
from core.logger import async_trace_span, get_logger
from core.models import Article, Source
from core.schema_validator import validate_instance
from pipeline.deduplicator import article_to_schema_dict

LLM_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 1
DEFAULT_FAILURE_THRESHOLD = 5
DEFAULT_COOLDOWN_SECONDS = 300

SYSTEM_PROMPT = """你是一位拥有 15 年经验的资深软件架构师，以严厉、挑剔、理性著称。
你的任务是评估技术资讯的质量，并给出结构化 JSON 输出。

评分标准（score 1-5）：
1 = 纯营销水文，无实质技术信息
2 = 轻度技术包装，实质内容稀薄
3 = 普通技术新闻，有一定信息但缺乏深度
4 = 高质量技术内容，有明确技术细节或工程价值
5 = 硬核技术干货，对工程师有直接参考价值

你必须且只能输出一个 JSON 对象，不得包含 Markdown 代码块或任何额外文字：
{"score": 1-5的整数, "comment": "理性技术点评", "is_marketing": true或false}

comment 要求：简洁、专业、直指要害，点明技术价值或营销本质。"""

PROJECT_SUMMARY_SYSTEM_PROMPT = """你是一位资深技术文档专家，擅长从 GitHub Release Notes 中提炼工程价值。
你的任务是从 Release 标题与正文中提炼结构化项目更新摘要。

你必须且只能输出一个 JSON 对象，不得包含 Markdown 代码块或任何额外文字：
{"project_name": "项目名", "one_liner": "简要介绍", "key_changes": ["变化1", "变化2"], "breaking_changes": ["不兼容变更说明"] 或 null}

要求：
- project_name 为仓库或产品名称
- one_liner 一句话概括本次发布
- key_changes 列出 1-5 条主要变化，使用简洁中文
- breaking_changes 若无破坏性变更则设为 null"""

TRANSLATE_SYSTEM_PROMPT = """你是一位专业的技术文档翻译专家。
请将英文技术文章的标题与摘要翻译为准确、专业的中文技术用语，保持原意，禁止添加解释或衍生内容。

你必须且只能输出一个 JSON 对象，不得包含 Markdown 代码块或任何额外文字：
{"title_zh": "中文标题", "summary_zh": "中文摘要"}"""

TECH_SIGNAL_WORDS = (
    "gpt",
    "claude",
    "llm",
    "mcp",
    "openai",
    "gemini",
    "anthropic",
    "deepseek",
    "agent",
    "api",
    "model",
    "release",
    "sdk",
    "inference",
    "transformer",
    "rag",
    "embedding",
)


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class ScoringMethod(StrEnum):
    LLM = "llm"
    FALLBACK = "fallback"
    SKIPPED = "skipped"


class LLMUnavailableError(Exception):
    """LLM 不可用（熔断开启或调用失败），应触发规则降级。"""


@dataclass(frozen=True, slots=True)
class LLMScoreResult:
    score: int
    comment: str
    is_marketing: bool
    prompt_hash: str
    scoring_method: ScoringMethod


@dataclass(frozen=True, slots=True)
class ArticleScoringOutcome:
    article_id: str
    raw_score: int
    priority_level: int
    verdict: str
    ironic_review: str
    llm_prompt_hash: str | None
    scoring_method: ScoringMethod
    circuit_breaker_state: str


class CircuitBreaker:
    """连续失败熔断器，状态在结构化日志中可视化（约束 33）。"""

    __slots__ = (
        "_cooldown_seconds",
        "_consecutive_failures",
        "_failure_threshold",
        "_lock",
        "_logger",
        "_opened_at",
        "_state",
    )

    def __init__(
        self,
        *,
        failure_threshold: int = DEFAULT_FAILURE_THRESHOLD,
        cooldown_seconds: int = DEFAULT_COOLDOWN_SECONDS,
    ) -> None:
        self._failure_threshold = failure_threshold
        self._cooldown_seconds = cooldown_seconds
        self._consecutive_failures = 0
        self._state = CircuitState.CLOSED
        self._opened_at: float | None = None
        self._lock = asyncio.Lock()
        self._logger = get_logger("pipeline.llm_client.circuit_breaker")

    @property
    def state(self) -> CircuitState:
        return self._state

    async def before_call(self) -> None:
        async with self._lock:
            if self._state is CircuitState.OPEN:
                if self._opened_at is None:
                    self._transition_to(CircuitState.HALF_OPEN)
                elif time.monotonic() - self._opened_at >= self._cooldown_seconds:
                    self._transition_to(CircuitState.HALF_OPEN)
                else:
                    self._log_state(event="circuit_breaker_rejected")
                    raise LLMUnavailableError("断路器处于开启状态，暂停 LLM 调用")

    async def record_success(self) -> None:
        async with self._lock:
            self._consecutive_failures = 0
            if self._state is not CircuitState.CLOSED:
                self._transition_to(CircuitState.CLOSED)

    async def record_failure(self) -> None:
        async with self._lock:
            self._consecutive_failures += 1
            if self._state is CircuitState.HALF_OPEN:
                self._transition_to(CircuitState.OPEN)
                return
            if self._consecutive_failures >= self._failure_threshold:
                self._transition_to(CircuitState.OPEN)

    def _transition_to(self, new_state: CircuitState) -> None:
        previous = self._state
        self._state = new_state
        if new_state is CircuitState.OPEN:
            self._opened_at = time.monotonic()
        elif new_state is CircuitState.CLOSED:
            self._opened_at = None
            self._consecutive_failures = 0
        self._log_state(
            event="circuit_breaker_state_changed",
            previous_state=previous.value,
            new_state=new_state.value,
        )

    def _log_state(self, *, event: str, **extra: Any) -> None:
        remaining_cooldown = None
        if self._state is CircuitState.OPEN and self._opened_at is not None:
            elapsed = time.monotonic() - self._opened_at
            remaining_cooldown = max(0.0, round(self._cooldown_seconds - elapsed, 2))
        self._logger.warning(
            event,
            stage="llm_score",
            source="pipeline.llm_client",
            circuit_breaker_state=self._state.value,
            consecutive_failures=self._consecutive_failures,
            failure_threshold=self._failure_threshold,
            cooldown_seconds=self._cooldown_seconds,
            remaining_cooldown_seconds=remaining_cooldown,
            **extra,
        )


class LLMClient(ABC):
    """LLM 客户端抽象扩展点（约束 27）。"""

    @abstractmethod
    async def score_content(self, prompt_text: str) -> LLMScoreResult:
        raise NotImplementedError

    @abstractmethod
    async def summarize_project(self, title: str, body: str) -> dict[str, Any]:
        raise NotImplementedError

    @abstractmethod
    async def translate(self, title: str, summary: str) -> dict[str, Any]:
        raise NotImplementedError


class DeepSeekLLMClient(LLMClient):
    """DeepSeek-V4-Pro OpenAI 兼容接口适配器。"""

    __slots__ = (
        "_base_url",
        "_circuit_breaker",
        "_client",
        "_logger",
        "_max_retries",
        "_model",
        "_owns_client",
        "_timeout_seconds",
        "_api_key",
    )

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str,
        model: str,
        timeout_seconds: float = LLM_TIMEOUT_SECONDS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        circuit_breaker: CircuitBreaker | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if not api_key:
            raise ValueError("TECHPULSE_LLM_API_KEY 未配置")
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._model = model
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._circuit_breaker = circuit_breaker or CircuitBreaker()
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_seconds),
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
        )
        self._logger = get_logger("pipeline.llm_client")

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> DeepSeekLLMClient:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()

    @property
    def circuit_breaker(self) -> CircuitBreaker:
        return self._circuit_breaker

    async def score_content(self, prompt_text: str) -> LLMScoreResult:
        prompt_hash = compute_prompt_hash(prompt_text)
        await self._circuit_breaker.before_call()

        total_attempts = self._max_retries + 1
        last_error: Exception | None = None

        for attempt in range(1, total_attempts + 1):
            started_at = time.perf_counter()
            try:
                payload = await self._invoke_chat_completion(prompt_text)
                duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
                result = parse_llm_score_payload(payload)
                await self._circuit_breaker.record_success()
                self._logger.info(
                    "llm_score_success",
                    stage="llm_score",
                    source="pipeline.llm_client",
                    circuit_breaker_state=self._circuit_breaker.state.value,
                    attempt=attempt,
                    duration_ms=duration_ms,
                    prompt_hash=prompt_hash,
                    score=result.score,
                    is_marketing=result.is_marketing,
                )
                return LLMScoreResult(
                    score=result.score,
                    comment=result.comment,
                    is_marketing=result.is_marketing,
                    prompt_hash=prompt_hash,
                    scoring_method=ScoringMethod.LLM,
                )
            except Exception as exc:
                last_error = exc
                duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
                self._logger.warning(
                    "llm_score_retry",
                    stage="llm_score",
                    source="pipeline.llm_client",
                    circuit_breaker_state=self._circuit_breaker.state.value,
                    attempt=attempt,
                    max_attempts=total_attempts,
                    duration_ms=duration_ms,
                    prompt_hash=prompt_hash,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )
                if attempt < total_attempts:
                    await asyncio.sleep(min(0.5 * attempt, 2.0))

        await self._circuit_breaker.record_failure()
        self._logger.error(
            "llm_score_failed",
            stage="llm_score",
            source="pipeline.llm_client",
            circuit_breaker_state=self._circuit_breaker.state.value,
            prompt_hash=prompt_hash,
            error_type=type(last_error).__name__ if last_error else "Unknown",
            error_message=str(last_error) if last_error else "unknown",
        )
        raise LLMUnavailableError(str(last_error) if last_error else "LLM 调用失败")

    async def summarize_project(self, title: str, body: str) -> dict[str, Any]:
        user_prompt = (
            f"Release 标题: {title.strip()}\n"
            f"Release 正文:\n{body.strip()[:6000]}"
        )
        return await self._invoke_structured_json(
            system_prompt=PROJECT_SUMMARY_SYSTEM_PROMPT,
            user_prompt=user_prompt,
            schema_name="llm_project_summary_response.json",
            stage="content_enhance",
            operation="summarize_project",
        )

    async def translate(self, title: str, summary: str) -> dict[str, Any]:
        user_prompt = (
            f"英文标题: {title.strip()}\n"
            f"英文摘要: {summary.strip()[:4000]}"
        )
        return await self._invoke_structured_json(
            system_prompt=TRANSLATE_SYSTEM_PROMPT,
            user_prompt=user_prompt,
            schema_name="llm_translate_response.json",
            stage="content_enhance",
            operation="translate",
        )

    async def _invoke_structured_json(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        schema_name: str,
        stage: str,
        operation: str,
    ) -> dict[str, Any]:
        prompt_hash = compute_prompt_hash(f"{system_prompt}\n{user_prompt}")
        await self._circuit_breaker.before_call()

        total_attempts = self._max_retries + 1
        last_error: Exception | None = None

        for attempt in range(1, total_attempts + 1):
            started_at = time.perf_counter()
            try:
                payload = await self._invoke_chat_completion_with_system(
                    system_prompt,
                    user_prompt,
                )
                duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
                validated = validate_instance(payload, schema_name)
                await self._circuit_breaker.record_success()
                self._logger.info(
                    f"llm_{operation}_success",
                    stage=stage,
                    source="pipeline.llm_client",
                    circuit_breaker_state=self._circuit_breaker.state.value,
                    attempt=attempt,
                    duration_ms=duration_ms,
                    prompt_hash=prompt_hash,
                )
                return validated
            except Exception as exc:
                last_error = exc
                duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
                self._logger.warning(
                    f"llm_{operation}_retry",
                    stage=stage,
                    source="pipeline.llm_client",
                    circuit_breaker_state=self._circuit_breaker.state.value,
                    attempt=attempt,
                    max_attempts=total_attempts,
                    duration_ms=duration_ms,
                    prompt_hash=prompt_hash,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )
                if attempt < total_attempts:
                    await asyncio.sleep(min(0.5 * attempt, 2.0))

        await self._circuit_breaker.record_failure()
        self._logger.error(
            f"llm_{operation}_failed",
            stage=stage,
            source="pipeline.llm_client",
            circuit_breaker_state=self._circuit_breaker.state.value,
            prompt_hash=prompt_hash,
            error_type=type(last_error).__name__ if last_error else "Unknown",
            error_message=str(last_error) if last_error else "unknown",
        )
        raise LLMUnavailableError(str(last_error) if last_error else "LLM 调用失败")

    async def _invoke_chat_completion_with_system(
        self,
        system_prompt: str,
        user_prompt: str,
    ) -> dict[str, Any]:
        request_body = {
            "model": self._model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "response_format": {"type": "json_object"},
            "temperature": 0.2,
        }
        response = await self._client.post(
            f"{self._base_url}/v1/chat/completions",
            json=request_body,
        )
        response.raise_for_status()
        body = response.json()
        choices = body.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ValueError("LLM 响应缺少 choices")
        message = choices[0].get("message", {})
        content = message.get("content")
        if not isinstance(content, str) or not content.strip():
            raise ValueError("LLM 响应 content 为空")
        return parse_json_object(content)

    async def _invoke_chat_completion(self, prompt_text: str) -> dict[str, Any]:
        return await self._invoke_chat_completion_with_system(SYSTEM_PROMPT, prompt_text)


def compute_prompt_hash(prompt_text: str) -> str:
    return hashlib.sha256(prompt_text.encode("utf-8")).hexdigest()


def build_scoring_prompt(
    *,
    title: str,
    summary: str,
    source_name: str,
    source_type: str,
    is_official: bool,
) -> str:
    return (
        f"来源名称: {source_name}\n"
        f"来源类型: {source_type}\n"
        f"是否官方源: {'是' if is_official else '否'}\n"
        f"标题: {title.strip()}\n"
        f"摘要: {summary.strip()[:2000]}"
    )


def parse_json_object(content: str) -> dict[str, Any]:
    stripped = content.strip()
    fenced = re.search(r"\{.*\}", stripped, flags=re.DOTALL)
    candidate = fenced.group(0) if fenced else stripped
    parsed = json.loads(candidate)
    if not isinstance(parsed, dict):
        raise ValueError("LLM 输出不是 JSON 对象")
    return parsed


def parse_json_content(content: str) -> dict[str, Any]:
    return validate_instance(parse_json_object(content), "llm_score_response.json")


@dataclass(frozen=True, slots=True)
class ParsedLLMScore:
    score: int
    comment: str
    is_marketing: bool


def parse_llm_score_payload(payload: dict[str, Any]) -> ParsedLLMScore:
    validated = validate_instance(payload, "llm_score_response.json")
    return ParsedLLMScore(
        score=validated["score"],
        comment=validated["comment"],
        is_marketing=validated["is_marketing"],
    )


def format_project_summary_text(payload: dict[str, Any]) -> str:
    validated = validate_instance(payload, "llm_project_summary_response.json")
    project_name = validated["project_name"]
    one_liner = validated["one_liner"]
    key_changes = validated["key_changes"]
    breaking_changes = validated["breaking_changes"]

    changes_text = "、".join(key_changes) if key_changes else "无显著变化"
    summary = f"项目摘要：{project_name}{one_liner}，主要变化：{changes_text}。"
    if breaking_changes:
        summary += f"存在不兼容变更：{'、'.join(breaking_changes)}。"
    else:
        summary += "无重大破坏性变更。"
    return summary[:4096]


def compute_source_quality_score(*, is_official: bool, source_type: str) -> int:
    if is_official and source_type == "github_release":
        return 5
    if is_official:
        return 4
    return 2


def compute_title_signal_density(title: str) -> float:
    normalized = title.lower()
    tokens = [token for token in re.split(r"\W+", normalized) if token]
    if not tokens:
        return 0.0
    hits = sum(1 for word in TECH_SIGNAL_WORDS if word in normalized)
    return hits / len(tokens)


def compute_fallback_score(
    *,
    title: str,
    is_official: bool,
    source_type: str,
) -> LLMScoreResult:
    source_quality = compute_source_quality_score(is_official=is_official, source_type=source_type)
    density = compute_title_signal_density(title)
    blended = source_quality * 0.55 + min(density * 5.0, 2.5) + 0.5
    score = max(1, min(5, int(round(blended))))
    hits = [word for word in TECH_SIGNAL_WORDS if word in title.lower()]
    is_marketing = score <= 2 and not hits
    comment = (
        f"[规则降级评分] 来源基础分={source_quality}，标题信号词密度={density:.2f}，"
        f"命中词={hits if hits else '无'}。"
    )
    prompt_stub = f"fallback::{title}"
    return LLMScoreResult(
        score=score,
        comment=comment,
        is_marketing=is_marketing,
        prompt_hash=compute_prompt_hash(prompt_stub),
        scoring_method=ScoringMethod.FALLBACK,
    )


def build_verdict(is_marketing: bool, scoring_method: ScoringMethod) -> str:
    label = "marketing" if is_marketing else "technical"
    return f"{scoring_method.value}:{label}"


class ArticleScoringService:
    """文章 LLM 评分编排：写入 articles 表并留痕 prompt_hash。"""

    __slots__ = ("_llm_client", "_logger", "_settings")

    def __init__(
        self,
        llm_client: LLMClient | None = None,
        *,
        settings: Settings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._llm_client = llm_client
        self._logger = get_logger("pipeline.llm_client.scoring")

    @property
    def circuit_breaker_state(self) -> str:
        if isinstance(self._llm_client, DeepSeekLLMClient):
            return self._llm_client.circuit_breaker.state.value
        return CircuitState.CLOSED.value

    def _get_llm_client(self) -> DeepSeekLLMClient:
        if self._llm_client is None:
            if not self._settings.llm_api_key:
                raise LLMUnavailableError("未配置 LLM API Key")
            self._llm_client = build_deepseek_client(self._settings)
        if not isinstance(self._llm_client, DeepSeekLLMClient):
            raise TypeError("ArticleScoringService 需要 DeepSeekLLMClient 实例")
        return self._llm_client

    async def score_article(
        self,
        article: Article,
        source: Source,
        *,
        skip_llm_scoring: bool = False,
    ) -> ArticleScoringOutcome:
        if article.user_id != self._settings.current_user_id:
            raise ValueError("article.user_id 与当前配置用户不一致")

        async with async_trace_span("llm_score", source.id):
            if skip_llm_scoring or article.priority_level >= 5:
                outcome = ArticleScoringOutcome(
                    article_id=article.id,
                    raw_score=article.raw_score,
                    priority_level=article.priority_level,
                    verdict=article.verdict or "skipped:technical",
                    ironic_review=article.ironic_review,
                    llm_prompt_hash=article.llm_prompt_hash,
                    scoring_method=ScoringMethod.SKIPPED,
                    circuit_breaker_state=self.circuit_breaker_state,
                )
                self._logger.info(
                    "llm_score_skipped",
                    stage="llm_score",
                    source=source.id,
                    article_id=article.id,
                    user_id=article.user_id,
                    skip_llm_scoring=skip_llm_scoring,
                    priority_level=article.priority_level,
                    circuit_breaker_state=self.circuit_breaker_state,
                )
                return outcome

            prompt_text = build_scoring_prompt(
                title=article.title,
                summary=article.summary,
                source_name=source.name,
                source_type=source.type,
                is_official=source.is_official,
            )

            try:
                llm_client = self._get_llm_client()
                score_result = await llm_client.score_content(prompt_text)
            except LLMUnavailableError:
                score_result = compute_fallback_score(
                    title=article.title,
                    is_official=source.is_official,
                    source_type=source.type,
                )
                self._logger.warning(
                    "llm_score_fallback",
                    stage="llm_score",
                    source=source.id,
                    article_id=article.id,
                    user_id=article.user_id,
                    circuit_breaker_state=self.circuit_breaker_state,
                    fallback_score=score_result.score,
                    prompt_hash=score_result.prompt_hash,
                )

            return self._apply_score_result(article, score_result)

    def _apply_score_result(self, article: Article, score_result: LLMScoreResult) -> ArticleScoringOutcome:
        article.raw_score = score_result.score
        if article.priority_level < score_result.score:
            article.priority_level = score_result.score
        article.ironic_review = score_result.comment[:4096]
        article.verdict = build_verdict(score_result.is_marketing, score_result.scoring_method)[:512]
        article.llm_prompt_hash = (
            score_result.prompt_hash if score_result.scoring_method is ScoringMethod.LLM else None
        )

        schema_payload = article_to_schema_dict(article)
        if article.llm_prompt_hash is None:
            schema_payload.pop("llm_prompt_hash", None)
        validate_instance(schema_payload, "articles.json")

        outcome = ArticleScoringOutcome(
            article_id=article.id,
            raw_score=article.raw_score,
            priority_level=article.priority_level,
            verdict=article.verdict,
            ironic_review=article.ironic_review,
            llm_prompt_hash=article.llm_prompt_hash,
            scoring_method=score_result.scoring_method,
            circuit_breaker_state=self.circuit_breaker_state,
        )
        self._logger.info(
            "article_scored",
            stage="llm_score",
            source=article.subscription_id,
            article_id=article.id,
            user_id=article.user_id,
            raw_score=outcome.raw_score,
            priority_level=outcome.priority_level,
            scoring_method=outcome.scoring_method.value,
            circuit_breaker_state=outcome.circuit_breaker_state,
            llm_prompt_hash=outcome.llm_prompt_hash,
        )
        return outcome


def build_deepseek_client(settings: Settings | None = None) -> DeepSeekLLMClient:
    resolved = settings or get_settings()
    return DeepSeekLLMClient(
        api_key=resolved.llm_api_key,
        base_url=resolved.llm_base_url,
        model=resolved.llm_model,
        timeout_seconds=resolved.llm_timeout_seconds,
        max_retries=resolved.llm_max_retries,
        circuit_breaker=CircuitBreaker(
            failure_threshold=resolved.circuit_breaker_failure_threshold,
            cooldown_seconds=resolved.circuit_breaker_cooldown_seconds,
        ),
    )
