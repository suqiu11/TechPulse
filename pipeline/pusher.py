"""推送编排：过滤、限流、通知与死信队列。"""

from __future__ import annotations

import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import Settings, get_settings
from core.feedback_token import build_feedback_gate_url
from core.logger import async_trace_span, get_logger
from core.models import Article, DeadLetter, UserConfig
from core.schema_validator import validate_instance
from notifier.base import NotificationPayload, Notifier
from pipeline.push_filter import (
    PushFilterDecision,
    PushFilterReason,
    filter_pushable_articles,
    load_push_user_config,
)

PUSH_RATE_WINDOW_SECONDS = 60


class PushOutcomeStatus(StrEnum):
    SENT = "sent"
    FILTERED = "filtered"
    RATE_LIMITED = "rate_limited"
    DEAD_LETTER = "dead_letter"


@dataclass(slots=True)
class PushAttemptResult:
    article_id: str
    status: PushOutcomeStatus
    reason: str | None = None


@dataclass(slots=True)
class PushBatchResult:
    sent_count: int = 0
    filtered_count: int = 0
    rate_limited_count: int = 0
    dead_letter_count: int = 0
    outcomes: list[PushAttemptResult] = field(default_factory=list)


class PushRateLimiter:
    """单用户每分钟推送上限（约束 18）。"""

    __slots__ = ("_history", "_max_per_minute", "_window_seconds")

    def __init__(
        self,
        *,
        max_per_minute: int = 5,
        window_seconds: int = PUSH_RATE_WINDOW_SECONDS,
    ) -> None:
        self._max_per_minute = max_per_minute
        self._window_seconds = window_seconds
        self._history: dict[str, deque[float]] = defaultdict(deque)

    def try_acquire(self, user_id: str) -> bool:
        now = time.monotonic()
        history = self._history[user_id]
        while history and now - history[0] > self._window_seconds:
            history.popleft()
        if len(history) >= self._max_per_minute:
            return False
        history.append(now)
        return True


def build_idempotency_key(user_id: str, article_id: str) -> str:
    return f"{user_id}:{article_id}"


def build_notification_payload(
    article: Article,
    *,
    secret_key: str,
    feedback_gate_base_url: str,
    is_hardcore: bool = False,
) -> NotificationPayload:
    if not article.is_active:
        raise ValueError("不能为失效文章构建推送载荷")
    feedback_gate_url = build_feedback_gate_url(
        base_url=feedback_gate_base_url,
        secret_key=secret_key,
        user_id=article.user_id,
        article_id=article.id,
    )
    display_title = article.title_zh or article.title
    payload = NotificationPayload(
        user_id=article.user_id,
        article_id=article.id,
        title=display_title,
        url=article.url,
        ironic_review=article.ironic_review,
        feedback_gate_url=feedback_gate_url,
        idempotency_key=build_idempotency_key(article.user_id, article.id),
        is_hardcore=is_hardcore,
        project_summary=article.project_summary,
        title_zh=article.title_zh,
        summary_zh=article.summary_zh,
        original_title=article.title if article.title_zh else None,
        original_summary=article.summary if article.summary_zh else None,
    )
    NotificationPayload.from_schema_dict(payload.to_schema_dict())
    return payload


def dead_letter_to_schema_dict(record: DeadLetter) -> dict[str, Any]:
    created_at = record.created_at
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    return {
        "id": record.id,
        "user_id": record.user_id,
        "article_id": record.article_id,
        "idempotency_key": record.idempotency_key,
        "channel": record.channel,
        "payload": record.payload,
        "error_type": record.error_type,
        "error_message": record.error_message,
        "created_at": created_at.isoformat().replace("+00:00", "Z"),
    }


async def enqueue_dead_letter(
    session: AsyncSession,
    *,
    payload: NotificationPayload,
    channel: str,
    error: Exception,
) -> DeadLetter:
    record = DeadLetter(
        id=uuid.uuid4().hex,
        user_id=payload.user_id,
        article_id=payload.article_id,
        idempotency_key=payload.idempotency_key,
        channel=channel,
        payload=payload.to_schema_dict(),
        error_type=type(error).__name__,
        error_message=str(error)[:2048],
        created_at=datetime.now(tz=UTC),
    )
    validate_instance(dead_letter_to_schema_dict(record), "dead_letters.json")
    session.add(record)
    await session.flush()
    return record


class PushService:
    """推送拦截、限流、通知与死信队列编排。"""

    __slots__ = ("_logger", "_notifier_channel", "_rate_limiter", "_settings")

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        rate_limiter: PushRateLimiter | None = None,
        notifier_channel: str = "email",
    ) -> None:
        self._settings = settings or get_settings()
        self._rate_limiter = rate_limiter or PushRateLimiter(
            max_per_minute=self._settings.push_rate_limit_per_minute
        )
        self._notifier_channel = notifier_channel
        self._logger = get_logger("pipeline.pusher")

    async def push_articles(
        self,
        session: AsyncSession,
        articles: list[Article],
        user_config: UserConfig,
        notifier: Notifier,
        *,
        hardcore_article_ids: set[str] | None = None,
    ) -> PushBatchResult:
        if user_config.user_id != self._settings.current_user_id:
            raise ValueError("user_config.user_id 与当前配置用户不一致")

        config = load_push_user_config(user_config)
        result = PushBatchResult()
        hardcore_ids = hardcore_article_ids or set()

        async with async_trace_span("push", "pipeline.pusher"):
            pushable, rejected = filter_pushable_articles(articles, config)
            result.filtered_count = len(rejected)
            for article, decision in rejected:
                result.outcomes.append(
                    PushAttemptResult(
                        article_id=article.id,
                        status=PushOutcomeStatus.FILTERED,
                        reason=decision.reason.value,
                    )
                )

            for article in pushable:
                if not self._rate_limiter.try_acquire(config.user_id):
                    result.rate_limited_count += 1
                    result.outcomes.append(
                        PushAttemptResult(
                            article_id=article.id,
                            status=PushOutcomeStatus.RATE_LIMITED,
                            reason="rate_limited",
                        )
                    )
                    self._logger.warning(
                        "push_rate_limited",
                        stage="push",
                        source=article.subscription_id,
                        article_id=article.id,
                        user_id=config.user_id,
                        limit_per_minute=self._settings.push_rate_limit_per_minute,
                    )
                    continue

                payload = build_notification_payload(
                    article,
                    secret_key=self._settings.secret_key,
                    feedback_gate_base_url=self._settings.feedback_gate_base_url,
                    is_hardcore=article.id in hardcore_ids,
                )
                try:
                    await notifier.send(payload)
                    result.sent_count += 1
                    result.outcomes.append(
                        PushAttemptResult(
                            article_id=article.id,
                            status=PushOutcomeStatus.SENT,
                        )
                    )
                except Exception as exc:
                    await enqueue_dead_letter(
                        session,
                        payload=payload,
                        channel=self._notifier_channel,
                        error=exc,
                    )
                    result.dead_letter_count += 1
                    result.outcomes.append(
                        PushAttemptResult(
                            article_id=article.id,
                            status=PushOutcomeStatus.DEAD_LETTER,
                            reason=type(exc).__name__,
                        )
                    )
                    self._logger.error(
                        "push_dead_letter",
                        stage="push",
                        source=article.subscription_id,
                        article_id=article.id,
                        user_id=config.user_id,
                        idempotency_key=payload.idempotency_key,
                        error_type=type(exc).__name__,
                        error_message=str(exc),
                    )

            self._logger.info(
                "push_batch_complete",
                stage="push",
                source="pipeline.pusher",
                user_id=config.user_id,
                sent_count=result.sent_count,
                filtered_count=result.filtered_count,
                rate_limited_count=result.rate_limited_count,
                dead_letter_count=result.dead_letter_count,
            )

        return result
