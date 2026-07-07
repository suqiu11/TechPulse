"""用户反馈写入与源屏蔽联动（阶段 1.6）。"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from core.feedback_token import verify_feedback_token
from core.logger import get_logger
from core.models import Article, Source, UserFeedback
from core.schema_validator import validate_instance

logger = get_logger("pipeline.feedback_service")

FEEDBACK_ACTION_ALIASES = {
    "block_source": "mute_source",
}

VALID_FEEDBACK_ACTIONS = frozenset({"useful", "useless", "mute_source", "block_source"})


class FeedbackSubmitStatus(StrEnum):
    ACCEPTED = "accepted"
    ALREADY_RECORDED = "already_recorded"


@dataclass(frozen=True, slots=True)
class FeedbackSubmitResult:
    status: FeedbackSubmitStatus
    user_id: str
    article_id: str
    feedback_type: str
    source_blocked: bool = False
    feedback_id: str | None = None

    def to_schema_dict(self) -> dict[str, Any]:
        payload = {
            "status": self.status.value,
            "article_id": self.article_id,
            "user_id": self.user_id,
            "feedback_type": self.feedback_type,
            "source_blocked": self.source_blocked,
        }
        return validate_instance(payload, "feedback_response.json")


def normalize_feedback_action(action: str) -> str:
    normalized = action.strip().lower()
    if normalized not in VALID_FEEDBACK_ACTIONS:
        raise ValueError(f"不支持的 action: {action!r}")
    return FEEDBACK_ACTION_ALIASES.get(normalized, normalized)


def validate_feedback_request(payload: dict[str, Any]) -> dict[str, Any]:
    return validate_instance(payload, "feedback_request.json")


def user_feedback_to_schema_dict(feedback: UserFeedback) -> dict[str, Any]:
    updated_at = feedback.updated_at
    if updated_at.tzinfo is None:
        updated_at = updated_at.replace(tzinfo=UTC)
    return {
        "id": feedback.id,
        "user_id": feedback.user_id,
        "article_id": feedback.article_id,
        "feedback_type": feedback.feedback_type,
        "updated_at": updated_at.isoformat().replace("+00:00", "Z"),
    }


def verify_token_for_request(
    *,
    secret_key: str,
    token: str,
    article_id: str,
) -> dict[str, str]:
    token_payload = verify_feedback_token(secret_key=secret_key, token=token)
    if token_payload["article_id"] != article_id:
        raise ValueError("article_id 与令牌不一致")
    return token_payload


async def fetch_article_title(
    session: AsyncSession,
    *,
    user_id: str,
    article_id: str,
) -> str:
    stmt = select(Article.title).where(
        Article.id == article_id,
        Article.user_id == user_id,
        Article.is_active.is_(True),
    )
    title = await session.scalar(stmt)
    if title is None:
        raise LookupError("文章不存在或已失效")
    return title


async def submit_feedback(
    session: AsyncSession,
    *,
    secret_key: str,
    token: str,
    article_id: str,
    action: str,
) -> FeedbackSubmitResult:
    request_payload = validate_feedback_request(
        {"token": token, "article_id": article_id, "action": action}
    )
    feedback_type = normalize_feedback_action(request_payload["action"])
    token_payload = verify_token_for_request(
        secret_key=secret_key,
        token=request_payload["token"],
        article_id=request_payload["article_id"],
    )
    user_id = token_payload["user_id"]
    resolved_article_id = token_payload["article_id"]

    async with session.begin():
        article = await session.scalar(
            select(Article).where(
                Article.id == resolved_article_id,
                Article.user_id == user_id,
            )
        )
        if article is None:
            raise LookupError("文章不存在")

        existing = await session.scalar(
            select(UserFeedback).where(
                UserFeedback.user_id == user_id,
                UserFeedback.article_id == resolved_article_id,
            )
        )
        if existing is not None and existing.feedback_type == feedback_type:
            logger.info(
                "feedback_already_recorded",
                stage="feedback",
                source=article.subscription_id,
                user_id=user_id,
                article_id=resolved_article_id,
                feedback_type=feedback_type,
            )
            return FeedbackSubmitResult(
                status=FeedbackSubmitStatus.ALREADY_RECORDED,
                user_id=user_id,
                article_id=resolved_article_id,
                feedback_type=feedback_type,
                feedback_id=existing.id,
            )

        now = datetime.now(tz=UTC)
        if existing is None:
            feedback = UserFeedback(
                id=uuid.uuid4().hex,
                user_id=user_id,
                article_id=resolved_article_id,
                feedback_type=feedback_type,
                updated_at=now,
            )
            session.add(feedback)
        else:
            feedback = existing
            feedback.feedback_type = feedback_type
            feedback.updated_at = now

        validate_instance(user_feedback_to_schema_dict(feedback), "user_feedbacks.json")

        source_blocked = False
        if feedback_type == "mute_source":
            await session.execute(
                update(Source)
                .where(Source.id == article.subscription_id)
                .values(is_blocked=True)
            )
            source_blocked = True

    logger.info(
        "feedback_submitted",
        stage="feedback",
        source=article.subscription_id,
        user_id=user_id,
        article_id=resolved_article_id,
        feedback_type=feedback_type,
        source_blocked=source_blocked,
        feedback_id=feedback.id,
    )
    logger.info(
        "feedback_source_quality_update_scheduled",
        stage="feedback",
        source=article.subscription_id,
        user_id=user_id,
        article_id=resolved_article_id,
    )

    return FeedbackSubmitResult(
        status=FeedbackSubmitStatus.ACCEPTED,
        user_id=user_id,
        article_id=resolved_article_id,
        feedback_type=feedback_type,
        source_blocked=source_blocked,
        feedback_id=feedback.id,
    )
