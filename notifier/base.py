"""通知器抽象接口。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

from core.schema_validator import validate_instance


@dataclass(frozen=True, slots=True)
class NotificationPayload:
    user_id: str
    article_id: str
    title: str
    url: str
    ironic_review: str
    feedback_gate_url: str
    idempotency_key: str
    is_hardcore: bool = False
    project_summary: str | None = None
    title_zh: str | None = None
    summary_zh: str | None = None
    original_title: str | None = None
    original_summary: str | None = None

    def to_schema_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "user_id": self.user_id,
            "article_id": self.article_id,
            "title": self.title,
            "url": self.url,
            "ironic_review": self.ironic_review,
            "feedback_gate_url": self.feedback_gate_url,
            "idempotency_key": self.idempotency_key,
        }
        if self.is_hardcore:
            payload["is_hardcore"] = True
        if self.project_summary:
            payload["project_summary"] = self.project_summary
        if self.title_zh:
            payload["title_zh"] = self.title_zh
        if self.summary_zh:
            payload["summary_zh"] = self.summary_zh
        if self.original_title:
            payload["original_title"] = self.original_title
        if self.original_summary:
            payload["original_summary"] = self.original_summary
        return payload

    @classmethod
    def from_schema_dict(cls, payload: dict[str, object]) -> NotificationPayload:
        validated = validate_instance(payload, "notification_payload.json")
        return cls(
            user_id=validated["user_id"],
            article_id=validated["article_id"],
            title=validated["title"],
            url=validated["url"],
            ironic_review=validated["ironic_review"],
            feedback_gate_url=validated["feedback_gate_url"],
            idempotency_key=validated["idempotency_key"],
            is_hardcore=bool(validated.get("is_hardcore", False)),
            project_summary=validated.get("project_summary"),
            title_zh=validated.get("title_zh"),
            summary_zh=validated.get("summary_zh"),
            original_title=validated.get("original_title"),
            original_summary=validated.get("original_summary"),
        )


class Notifier(ABC):
    """通知渠道抽象扩展点（约束 35）。"""

    @abstractmethod
    async def send(self, payload: NotificationPayload) -> None:
        raise NotImplementedError

    @abstractmethod
    async def aclose(self) -> None:
        raise NotImplementedError

    async def __aenter__(self) -> Notifier:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.aclose()
