"""SQLAlchemy 2.0 异步 ORM 模型，字段与 JSON Schema 契约一致。"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.types import JSON


class Base(DeclarativeBase):
    pass


class Source(Base):
    __tablename__ = "sources"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    name: Mapped[str] = mapped_column(String(256), nullable=False)
    url: Mapped[str] = mapped_column(String(2048), nullable=False)
    type: Mapped[str] = mapped_column(String(32), nullable=False)
    fetch_interval_minutes: Mapped[int] = mapped_column(Integer, nullable=False)
    is_official: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_blocked: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class Article(Base):
    __tablename__ = "articles"
    __table_args__ = (
        Index("ix_articles_user_id_is_active", "user_id", "is_active"),
        Index("ix_articles_user_id_subscription_id", "user_id", "subscription_id"),
        Index("ix_articles_user_id_url_hash", "user_id", "url_hash"),
        Index("ix_articles_user_id_fingerprint", "user_id", "fingerprint"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    subscription_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("sources.id"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(1024), nullable=False)
    url: Mapped[str] = mapped_column(String(2048), nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False, default="")
    fingerprint: Mapped[str] = mapped_column(String(128), nullable=False)
    url_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    raw_score: Mapped[int] = mapped_column(Integer, nullable=False)
    priority_level: Mapped[int] = mapped_column(Integer, nullable=False)
    verdict: Mapped[str] = mapped_column(String(512), nullable=False, default="")
    ironic_review: Mapped[str] = mapped_column(Text, nullable=False, default="")
    llm_prompt_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    title_zh: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    summary_zh: Mapped[str | None] = mapped_column(Text, nullable=True)
    project_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class UserConfig(Base):
    __tablename__ = "user_configs"

    user_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    score_threshold: Mapped[int] = mapped_column(Integer, nullable=False, default=3)
    hardcore_keywords: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    muted_sources: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)
    muted_keywords: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list)


class UserFeedback(Base):
    __tablename__ = "user_feedbacks"
    __table_args__ = (
        UniqueConstraint("user_id", "article_id", name="uq_user_feedbacks_user_article"),
        Index("ix_user_feedbacks_user_id", "user_id"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(128), nullable=False)
    article_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("articles.id"), nullable=False
    )
    feedback_type: Mapped[str] = mapped_column(String(32), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class ArticleMerge(Base):
    __tablename__ = "article_merges"
    __table_args__ = (
        UniqueConstraint(
            "parent_article_id",
            "merged_article_id",
            name="uq_article_merges_pair",
        ),
    )

    parent_article_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("articles.id"), primary_key=True
    )
    merged_article_id: Mapped[str] = mapped_column(
        String(128), ForeignKey("articles.id"), primary_key=True
    )


class DeadLetter(Base):
    __tablename__ = "dead_letters"
    __table_args__ = (Index("ix_dead_letters_user_id", "user_id"),)

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    user_id: Mapped[str] = mapped_column(String(128), nullable=False)
    article_id: Mapped[str] = mapped_column(String(128), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(256), nullable=False, unique=True)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, nullable=False)
    error_type: Mapped[str] = mapped_column(String(128), nullable=False)
    error_message: Mapped[str] = mapped_column(String(2048), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
