"""种子源与用户配置同步到数据库。"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from core.models import Source, UserConfig
from core.schema_validator import validate_instance
from pipeline.scraper import SourceManager, SourceRecord


def source_record_to_orm_dict(record: SourceRecord) -> dict[str, object]:
    payload = record.to_schema_dict()
    validate_instance(payload, "sources.json")
    return payload


async def sync_sources_from_yaml(
    session: AsyncSession,
    *,
    manager: SourceManager | None = None,
) -> int:
    source_manager = manager or SourceManager()
    records = source_manager.load_all()
    synced = 0
    for record in records:
        payload = source_record_to_orm_dict(record)
        existing = await session.get(Source, record.id)
        if existing is None:
            session.add(
                Source(
                    id=payload["id"],
                    name=payload["name"],
                    url=payload["url"],
                    type=payload["type"],
                    fetch_interval_minutes=payload["fetch_interval_minutes"],
                    is_official=payload["is_official"],
                    is_blocked=payload["is_blocked"],
                )
            )
        else:
            existing.name = payload["name"]
            existing.url = payload["url"]
            existing.type = payload["type"]
            existing.fetch_interval_minutes = payload["fetch_interval_minutes"]
            existing.is_official = payload["is_official"]
            if not existing.is_blocked:
                existing.is_blocked = payload["is_blocked"]
        synced += 1
    await session.flush()
    return synced


async def ensure_user_config(
    session: AsyncSession,
    *,
    user_id: str,
    score_threshold: int = 3,
) -> UserConfig:
    existing = await session.scalar(select(UserConfig).where(UserConfig.user_id == user_id))
    if existing is not None:
        validate_instance(
            {
                "user_id": existing.user_id,
                "score_threshold": existing.score_threshold,
                "hardcore_keywords": existing.hardcore_keywords,
                "muted_sources": existing.muted_sources,
                "muted_keywords": existing.muted_keywords,
            },
            "user_configs.json",
        )
        return existing

    config = UserConfig(
        user_id=user_id,
        score_threshold=score_threshold,
        hardcore_keywords=["Claude Code", "OpenClaw", "MCP"],
        muted_sources=[],
        muted_keywords=[],
    )
    validate_instance(
        {
            "user_id": config.user_id,
            "score_threshold": config.score_threshold,
            "hardcore_keywords": config.hardcore_keywords,
            "muted_sources": config.muted_sources,
            "muted_keywords": config.muted_keywords,
        },
        "user_configs.json",
    )
    session.add(config)
    await session.flush()
    return config
