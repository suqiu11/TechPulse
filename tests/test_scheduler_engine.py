"""调度器 tick 行为测试。"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from core.models import Base, Source
from pipeline.scraper import SourceManager, SourceRecord, SourceType
from scheduler.engine import Scheduler


def _source_record(source_id: str = "test-source") -> SourceRecord:
    return SourceRecord.from_schema_dict(
        {
            "id": source_id,
            "name": "Test Source",
            "url": "https://example.com/feed.xml",
            "type": SourceType.RSS.value,
            "fetch_interval_minutes": 30,
            "is_official": False,
            "is_blocked": False,
        }
    )


@pytest.fixture
async def scheduler_session_factory(tmp_path, monkeypatch):
    monkeypatch.setattr("core.config.load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("TECHPULSE_CURRENT_USER_ID", "user-a")
    monkeypatch.setenv("SECRET_KEY", "secret")
    db_path = tmp_path / "scheduler.db"
    monkeypatch.setenv("TECHPULSE_SQLITE_PATH", str(db_path))

    from core.config import ConfigManager

    settings = ConfigManager().reload()

    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path.as_posix()}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with factory() as session:
        session.add(
            Source(
                id="test-source",
                name="Test Source",
                url="https://example.com/feed.xml",
                type="rss",
                fetch_interval_minutes=30,
                is_official=False,
                is_blocked=False,
            )
        )
        await session.commit()

    class DummyManager(SourceManager):
        def load_active(self):
            return [_source_record()]

    callback = AsyncMock()
    scheduler = Scheduler(
        session_factory=factory,
        on_due_sources=callback,
        source_manager=DummyManager(),
        settings_provider=lambda: settings,
        tick_seconds=300,
    )

    yield scheduler, callback, settings
    await engine.dispose()


@pytest.mark.asyncio
async def test_scheduler_tick_invokes_pipeline_for_due_source(scheduler_session_factory) -> None:
    scheduler, callback, settings = scheduler_session_factory
    await scheduler._ensure_schedules_initialized()
    await scheduler._tick(settings)
    callback.assert_awaited_once()
    called_sources = callback.await_args.args[0]
    assert len(called_sources) == 1
    assert called_sources[0].id == "test-source"
