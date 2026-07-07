"""自适应调度引擎（阶段 1.7）。"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Callable

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from core.config import Settings, get_settings, reload_settings
from core.logger import async_trace_span, get_logger
from core.models import Source
from pipeline.scraper import SourceManager, SourceRecord
from scheduler.metrics import collect_source_metrics
from scheduler.stats import (
    SchedulerTuning,
    compute_adaptive_interval_minutes,
)

DEFAULT_TICK_SECONDS = 300


@dataclass(slots=True)
class SourceRuntimeSchedule:
    source_id: str
    next_fetch_at: datetime
    current_interval_minutes: int


PipelineCallback = Callable[[list[SourceRecord]], Awaitable[None]]


class SchedulerBase(ABC):
    @abstractmethod
    @asynccontextmanager
    async def acquire_lock(self) -> AsyncIterator[bool]:
        raise NotImplementedError


class LocalScheduler(SchedulerBase):
    """单进程本地调度器，acquire_lock 为无操作存根（预留 Redis 扩展）。"""

    __slots__ = (
        "_logger",
        "_on_due_sources",
        "_running",
        "_schedules",
        "_session_factory",
        "_settings_provider",
        "_source_manager",
        "_task",
        "_tick_seconds",
    )

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        on_due_sources: PipelineCallback,
        source_manager: SourceManager | None = None,
        settings_provider: Callable[[], Settings] | None = None,
        tick_seconds: int | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._on_due_sources = on_due_sources
        self._source_manager = source_manager or SourceManager()
        self._settings_provider = settings_provider or get_settings
        self._tick_seconds = tick_seconds or DEFAULT_TICK_SECONDS
        self._schedules: dict[str, SourceRuntimeSchedule] = {}
        self._running = False
        self._task: asyncio.Task[None] | None = None
        self._logger = get_logger("scheduler.engine")

    @asynccontextmanager
    async def acquire_lock(self) -> AsyncIterator[bool]:
        yield True

    def stop(self) -> None:
        self._running = False

    async def stop_and_wait(self) -> None:
        self.stop()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def start(self) -> None:
        if self._task is not None:
            return
        self._running = True
        await self._ensure_schedules_initialized()
        self._task = asyncio.create_task(self._run_loop(), name="techpulse-scheduler")

    async def wait(self) -> None:
        if self._task is not None:
            await self._task

    async def _run_loop(self) -> None:
        self._logger.info(
            "scheduler_started",
            stage="scheduler",
            source="scheduler.engine",
            tick_seconds=self._tick_seconds,
        )
        while self._running:
            settings = reload_settings()
            try:
                async with self.acquire_lock():
                    async with async_trace_span("scheduler_tick", "scheduler.engine"):
                        await self._tick(settings)
            except Exception:
                self._logger.exception(
                    "scheduler_tick_failed",
                    stage="scheduler",
                    source="scheduler.engine",
                )
            await asyncio.sleep(self._tick_seconds)
        self._logger.info("scheduler_stopped", stage="scheduler", source="scheduler.engine")

    async def _ensure_schedules_initialized(self) -> None:
        if self._schedules:
            return
        now = datetime.now(tz=UTC)
        async with self._session_factory() as session:
            db_sources = (
                await session.execute(
                    select(Source).where(Source.is_blocked.is_(False)).order_by(Source.id)
                )
            ).scalars().all()
            for source in db_sources:
                self._schedules[source.id] = SourceRuntimeSchedule(
                    source_id=source.id,
                    next_fetch_at=now,
                    current_interval_minutes=source.fetch_interval_minutes,
                )

    async def _tick(self, settings: Settings) -> None:
        await self._ensure_schedules_initialized()
        now = datetime.now(tz=UTC)
        yaml_sources = {
            item.id: item for item in self._source_manager.load_active()
        }
        due_records: list[SourceRecord] = []

        for source_id, schedule in list(self._schedules.items()):
            record = yaml_sources.get(source_id)
            if record is None:
                continue
            if now < schedule.next_fetch_at:
                continue
            due_records.append(record)

        if due_records:
            await self._on_due_sources(due_records)

        tuning = SchedulerTuning(
            alpha=settings.scheduler_alpha,
            beta=settings.scheduler_beta,
            gamma=settings.scheduler_gamma,
            base_interval_minutes=settings.scheduler_base_interval_minutes,
        )

        async with self._session_factory() as session:
            for record in due_records:
                source = await session.get(Source, record.id)
                if source is None or source.is_blocked:
                    continue
                metrics = await collect_source_metrics(
                    session,
                    user_id=settings.current_user_id,
                    source=source,
                )
                new_interval = compute_adaptive_interval_minutes(
                    metrics=metrics,
                    tuning=tuning,
                )
                schedule = self._schedules[record.id]
                schedule.current_interval_minutes = new_interval
                schedule.next_fetch_at = now + timedelta(minutes=new_interval)
                await session.execute(
                    update(Source)
                    .where(Source.id == source.id)
                    .values(fetch_interval_minutes=new_interval)
                )
                self._logger.info(
                    "scheduler_interval_updated",
                    stage="scheduler",
                    source=record.id,
                    user_id=settings.current_user_id,
                    avg_score=round(metrics.avg_score, 3),
                    engagement_rate=round(metrics.engagement_rate, 3),
                    noise_rate=round(metrics.noise_rate, 3),
                    sample_size=metrics.sample_size,
                    feedback_count=metrics.feedback_count,
                    used_cold_start_prior=metrics.used_cold_start_prior,
                    new_interval_minutes=new_interval,
                    next_fetch_at=schedule.next_fetch_at.isoformat(),
                )
            await session.commit()

        self._logger.info(
            "scheduler_tick_complete",
            stage="scheduler",
            source="scheduler.engine",
            due_source_count=len(due_records),
            tracked_source_count=len(self._schedules),
        )


Scheduler = LocalScheduler
