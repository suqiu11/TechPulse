"""TechPulse 单进程主入口：Web API + 自适应调度 + 全链路管道。"""

from __future__ import annotations

import asyncio
import sys

import uvicorn

from api.app import create_app
from core.bootstrap import cold_start_initialize
from core.config import get_settings, reload_settings
from core.database import close_engine, get_session_factory, init_database
from core.logger import configure_logging, get_logger
from pipeline.runner import PipelineRunner
from pipeline.scraper import SourceManager
from pipeline.source_registry import ensure_user_config, sync_sources_from_yaml
from scheduler.engine import Scheduler

logger = get_logger("main")


async def bootstrap_application() -> tuple[PipelineRunner, Scheduler]:
    cold_start_initialize()
    settings = reload_settings()
    configure_logging(settings.log_level)
    await init_database(settings)

    session_factory = get_session_factory()
    async with session_factory() as session:
        synced = await sync_sources_from_yaml(session, manager=SourceManager())
        await ensure_user_config(session, user_id=settings.current_user_id)
        await session.commit()
        logger.info(
            "bootstrap_complete",
            stage="bootstrap",
            source="main",
            synced_sources=synced,
            user_id=settings.current_user_id,
        )

    pipeline = PipelineRunner(session_factory=session_factory)

    async def on_due_sources(source_records):
        await pipeline.run_for_sources(source_records)

    scheduler = Scheduler(
        session_factory=session_factory,
        on_due_sources=on_due_sources,
        tick_seconds=settings.scheduler_tick_seconds,
        settings_provider=reload_settings,
    )
    return pipeline, scheduler


async def run() -> None:
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    settings = get_settings()
    pipeline, scheduler = await bootstrap_application()

    app = create_app(settings)
    config = uvicorn.Config(
        app=app,
        host="0.0.0.0",
        port=8000,
        workers=1,
        log_level=settings.log_level.lower(),
    )
    server = uvicorn.Server(config)

    await scheduler.start()
    logger.info(
        "techpulse_started",
        stage="bootstrap",
        source="main",
        workers=1,
        scheduler_tick_seconds=settings.scheduler_tick_seconds,
    )

    try:
        async with pipeline:
            await server.serve()
    finally:
        await scheduler.stop_and_wait()
        await close_engine()
        logger.info("techpulse_stopped", stage="bootstrap", source="main")


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
