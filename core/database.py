"""异步数据库引擎与会话工厂，SQLite WAL 模式与 PostgreSQL 切换预留。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TypeVar

from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.sql.selectable import Select

from core.config import DatabaseBackend, Settings, get_settings
from core.models import Base
from core.user_context import require_user_id

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None

ModelT = TypeVar("ModelT", bound=DeclarativeBase)


def _apply_sqlite_wal(dbapi_connection, _connection_record) -> None:
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA journal_mode=WAL;")
    cursor.close()


def create_async_engine_from_settings(settings: Settings | None = None) -> AsyncEngine:
    resolved = settings or get_settings()
    db = resolved.database
    connect_args: dict[str, object] = {}

    if db.backend is DatabaseBackend.SQLITE:
        db.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        connect_args["check_same_thread"] = False

    engine = create_async_engine(
        db.build_async_url(),
        pool_size=db.pool_size,
        max_overflow=0,
        pool_pre_ping=True,
        connect_args=connect_args,
    )

    if db.backend is DatabaseBackend.SQLITE:
        event.listen(engine.sync_engine, "connect", _apply_sqlite_wal)

    return engine


def get_async_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        _engine = create_async_engine_from_settings()
    return _engine


def create_session_factory(engine: AsyncEngine | None = None) -> async_sessionmaker[AsyncSession]:
    resolved_engine = engine or get_async_engine()
    return async_sessionmaker(resolved_engine, expire_on_commit=False, class_=AsyncSession)


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        _session_factory = create_session_factory()
    return _session_factory


async def init_database(settings: Settings | None = None) -> None:
    """创建引擎并在 SQLite 下初始化表结构（生产环境应使用 Alembic 迁移）。"""
    global _engine, _session_factory
    resolved = settings or get_settings()
    _engine = create_async_engine_from_settings(resolved)
    _session_factory = create_session_factory(_engine)
    if resolved.database.backend is DatabaseBackend.SQLITE:
        async with _engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)


async def close_engine() -> None:
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None


@asynccontextmanager
async def get_session() -> AsyncIterator[AsyncSession]:
    factory = get_session_factory()
    session = factory()
    try:
        yield session
        await session.commit()
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


def user_scoped_select(model: type[ModelT], user_id: str | None = None) -> Select[tuple[ModelT]]:
    """构建强制带 user_id 过滤的 SELECT，所有用户数据查询必须通过此入口（约束 26、36）。"""
    if not hasattr(model, "user_id"):
        raise TypeError(f"{model.__name__} 不含 user_id 字段，无法构建用户隔离查询")
    scoped_user_id = user_id or require_user_id()
    return select(model).where(model.user_id == scoped_user_id)
