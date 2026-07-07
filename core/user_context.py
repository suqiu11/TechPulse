"""异步安全的当前用户上下文，禁止硬编码 user_id（约束 36）。"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar, Token

_current_user_id: ContextVar[str | None] = ContextVar("current_user_id", default=None)


def get_current_user_id() -> str | None:
    return _current_user_id.get()


def require_user_id() -> str:
    user_id = _current_user_id.get()
    if user_id is None or not user_id.strip():
        raise RuntimeError(
            "current_user_id 未注入上下文；请通过 user_context() 或配置 TECHPULSE_CURRENT_USER_ID 设置"
        )
    return user_id


def _set_user_id(user_id: str) -> Token[str | None]:
    return _current_user_id.set(user_id)


def _reset_user_id(token: Token[str | None]) -> None:
    _current_user_id.reset(token)


@contextmanager
def user_context(user_id: str) -> Iterator[str]:
    if not user_id or not user_id.strip():
        raise ValueError("user_id 不能为空")
    token = _set_user_id(user_id.strip())
    try:
        yield user_id.strip()
    finally:
        _reset_user_id(token)


@asynccontextmanager
async def async_user_context(user_id: str) -> AsyncIterator[str]:
    with user_context(user_id) as scoped_user_id:
        yield scoped_user_id
