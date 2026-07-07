"""应用冷启动初始化：同步预加载 jieba 词典等资源。"""

from __future__ import annotations

_jieba_initialized = False


def cold_start_initialize() -> None:
    """在同步上下文中完成冷启动，严禁在异步管道运行时首次加载 jieba 词典（约束 37）。"""
    global _jieba_initialized
    if _jieba_initialized:
        return

    import jieba

    jieba.initialize()
    _jieba_initialized = True

    from core.config import get_settings
    from core.logger import configure_logging

    configure_logging(get_settings().log_level)


def is_jieba_initialized() -> bool:
    return _jieba_initialized
