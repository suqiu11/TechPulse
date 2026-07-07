"""TechPulse 应用入口与冷启动。"""

from __future__ import annotations

from core.bootstrap import cold_start_initialize

__all__ = ["cold_start_initialize", "initialize_application"]


def initialize_application() -> None:
    """应用冷启动：预加载 jieba 词典、配置日志等同步初始化。"""
    cold_start_initialize()
