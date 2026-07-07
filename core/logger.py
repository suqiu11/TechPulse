"""structlog JSON 日志与 trace_id 全链路追踪。"""

from __future__ import annotations

import logging
import sys
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import structlog
from structlog.contextvars import bind_contextvars, clear_contextvars, unbind_contextvars

_CONFIGURED = False
_BOUND_KEYS = ("trace_id", "stage", "source")


def _ensure_observability_fields(
    _logger: structlog.types.WrappedLogger,
    _method_name: str,
    event_dict: dict[str, Any],
) -> dict[str, Any]:
    event_dict.setdefault("trace_id", "unset")
    event_dict.setdefault("stage", "unset")
    event_dict.setdefault("source", "unset")
    return event_dict


def configure_logging(log_level: str = "INFO") -> None:
    global _CONFIGURED
    if _CONFIGURED:
        return

    level = getattr(logging, log_level.upper(), logging.INFO)
    logging.basicConfig(format="%(message)s", stream=sys.stdout, level=level)

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _ensure_observability_fields,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(ensure_ascii=False),
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    _CONFIGURED = True


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    if not _CONFIGURED:
        configure_logging()
    return structlog.get_logger(name)


@contextmanager
def trace_span(stage: str, source: str, *, trace_id: str | None = None) -> Iterator[str]:
    """同步上下文：注入 trace_id、阶段、来源，并在退出时记录耗时（约束 20）。"""
    resolved_trace_id = trace_id or uuid.uuid4().hex
    bind_contextvars(trace_id=resolved_trace_id, stage=stage, source=source)
    logger = get_logger("techpulse.trace")
    started_at = time.perf_counter()
    logger.info("span_start")
    try:
        yield resolved_trace_id
    except Exception:
        duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
        logger.exception("span_error", duration_ms=duration_ms)
        raise
    else:
        duration_ms = round((time.perf_counter() - started_at) * 1000, 2)
        logger.info("span_complete", duration_ms=duration_ms)
    finally:
        unbind_contextvars(*_BOUND_KEYS)


@asynccontextmanager
async def async_trace_span(
    stage: str, source: str, *, trace_id: str | None = None
) -> AsyncIterator[str]:
    """异步上下文：与 trace_span 等价，适用于 async/await 调用链。"""
    with trace_span(stage=stage, source=source, trace_id=trace_id) as resolved_trace_id:
        yield resolved_trace_id


def clear_trace_context() -> None:
    clear_contextvars()
