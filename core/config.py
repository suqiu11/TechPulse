"""环境变量与 .env 配置加载，支持热重载与用户关键词注入防护。"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Self

from dotenv import load_dotenv

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_ENV_FILE = _PROJECT_ROOT / ".env"
_DEFAULT_SQLITE_PATH = _PROJECT_ROOT / "data" / "techpulse.db"

_KEYWORD_MAX_LENGTH = 128
_KEYWORD_ALLOWED_PATTERN = re.compile(
    r"^[\w\s\-\.\+\#\@\/\(\)\[\]\u4e00-\u9fff\u3400-\u4dbf\uf900-\ufaff]+$",
    re.UNICODE,
)
_INJECTION_PATTERNS = (
    re.compile(r"(--|/\*|\*/|;\s*$)", re.IGNORECASE),
    re.compile(
        r"\b(DROP|DELETE|INSERT|UPDATE|SELECT|UNION|ALTER|EXEC|EXECUTE)\b",
        re.IGNORECASE,
    ),
    re.compile(r"[<>'\"\\`]", re.UNICODE),
    re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", re.UNICODE),
)


class DatabaseBackend(StrEnum):
    SQLITE = "sqlite"
    POSTGRESQL = "postgresql"


@dataclass(frozen=True, slots=True)
class DatabaseSettings:
    backend: DatabaseBackend
    pool_size: int
    sqlite_path: Path
    postgres_host: str
    postgres_port: int
    postgres_user: str
    postgres_password: str
    postgres_database: str

    def build_async_url(self) -> str:
        if self.backend is DatabaseBackend.SQLITE:
            return f"sqlite+aiosqlite:///{self.sqlite_path.as_posix()}"
        password_segment = f":{self.postgres_password}" if self.postgres_password else ""
        return (
            f"postgresql+asyncpg://{self.postgres_user}{password_segment}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_database}"
        )


@dataclass(frozen=True, slots=True)
class Settings:
    current_user_id: str
    secret_key: str
    log_level: str
    database: DatabaseSettings
    fetch_concurrency_limit: int
    llm_timeout_seconds: float
    push_rate_limit_per_minute: int
    simhash_hamming_threshold: int
    llm_api_key: str
    llm_base_url: str
    llm_model: str
    llm_max_retries: int
    circuit_breaker_failure_threshold: int
    circuit_breaker_cooldown_seconds: int
    smtp_host: str
    smtp_port: int
    smtp_user: str
    smtp_pass: str
    feedback_gate_base_url: str
    scheduler_tick_seconds: int
    scheduler_alpha: float
    scheduler_beta: float
    scheduler_gamma: float
    scheduler_base_interval_minutes: int
    env_file: Path

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> Self:
        resolved_env_file = env_file or _DEFAULT_ENV_FILE
        load_dotenv(resolved_env_file, override=True)

        backend_raw = os.getenv("TECHPULSE_DATABASE_BACKEND", DatabaseBackend.SQLITE.value)
        try:
            backend = DatabaseBackend(backend_raw.lower())
        except ValueError as exc:
            raise ValueError(
                f"无效的 TECHPULSE_DATABASE_BACKEND: {backend_raw!r}，"
                f"允许值: {', '.join(b.value for b in DatabaseBackend)}"
            ) from exc

        sqlite_path_raw = os.getenv("TECHPULSE_SQLITE_PATH", str(_DEFAULT_SQLITE_PATH))
        sqlite_path = Path(sqlite_path_raw)
        if not sqlite_path.is_absolute():
            sqlite_path = _PROJECT_ROOT / sqlite_path

        current_user_id = os.getenv("TECHPULSE_CURRENT_USER_ID", "").strip()
        if not current_user_id:
            raise ValueError(
                "必须设置环境变量 TECHPULSE_CURRENT_USER_ID；"
                "阶段 1 单用户模式下从 .env 注入，禁止在代码中硬编码 user_id"
            )

        secret_key = os.getenv("SECRET_KEY", "").strip()
        if not secret_key:
            raise ValueError("必须设置环境变量 SECRET_KEY 用于反馈令牌签名")

        return cls(
            current_user_id=current_user_id,
            secret_key=secret_key,
            log_level=os.getenv("TECHPULSE_LOG_LEVEL", "INFO").upper(),
            database=DatabaseSettings(
                backend=backend,
                pool_size=_read_int("TECHPULSE_DATABASE_POOL_SIZE", 5, minimum=1, maximum=32),
                sqlite_path=sqlite_path,
                postgres_host=os.getenv("TECHPULSE_POSTGRES_HOST", "localhost"),
                postgres_port=_read_int("TECHPULSE_POSTGRES_PORT", 5432, minimum=1, maximum=65535),
                postgres_user=os.getenv("TECHPULSE_POSTGRES_USER", "techpulse"),
                postgres_password=os.getenv("TECHPULSE_POSTGRES_PASSWORD", ""),
                postgres_database=os.getenv("TECHPULSE_POSTGRES_DATABASE", "techpulse"),
            ),
            fetch_concurrency_limit=_read_int(
                "TECHPULSE_FETCH_CONCURRENCY_LIMIT", 5, minimum=1, maximum=32
            ),
            llm_timeout_seconds=_read_float(
                "TECHPULSE_LLM_TIMEOUT_SECONDS", 30.0, minimum=1.0, maximum=300.0
            ),
            push_rate_limit_per_minute=_read_int(
                "TECHPULSE_PUSH_RATE_LIMIT_PER_MINUTE", 5, minimum=1, maximum=60
            ),
            simhash_hamming_threshold=_read_int(
                "TECHPULSE_SIMHASH_HAMMING_THRESHOLD", 3, minimum=0, maximum=64
            ),
            llm_api_key=os.getenv("TECHPULSE_LLM_API_KEY", "").strip(),
            llm_base_url=os.getenv("TECHPULSE_LLM_BASE_URL", "https://api.deepseek.com").strip(),
            llm_model=os.getenv("TECHPULSE_LLM_MODEL", "deepseek-v4-pro").strip(),
            llm_max_retries=_read_int("TECHPULSE_LLM_MAX_RETRIES", 1, minimum=0, maximum=5),
            circuit_breaker_failure_threshold=_read_int(
                "TECHPULSE_CIRCUIT_BREAKER_FAILURE_THRESHOLD", 5, minimum=1, maximum=20
            ),
            circuit_breaker_cooldown_seconds=_read_int(
                "TECHPULSE_CIRCUIT_BREAKER_COOLDOWN_SECONDS", 300, minimum=30, maximum=3600
            ),
            smtp_host=os.getenv("TECHPULSE_SMTP_HOST", "smtp.qq.com").strip(),
            smtp_port=_read_int("TECHPULSE_SMTP_PORT", 587, minimum=1, maximum=65535),
            smtp_user=os.getenv("SMTP_USER", "").strip(),
            smtp_pass=os.getenv("SMTP_PASS", "").strip(),
            feedback_gate_base_url=os.getenv(
                "TECHPULSE_FEEDBACK_GATE_BASE_URL", "http://localhost:8000"
            ).strip().rstrip("/"),
            scheduler_tick_seconds=_read_int(
                "TECHPULSE_SCHEDULER_TICK_SECONDS", 300, minimum=60, maximum=3600
            ),
            scheduler_alpha=_read_float("TECHPULSE_SCHEDULER_ALPHA", 0.5, minimum=0.0, maximum=5.0),
            scheduler_beta=_read_float("TECHPULSE_SCHEDULER_BETA", 0.3, minimum=0.0, maximum=5.0),
            scheduler_gamma=_read_float("TECHPULSE_SCHEDULER_GAMMA", 0.2, minimum=0.0, maximum=5.0),
            scheduler_base_interval_minutes=_read_int(
                "TECHPULSE_SCHEDULER_BASE_INTERVAL_MINUTES", 30, minimum=10, maximum=1440
            ),
            env_file=resolved_env_file,
        )

    @property
    def database_url(self) -> str:
        return self.database.build_async_url()


class ConfigManager:
    """配置管理器：首次访问时加载，reload() 支持热重载（约束 22）。"""

    __slots__ = ("_env_file", "_settings")

    def __init__(self, env_file: Path | None = None) -> None:
        self._env_file = env_file
        self._settings: Settings | None = None

    def get(self) -> Settings:
        if self._settings is None:
            self._settings = Settings.from_env(self._env_file)
        return self._settings

    def reload(self) -> Settings:
        self._settings = Settings.from_env(self._env_file)
        return self._settings


_config_manager = ConfigManager()


def get_settings() -> Settings:
    return _config_manager.get()


def reload_settings() -> Settings:
    return _config_manager.reload()


def sanitize_keyword(keyword: str) -> str:
    """清洗单个用户关键词，拒绝控制字符与常见注入片段（约束 19）。"""
    normalized = keyword.strip()
    if not normalized:
        raise ValueError("关键词不能为空")
    if len(normalized) > _KEYWORD_MAX_LENGTH:
        raise ValueError(f"关键词长度不能超过 {_KEYWORD_MAX_LENGTH} 字符")
    for pattern in _INJECTION_PATTERNS:
        if pattern.search(normalized):
            raise ValueError(f"关键词包含非法字符或注入片段: {keyword!r}")
    if not _KEYWORD_ALLOWED_PATTERN.fullmatch(normalized):
        raise ValueError(f"关键词包含不允许的字符: {keyword!r}")
    return normalized


def sanitize_keywords(keywords: list[str]) -> list[str]:
    """批量清洗关键词列表，去重并保持顺序。"""
    seen: set[str] = set()
    cleaned: list[str] = []
    for raw in keywords:
        item = sanitize_keyword(raw)
        key = item.casefold()
        if key not in seen:
            seen.add(key)
            cleaned.append(item)
    return cleaned


def _read_int(name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是整数，当前值: {raw!r}") from exc
    if value < minimum or value > maximum:
        raise ValueError(f"环境变量 {name} 必须在 {minimum}–{maximum} 之间，当前值: {value}")
    return value


def _read_float(name: str, default: float, *, minimum: float, maximum: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"环境变量 {name} 必须是浮点数，当前值: {raw!r}") from exc
    if value < minimum or value > maximum:
        raise ValueError(f"环境变量 {name} 必须在 {minimum}–{maximum} 之间，当前值: {value}")
    return value
