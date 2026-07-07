"""JSON Schema 运行时校验工具。"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_SCHEMAS_DIR = _PROJECT_ROOT / "schemas"


@lru_cache(maxsize=16)
def _load_schema(schema_filename: str) -> dict[str, Any]:
    schema_path = _SCHEMAS_DIR / schema_filename
    if not schema_path.is_file():
        raise FileNotFoundError(f"Schema 文件不存在: {schema_path}")
    return json.loads(schema_path.read_text(encoding="utf-8"))


def validate_instance(instance: dict[str, Any], schema_filename: str) -> dict[str, Any]:
    """校验实例并返回原对象；失败时抛出 ValidationError。"""
    schema = _load_schema(schema_filename)
    Draft202012Validator(schema).validate(instance)
    return instance


def format_validation_error(error: ValidationError) -> str:
    path = ".".join(str(part) for part in error.absolute_path) or "<root>"
    return f"{path}: {error.message}"
