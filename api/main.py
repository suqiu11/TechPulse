"""TechPulse API 服务入口。"""

from __future__ import annotations

import uvicorn

from core.config import get_settings


def run() -> None:
    settings = get_settings()
    uvicorn.run(
        "api.app:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        workers=1,
    )


if __name__ == "__main__":
    run()
