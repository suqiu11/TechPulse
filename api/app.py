"""FastAPI 反馈网关与 API 端点（阶段 1.6）。"""

from __future__ import annotations

import html
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from core.bootstrap import cold_start_initialize
from core.config import Settings, get_settings
from core.database import close_engine, get_session_factory, init_database
from core.feedback_token import verify_feedback_token
from core.logger import configure_logging, get_logger
from pipeline.feedback_service import fetch_article_title, submit_feedback

logger = get_logger("api.feedback")


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    cold_start_initialize()
    settings = get_settings()
    configure_logging(settings.log_level)
    await init_database(settings)
    yield
    await close_engine()


def create_app(settings: Settings | None = None) -> FastAPI:
    resolved_settings = settings or get_settings()
    app = FastAPI(title="TechPulse API", lifespan=lifespan)
    app.state.settings = resolved_settings

    @app.get("/feedback-gate", response_class=HTMLResponse)
    async def feedback_gate(
        token: str = Query(..., min_length=1),
        article_id: str = Query(..., min_length=1),
        session: AsyncSession = Depends(get_db_session),
    ) -> HTMLResponse:
        try:
            token_payload = verify_feedback_token(
                secret_key=resolved_settings.secret_key,
                token=token,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        if token_payload["article_id"] != article_id:
            raise HTTPException(status_code=400, detail="article_id 与令牌不一致")

        try:
            title = await fetch_article_title(
                session,
                user_id=token_payload["user_id"],
                article_id=article_id,
            )
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        safe_title = html.escape(title)
        safe_token = html.escape(token, quote=True)
        safe_article_id = html.escape(article_id, quote=True)
        page = render_feedback_gate_html(
            article_title=safe_title,
            token=safe_token,
            article_id=safe_article_id,
        )
        logger.info(
            "feedback_gate_viewed",
            stage="feedback",
            source="api.feedback",
            user_id=token_payload["user_id"],
            article_id=article_id,
        )
        return HTMLResponse(content=page)

    @app.post("/api/feedback")
    async def api_feedback(
        request: Request,
        session: AsyncSession = Depends(get_db_session),
    ) -> JSONResponse:
        try:
            body = await request.json()
        except Exception as exc:
            raise HTTPException(status_code=400, detail="请求体必须是 JSON") from exc
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="请求体必须是 JSON 对象")

        token = body.get("token")
        article_id = body.get("article_id")
        action = body.get("action")
        if not isinstance(token, str) or not isinstance(article_id, str) or not isinstance(action, str):
            raise HTTPException(status_code=422, detail="token、article_id、action 必须为字符串")

        try:
            result = await submit_feedback(
                session,
                secret_key=resolved_settings.secret_key,
                token=token,
                article_id=article_id,
                action=action,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        return JSONResponse(content=result.to_schema_dict())

    return app


async def get_db_session() -> AsyncIterator[AsyncSession]:
    factory = get_session_factory()
    session = factory()
    try:
        yield session
    finally:
        await session.close()


def render_feedback_gate_html(*, article_title: str, token: str, article_id: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>TechPulse 反馈确认</title>
  <style>
    body {{ font-family: Segoe UI, Arial, sans-serif; margin: 2rem; color: #222; }}
    h1 {{ font-size: 1.25rem; }}
    .actions {{ display: flex; gap: 0.75rem; flex-wrap: wrap; margin-top: 1.5rem; }}
    button {{
      font-size: 1rem; padding: 0.75rem 1rem; cursor: pointer;
      border: 1px solid #ccc; border-radius: 8px; background: #fff;
    }}
    button:hover {{ background: #f5f5f5; }}
    #status {{ margin-top: 1rem; color: #444; }}
  </style>
</head>
<body>
  <h1>您要对文章 [{article_title}] 的反馈是：</h1>
  <div class="actions">
    <button type="button" data-action="useful">👍 有用</button>
    <button type="button" data-action="useless">👎 没用</button>
    <button type="button" data-action="mute_source">🚫 屏蔽此源</button>
  </div>
  <p id="status"></p>
  <script>
    const token = "{token}";
    const articleId = "{article_id}";
    const statusEl = document.getElementById("status");
    document.querySelectorAll("button[data-action]").forEach((button) => {{
      button.addEventListener("click", async () => {{
        statusEl.textContent = "提交中...";
        button.disabled = true;
        try {{
          const response = await fetch("/api/feedback", {{
            method: "POST",
            headers: {{ "Content-Type": "application/json" }},
            body: JSON.stringify({{
              token: token,
              article_id: articleId,
              action: button.dataset.action
            }})
          }});
          const data = await response.json();
          if (!response.ok) {{
            throw new Error(data.detail || "提交失败");
          }}
          statusEl.textContent = "反馈已记录：" + data.feedback_type;
        }} catch (error) {{
          statusEl.textContent = error.message || "提交失败";
        }} finally {{
          document.querySelectorAll("button[data-action]").forEach((item) => {{
            item.disabled = false;
          }});
        }}
      }});
    }});
  </script>
</body>
</html>"""


app = create_app()
