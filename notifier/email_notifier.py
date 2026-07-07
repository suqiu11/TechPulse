"""QQ 邮箱 SMTP 通知器（阶段 1.5 / 1.8 增强模板）。"""

from __future__ import annotations

import asyncio
import html
import os
import random
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

import aiosmtplib

from core.config import Settings, get_settings
from core.logger import get_logger
from notifier.base import NotificationPayload, Notifier

JITTER_MIN_SECONDS = 1.0
JITTER_MAX_SECONDS = 2.0
DEFAULT_SMTP_HOST = "smtp.qq.com"
DEFAULT_SMTP_PORT = 587


def render_email_html(payload: NotificationPayload) -> str:
    display_title = html.escape(payload.title_zh or payload.title)
    safe_review = html.escape(payload.ironic_review or "暂无技术点评")
    safe_url = html.escape(payload.url, quote=True)
    safe_gate = html.escape(payload.feedback_gate_url, quote=True)

    sections: list[str] = []

    if payload.is_hardcore:
        sections.append(
            '<p style="color:#c0392b;font-weight:bold;margin:0 0 12px 0;">'
            "【硬核置顶】"
            "</p>"
        )

    if payload.project_summary:
        safe_summary = html.escape(payload.project_summary)
        sections.append(
            '<p style="margin:0 0 8px 0;">'
            f"<strong>项目摘要（仅 GitHub）</strong>：{safe_summary}"
            "</p>"
        )

    if payload.title_zh:
        sections.append(
            '<p style="margin:0 0 4px 0;">'
            f"<strong>中文标题</strong>：{html.escape(payload.title_zh)}"
            "</p>"
        )

    if payload.summary_zh:
        sections.append(
            '<p style="margin:0 0 8px 0;">'
            f"<strong>中文摘要</strong>：{html.escape(payload.summary_zh)}"
            "</p>"
        )

    if payload.original_title or payload.original_summary:
        original_bits: list[str] = []
        if payload.original_title:
            original_bits.append(html.escape(payload.original_title))
        if payload.original_summary:
            original_bits.append(html.escape(payload.original_summary))
        sections.append(
            '<p style="margin:0 0 12px 0;font-size:13px;color:#666;">'
            f"<strong>原文</strong>：{' — '.join(original_bits)}"
            "</p>"
        )

    if not payload.title_zh and not payload.project_summary:
        sections.insert(
            0,
            f'<h2 style="margin-bottom:0.5em;">{display_title}</h2>',
        )
    elif payload.title_zh:
        sections.insert(
            0,
            f'<h2 style="margin-bottom:0.5em;">{html.escape(payload.title_zh)}</h2>',
        )

    sections.append("<p><strong>技术点评</strong></p>")
    sections.append(f"<p>{safe_review}</p>")
    sections.append("<hr />")
    sections.append(f'<p><a href="{safe_url}">原文链接</a></p>')
    sections.append(
        '<p style="font-size:14px;color:#555;">'
        "如需反馈请点击下方链接（只读跳转网关，不会直接修改数据）："
        "</p>"
    )
    sections.append(f'<p><a href="{safe_gate}">反馈确认页</a></p>')

    body = "\n  ".join(sections)
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8" />
  <title>{display_title}</title>
</head>
<body style="font-family:Segoe UI,Arial,sans-serif;line-height:1.6;color:#222;">
  {body}
</body>
</html>"""


def render_email_plain(payload: NotificationPayload) -> str:
    lines = []
    if payload.is_hardcore:
        lines.append("【硬核置顶】")
    if payload.project_summary:
        lines.append(f"项目摘要: {payload.project_summary}")
    if payload.title_zh:
        lines.append(f"中文标题: {payload.title_zh}")
    if payload.summary_zh:
        lines.append(f"中文摘要: {payload.summary_zh}")
    if payload.original_title or payload.original_summary:
        lines.append(
            "原文: "
            + " — ".join(
                part
                for part in (payload.original_title, payload.original_summary)
                if part
            )
        )
    lines.append(f"标题: {payload.title}")
    lines.append(f"\n技术点评:\n{payload.ironic_review or '暂无技术点评'}\n")
    lines.append(f"原文链接: {payload.url}\n")
    lines.append(f"反馈确认页: {payload.feedback_gate_url}\n")
    return "\n".join(lines)


class EmailNotifier(Notifier):
    """基于 aiosmtplib 的 QQ 邮箱 SMTP 通知器。"""

    __slots__ = (
        "_apply_jitter",
        "_logger",
        "_recipient",
        "_sender",
        "_settings",
        "_smtp_host",
        "_smtp_pass",
        "_smtp_port",
        "_smtp_user",
    )

    def __init__(
        self,
        *,
        settings: Settings | None = None,
        smtp_user: str | None = None,
        smtp_pass: str | None = None,
        smtp_host: str | None = None,
        smtp_port: int | None = None,
        apply_jitter: bool = True,
    ) -> None:
        self._settings = settings or get_settings()
        self._smtp_user = (smtp_user if smtp_user is not None else self._settings.smtp_user).strip()
        self._smtp_pass = (smtp_pass if smtp_pass is not None else self._settings.smtp_pass).strip()
        self._smtp_host = (smtp_host or self._settings.smtp_host or DEFAULT_SMTP_HOST).strip()
        self._smtp_port = smtp_port or self._settings.smtp_port or DEFAULT_SMTP_PORT
        self._apply_jitter = apply_jitter
        self._sender = self._smtp_user
        self._recipient = self._smtp_user
        self._logger = get_logger("notifier.email")

        if not self._smtp_user or not self._smtp_pass:
            raise ValueError("必须设置环境变量 SMTP_USER 与 SMTP_PASS")

    async def aclose(self) -> None:
        return None

    async def send(self, payload: NotificationPayload) -> None:
        validated = NotificationPayload.from_schema_dict(payload.to_schema_dict())
        message = MIMEMultipart("alternative")
        message["Subject"] = f"[TechPulse] {validated.title[:120]}"
        message["From"] = self._sender
        message["To"] = self._recipient
        message.attach(MIMEText(render_email_plain(validated), "plain", "utf-8"))
        message.attach(MIMEText(render_email_html(validated), "html", "utf-8"))

        try:
            await aiosmtplib.send(
                message,
                hostname=self._smtp_host,
                port=self._smtp_port,
                username=self._smtp_user,
                password=self._smtp_pass,
                start_tls=True,
            )
        except Exception as exc:
            self._logger.error(
                "email_send_failed",
                stage="push",
                source="notifier.email",
                user_id=validated.user_id,
                article_id=validated.article_id,
                idempotency_key=validated.idempotency_key,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            raise

        self._logger.info(
            "email_send_success",
            stage="push",
            source="notifier.email",
            user_id=validated.user_id,
            article_id=validated.article_id,
            idempotency_key=validated.idempotency_key,
        )

        if self._apply_jitter:
            delay = random.uniform(JITTER_MIN_SECONDS, JITTER_MAX_SECONDS)
            await asyncio.sleep(delay)


def build_email_notifier_from_env(settings: Settings | None = None) -> EmailNotifier:
    resolved = settings or get_settings()
    return EmailNotifier(
        settings=resolved,
        smtp_user=os.getenv("SMTP_USER", resolved.smtp_user).strip(),
        smtp_pass=os.getenv("SMTP_PASS", resolved.smtp_pass).strip(),
    )
