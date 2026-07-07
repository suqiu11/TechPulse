"""反馈网关无状态签名令牌（阶段 1.5 生成，1.6 验证）。"""

from __future__ import annotations

from urllib.parse import urlencode

from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

FEEDBACK_TOKEN_MAX_AGE_SECONDS = 86400


def build_feedback_token(*, secret_key: str, user_id: str, article_id: str) -> str:
    serializer = URLSafeTimedSerializer(secret_key)
    return serializer.dumps({"user_id": user_id, "article_id": article_id})


def build_feedback_gate_url(
    *,
    base_url: str,
    secret_key: str,
    user_id: str,
    article_id: str,
) -> str:
    token = build_feedback_token(
        secret_key=secret_key,
        user_id=user_id,
        article_id=article_id,
    )
    query = urlencode({"token": token, "article_id": article_id})
    return f"{base_url.rstrip('/')}/feedback-gate?{query}"


def verify_feedback_token(
    *,
    secret_key: str,
    token: str,
    max_age: int = FEEDBACK_TOKEN_MAX_AGE_SECONDS,
) -> dict[str, str]:
    serializer = URLSafeTimedSerializer(secret_key)
    try:
        payload = serializer.loads(token, max_age=max_age)
    except SignatureExpired as exc:
        raise ValueError("反馈令牌已过期") from exc
    except BadSignature as exc:
        raise ValueError("反馈令牌无效") from exc
    if not isinstance(payload, dict):
        raise ValueError("反馈令牌载荷无效")
    user_id = payload.get("user_id")
    article_id = payload.get("article_id")
    if not isinstance(user_id, str) or not isinstance(article_id, str):
        raise ValueError("反馈令牌缺少 user_id 或 article_id")
    return {"user_id": user_id, "article_id": article_id}
