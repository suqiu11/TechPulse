# TechPulse

端云协同的自适应 AI 技术情报聚合 Agent。阶段 1（单用户后端闭环）已完成：异步抓取 → SimHash 去重 → 硬核置顶 → LLM 评分 → 内容增强（GitHub 项目总结 / 英译中）→ 邮件推送 → 用户反馈 API → 自适应调度。

## 快速开始

### 环境要求

- Python 3.11+
- DeepSeek API Key（LLM 评分与内容增强）
- QQ 邮箱 SMTP（可选，未配置则跳过推送）

### 安装

```bash
pip install -e ".[dev]"
cp .env.example .env
# 编辑 .env：SECRET_KEY、TECHPULSE_CURRENT_USER_ID、TECHPULSE_LLM_API_KEY、SMTP_* 等
alembic upgrade head
```

### 运行

```bash
# 全栈：Web API + 自适应调度 + 数据管道（单进程，workers=1）
techpulse-run

# 仅反馈 API（无调度器）
techpulse-api
```

默认监听 `http://0.0.0.0:8000`。反馈网关：`GET /feedback-gate?token=...`。

### 测试

```bash
pytest -q
```

## 项目结构（概要）

| 目录 | 说明 |
|------|------|
| `pipeline/` | 抓取、去重、规则、LLM、内容增强、推送 |
| `scheduler/` | 自适应调度引擎（5 分钟 tick） |
| `api/` | FastAPI 反馈端点 |
| `notifier/` | 邮件通知器 |
| `schemas/` | JSON Schema 数据契约 |
| `config/sources.yaml` | 预置订阅源 |
| `alembic/` | 数据库迁移 |

## 已知限制（非致命）

这些不算「大 bug」，但建议在 issue 或 README 里记一笔：

| 问题 | 影响 |
|------|------|
| 「屏蔽此源」只写 `is_blocked`，推送读 `muted_sources` | 屏蔽后可能仍会推 |
| 合并后邮件里的 `article_id` 失效 | 反馈页 404 |
| 硬核置顶未突破抓取周期 | 重要信号可能延迟 |
| 无 CI / Gold 数据集 | 回归靠本地 pytest |

## 阶段规划

- **阶段 1（当前）**：单用户后端全链路跑通 ✅
- **阶段 2**：多用户 API Key 认证、数据同步接口预留
- **阶段 3**：Web/PWA 客户端、端侧预筛

## License

MIT
