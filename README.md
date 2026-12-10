# Yuki Multica Monitor

Yuki Plugin API 9.0 插件：监控 Multica 收件箱中的 `@提及`（及可选的其他任务通知），通过 Yuki 主动消息推送到指定私聊/群聊，并为超级管理员提供查看任务、翻看评论、回复评论（支持线程 `parent_id`、`@mention`、`steer` 与 `Idempotency-Key`）以及标已读的原生工具。

## 功能

- **收件箱增量监控**：后台轮询 Multica `GET /api/inbox`，默认只监控未读 `mentioned` 事件（可按工作区扩展为 `issue_assigned`、`task_failed`、`new_comment`、`children_done` 等）。
- **首次基线防刷屏**：默认 `initial_sync_mode = "baseline"`，首次运行只记录既有收件箱游标，仅推送之后新到达的通知；待提交队列先持久化再发给 Host，重启不丢、不重复。
- **双模式主动通知**：每个目标可独立配置 `ask_agent`（唤醒 Yuki 主 Agent 用自然语言主动找你）与 `send_text`（经 Outbox 立即直推文本摘要）。
- **交互闭环工具（仅当前超级管理员可执行）**：
  - `multica_list_inbox`：查看未读提醒列表
  - `multica_get_issue`：按编号（如 `DON-20`）或 UUID 查任务详情与近期评论
  - `multica_list_comments`：翻看任务评论或某条 `parent_id` 线程
  - `multica_add_comment`：发表评论或线程回复（支持 `mention://`、`steer`、`Idempotency-Key`）
  - `multica_mark_inbox_read`：将单条通知或某任务下全部通知标为已读
  - `multica_list_people`：列出成员与 Agent 及其精确 `mention://` 语法

## 安装

将仓库克隆到 Yuki 部署目录的 `plugins/multica-monitor`：

```bash
git clone https://github.com/Institute-of-Agent-Life/Yuki-Multica-Monitor.git plugins/multica-monitor
```

### 1. 配置 Secret

在 Yuki Bot 环境变量中注入你的 Multica Personal Access Token（`mul_...`）：

```dotenv
YUKI_PLUGIN__MULTICA_MONITOR__MULTICA_TOKEN=mul_xxxxxxxxxxxxxxxx
```

若自托管公网 Multica，请同步在 `plugin.toml` 的 `[network] allowed_hosts` 中加入你的公网域名，并在配置中设置 `server_url` / `app_url`。

> **Clash / Mihomo fake-ip 提示**：Yuki 插件 HTTP 会校验目标解析出的 IP 必须为公网地址。若部署环境开启了 Clash/Mihomo `fake-ip`，请将 `'+.multica.ai'` 加入 `dns.fake-ip-filter`（必要时在 `nameserver-policy` 中经代理 DoH 解析），确保容器内解析出真实公网 IP。

### 2. 发现、批准、启用并重启（冻结工具合同）

```bash
yuki plugin discover
yuki plugin approve multica-monitor
yuki plugin enable multica-monitor
```

因为本插件注册了 Agent 工具，启用后需重启一次 Yuki Bot 使主 Agent 工具声明冻结新工具。

### 3. 添加工作区与通知目标

在超级管理员私聊中执行：

```text
/ai plugin run multica-monitor multica add <workspace_id> private:<PersonID>:conversation:<ConversationID> <workspace_slug> "<工作区名>"
/ai plugin run multica-monitor multica status
/ai plugin run multica-monitor multica types <workspace_id> mentioned,issue_assigned,task_failed
```

## 验证

```bash
pytest -q
ruff check .
```
