---
title: 核心会话、目标与多智能体协作
description: 在 OwlAgent 中结合 Native 与 ACP 智能体、自动工具交接、可修订 Goal、跨 Project 协调器、Side Chat、定时任务与 CRDT 共享草稿。
---

# 核心会话、目标与多智能体协作

OwlAgent 通过同一个本地守护进程与持久化 `ThreadBus`，统一驱动 Native Rust 运行、出站 ACP 对端、入站 ACP 编辑器与入站管理 MCP。所有对话、工具执行、目标状态、信箱与输入草稿都可在页面断连或重启后可靠续接。

```mermaid 共享守护进程统一调度 Native 运行、ACP 对端、入站 ACP 与管理 MCP。
flowchart TD
    TUI[TUI 与 WebUI] --> Bus[守护进程 · ThreadBus 与 SQLite WAL]
    InACP[入站 ACP · owlagent acp] --> Bus
    InMCP[入站管理 MCP · /api/v1/automation/mcp] --> Bus
    Sched[计划任务与 thread_bot] --> Bus
    Bus --> Native[Native 执行框架运行]
    Bus --> OutACP[出站 ACP 对端 · owlagent-host 桥接]
    Bus --> Workers[跨 Project 协调器与 Worker]
```

## Native 智能体、出站 ACP 与入站 ACP

`agents` 目录中的每个条目都可声明为 `native` 或 `acp` 运行时（配置了启动命令或 ACP 预设时默认识别为 `acp`）。Native 子智能体直接引用同一目录中的定义；根据 `defaults.builtin_subagents` 配置，内置的 `default`、`explorer`、`executor` 与 `code-reviewer` 会补齐未显式声明的条目。

```bash
owlagent agents list
owlagent agents probe <agent_id>

# 预览并应用来自 Claude Code、Cursor、Codex 或 Markdown 的子智能体导入
owlagent import subagents --product claude-code --scope user
owlagent import subagents --product claude-code --scope user --apply <preview_digest>

# 安装 Git 技能内容插件（.agents/plugins/marketplace.yaml）
owlagent plugin install <git_url>
owlagent plugin list
```

### 出站 ACP 宿主桥接

当会话运行出站 ACP 对端时，守护进程在配置代次一致时复用空闲对端进程，并通过 `owlagent-host` 载体桥接已授权的所有者工具（包含文件记忆、开启 CodeAct 后的 `run_code`/`run_program` 以及实时审批代理）。ACP 会话的用量更新按单调增量计入 UTC 用量账本。

### 面向编辑器的入站 ACP（`owlagent acp`）

支持 ACP v1 的编辑器和外部客户端可通过标准输入输出上的换行分隔 UTF-8 JSON-RPC 接入共享守护进程：

```bash
owlagent acp
owlagent acp --agent <agent_id> --unattended
```

- 每个入站 ACP 会话绑定到一个具备本地工作区根目录的普通根会话（规范化 `cwd` 及最多 64 个附加目录）。
- 支持 `load`（按顺序回放根对话展示）、`resume`、`list`（按 `cwd` 与归档状态筛选）、`close`、Native/外部会话分叉、附件（最多 8 个、单文件上限 10 MiB、总计上限 20 MiB）、即时引导、`$/cancel_request` 以及 `/status`、`/clear`、`/goal`、`/btw`。
- 关闭 stdio 传输时，守护进程仅取消并结算由该连接发起的轮次，守护进程本身保持运行。同时守护进程会向拉起的子对端传递数据目录血缘以阻止递归自连。

## 自动宿主工具交接

在 `owlagent.yaml` 中配置长耗时宿主工具的前台等待与自动交接策略：

```yaml
tools:
  execution:
    mode: auto                  # auto（默认）或 inline
    foreground_wait_seconds: 5  # 1–60 秒（默认 5 秒）
```

每次运行都会在解析配置时锁定上述两项参数：

- `auto` 模式下，可移交的宿主工具超过前台等待时间后自动转入保留执行运行时，并返回标准交接回执，让当前轮次得以继续推进或平滑结束。
- `inline` 模式下，可移交工具保留在原请求中等待（基于进程的 Shell 在两种模式下均保留有限的前台等待上限）。
- Native 运行以及 `auto` 模式下的出站 ACP 对端（通过 `owlagent-host` 桥接；`inline` 模式的 ACP 运行不注册这组工具）提供按会话血缘隔离的四个保留执行控制工具：`tool_execution_info`、`tool_execution_wait`、`tool_execution_result` 与 `tool_execution_cancel`。后台工具完成后可唤醒空闲会话，并以活动条目形式呈现在对话流中。

## 可修订目标（`/goal`、`goal.md`、`Save & notify`）

当任务需要跨多轮自主推进与验收时，可启用目标模式：

```bash
owlagent run --goal --max-iterations 10 "将所有接口迁移到 v2 并跑通全部测试"
```

在 TUI 或 WebUI 输入框中先暂存 `/goal` 再发送即可开启目标。守护进程将当前目标修订原子投影为会话文件 `goal.md`（若无可读挂载则内联传递）：

- 每轮外部运行结束后，守护进程自动判断是发起下一轮验收，还是将目标结算为已验证、受阻或未验证停止。
- 协调器目标会等待其下活跃 Worker 全部结算后再进入验收。
- **运行中修订：** 从 WebUI 状态栏或 TUI 目标视图打开当前目标即可在线修改（`PATCH /api/v1/threads/{id}/goal`，受版本号保护）。**保存（Save）** 会静默写入，留待下一个有效边界生效；**保存并通知（Save & notify）** 会立即唤醒处于等待状态的协调器。若发生并发冲突，界面会展示已提交的最新版本，同时保留本地草稿不丢失。
- 目标状态区独立显示守护进程的权威裁决与智能体文本中的自报标记，仅针对已投递版本的终态标记才会纳入判定。

## 跨 Project 协调器与 Worker 协作

会话**种类**（`root`、`async_child`、`bot`、`computer`）与**角色**（`ordinary`、`coordinator`、`worker`）彼此独立。任意绑定了 Project 且处于空闲状态的普通根会话均可升级为协调器，并在所属 Project 内创建 Worker：

```bash
owlagent threads coordinate <thread_id> --role coordinator
owlagent threads drain <thread_id>
owlagent inbox list
owlagent inbox read-all
```

| 能力                | 作用域与投递契约                                                                                                                                                              |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **发现与通信**      | 普通根会话与协调器可跨 Project（含个人空间）发现、查看并向其他独立根会话发消息；Worker 可查看自身与所属协调器，且仅可向所属协调器发送消息                                     |
| **持久化信箱**      | 单会话 FIFO 串行投递，每批最多 16 条或 512 KiB；外部待投递上限 128 条或 2 MiB（超限返回 `429 mailbox_full`）；活跃 Native 运行可直接即时引导，忙碌的 ACP 或待审批会话自动排队 |
| **Worker 生命周期** | Worker 终态结果合并为生命周期通知；开启 `auto_followup` 时，目标会话干净结算后自动拉取投递                                                                                    |
| **收件箱与链接**    | 所有者收件箱按 `needs_human` 与 `updates` 分区，支持 `open` / `done` 与未读计数；会话资源链接支持 `worktree` 路径与 `url`（自动缓存公开 GitHub/GitLab Issue 与 PR 状态）      |

## 侧边对话（`/btw`）

在不打断主运行、不污染主对话历史、也不清空当前输入草稿的前提下，基于当前上下文快速追问：

- 在任意未归档的普通根会话、协调器或 Worker（Native 与出站 ACP 均支持）中输入 `/btw <问题>` 或在 WebUI 打开侧边对话面板。
- Native 侧边对话固定主会话最新模型请求与缓存亲和性，清空供应商响应 ID，执行只读无工具轮次；ACP 侧边对话建立独立无宿主工具连接，优先分叉符合条件的空闲会话。
- 在侧边面板内可用 `/new [问题]` 开启新一轮侧边追问，`Ctrl+Y` 复制答案，`Esc` 关闭面板。临时侧边历史在空闲 30 分钟后自动清理。

## 实例级计划任务与个人助手（`thread_bot`）

### 计划任务（Schedules）

支持周期性或一次性自动触发，目标可指向现有根会话，或每次生成独立的隔离根会话：

- **触发规则：** 5 字段数字 Vixie Cron（配 IANA 时区）、固定间隔（至少 60 秒）或单次时间戳。
- **配额限制：** 每实例最多启用 50 条计划任务，单个目标或创建会话最多 10 条；默认保留最近 20 次运行记录（`webui.schedules.retention_limit`，范围 1–500）。
- **CLI 与智能体工具：** 通过 `owlagent schedules list|get|create|update|delete|preview|run-now|occurrences` 管理；所有者交互式根会话、协调器与 `thread_bot` 在 Native 和出站 ACP 下均内置 `manage_schedules` 工具（由智能体创建或恢复的间隔任务必须附带次数或过期上限）。

### 个人助手（`thread_bot`）

开启 `webui.bot.enabled: true` 后启用保留会话 `thread_bot`：

- 使用配置文件同级私密 `bot/` 工作区（`bot/AGENTS.md` 作为工作区指令，`bot/HEARTBEAT.md` 驱动心跳检查），并挂载全局与 Bot 文件记忆。
- 按配置周期执行心跳（`interval_seconds` 默认 `3600` 秒）与信箱轮询（`inbox_interval_seconds` 默认 `60` 秒），单次派发最多合并 32 封入站信封（60 KiB）。
- 可在 WebUI（`/bot`）或通过 `owlagent bot status|messages|send|pause|resume|heartbeat|notes` 操作。

## 入站管理 MCP

外部自动化脚本与智能体可通过无状态 Streamable HTTP JSON-RPC 端点 `POST /api/v1/automation/mcp`（别名 `/api/automation/mcp`）操控守护进程：

- 仅接受所有者 Bearer API 密钥（或显式回环免鉴权模式）；访客凭据返回 `403`，仅携带浏览器 Cookie 返回 `401`。
- 兼容 MCP 协议版本 `2026-07-28`、`2025-11-25`、`2025-06-18` 与 `2025-03-26`，公开 **26 个所有者管理工具**（覆盖项目、会话、运行、协作、收件箱、文件记忆、计划任务、助手与运行时管理）以及 `owlagent://` 只读资源。
- 在新版协议并启用 SEP-2663 任务扩展时，`create_thread` 与 `send_thread_message` 可返回以 Run ID 为键的持久化任务；各协议版本均可通过 `wait_run`、`manage_run` 与 `respond_to_run` 跟踪并处理审批与交互。
- 可通过 `owlagent automation-rpc <request.json>` 从本地命令行直接发起请求。

## CRDT 共享草稿与待发提示恢复

### 跨端 CRDT 共享草稿

TUI 与 WebUI 通过 `/api/v1/ws/drafts/{scope_key}`（`thread:{id}`、`new:{project_id}` 或个人空间 `new:`）共享同一份 Yjs Sync v1 草稿房间：

- 采用 UTF-16 偏移，单草稿支持最多 256K 字符与 8 个内联附件令牌（单附件上限 10 MiB）。
- 发送或即时引导会冻结已确认快照，提交时仅精准删除已发送的文本操作，保留另一窗口并发输入的新内容。
- 开启 `input_prediction.enabled` 后，守护进程会在空闲且为空的输入框中生成续写建议；按 `Tab` 接受，`Esc` 关闭。

### 待发提示恢复（Pending Prompt）

WebUI 点击发送时，守护进程在单个事务内同时提交 `preparing` 运行、草稿消费和有界的 `thread_pending_prompt` 记录。若已接纳的输入在进入对话历史前失败或被取消：

- 时间线直接提供 **恢复到输入框（Restore to composer）**，完整还原原文、附件、模式与选中的技能。
- 在满足重放安全条件（历史头与续接点匹配、无已派发副作用）时，所有者可直接点击 **重试**（`POST /api/v1/threads/{id}/pending-prompt/retry`）或运行 `owlagent threads retry <thread_id> <run_id>`，同时不覆盖输入框中的新草稿。

继续阅读[宿主控制、实时电脑、听写与分享隔离](./app-host-and-sharing)，了解工作台 6 大 Dock、MCP Apps 沙箱、分段听写与访客分享机制。
