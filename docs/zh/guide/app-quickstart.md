---
title: 安装 OwlAgent、零配置启动与日常工作台
description: 安装单二进制 OwlAgent 应用，通过 TUI 或内嵌 WebUI 完成零配置初始化，并统一管理 5 厂商 OAuth 订阅池与加权组。
---

# 安装、零配置启动与日常工作台

`owlagent` 应用采用 BSD-3-Clause 协议，将共享本地守护进程、SQLite WAL 存储、交互式终端界面（TUI）、内嵌 Brotli 预压缩 WebUI（支持 `en` 与 `zh-CN`）、隔离的 Monty CodeAct 工作进程以及入站 ACP/MCP 服务端整合为单个可执行文件，剥离符号后体积预算控制在 Linux/macOS 50 MiB（Windows 60 MiB）以内。

```mermaid 单个可执行文件同时承载 CLI、TUI、内嵌 WebUI、入站 ACP/MCP 与隔离的 CodeAct 执行。
flowchart TD
    TUI[TUI 与 CLI] --> Daemon[本地守护进程 · HTTP/WS]
    WebUI[内嵌 Brotli WebUI] --> Daemon
    Editors[ACP 编辑器与 MCP 客户端] --> Daemon
    Daemon --> SDK[OwlAgent Rust SDK 与执行框架]
    Daemon --> DB[(SQLite WAL 与 CAS 对象)]
    Daemon -. 帧化 stdio .-> Worker[owlagent __codeact-worker · Monty]
```

## 安装单个可执行文件

引导安装脚本优先从 OwlFoundry R2 镜像（`https://dl.owlfoundry.org/owlagent/vX.Y.Z/`）拉取当前架构的 x86-64 或 ARM64 压缩包，镜像不可用时自动回退到 GitHub Releases。从 `v0.4.0` 起，根工作区 Rust SDK crates 与 `owlagent` 单二进制在同一个 `vX.Y.Z` 标签及同一个 GitHub Release 下同步发布；GitHub 自动发现通过检查 `SHA256SUMS` 资产自动跳过仅包含 SDK 的早期版本（`v0.1.0`–`v0.3.0`）。脚本会对照 `SHA256SUMS` 校验归档摘要，在暂存可执行文件上执行 `--version` 与 `__codeact-worker --self-test`，通过后替换为目标二进制（POSIX 上为单次原子 `rename`；Windows 上先将已有 `owlagent.exe` 移至备份路径再移入新文件，若移入失败则尽力恢复旧文件）。

::: code-group

```bash [Linux / macOS]
curl -fsSL https://dl.owlfoundry.org/owlagent/install.sh | sh
```

```powershell [Windows (PowerShell)]
irm https://dl.owlfoundry.org/owlagent/install.ps1 | iex
```

:::

POSIX 脚本默认安装到 `~/.local/bin/owlagent`，Windows 脚本默认安装到 `%LOCALAPPDATA%\OwlAgent\bin\owlagent.exe`。需要指定下载源、固定版本或自定义目录时，可传入以下参数：

| 选项（POSIX / PowerShell） | 用途                                                           |
| -------------------------- | -------------------------------------------------------------- |
| `--source` / `-Source`     | 选择 `auto`（默认）、`mirror` 或 `github`                      |
| `--version` / `-Version`   | 指定精确统一发布标签，例如 `v0.4.0`（支持预发布版本）          |
| `--bin-dir` / `-BinDir`    | 覆盖安装目标目录                                               |

官方构建覆盖 Linux（`x86_64-unknown-linux-gnu`、`aarch64-unknown-linux-gnu`）、macOS（`x86_64-apple-darwin`、`aarch64-apple-darwin`）与 Windows（`x86_64-pc-windows-msvc`、`aarch64-pc-windows-msvc`）。完成首次安装后，日常升级请使用支持 Ed25519 验签与事务回滚的 [`owlagent update`](./app-operations-and-upgrades)。

## 零配置启动与 `/setup`

OwlAgent 无需预先编写 YAML 即可启动。运行任意本地客户端命令时，程序会自动在 `127.0.0.1:0` 拉起单个用户级守护进程（通过 `daemon.lock` 互斥，并以 `0600` 权限写入 `runtime.json` 供发现），同时生成全新的 256 位回环 API 密钥。

```bash
# 1. 打开交互式 TUI（自动拉起本地守护进程）
owlagent

# 2. 打印本地 WebUI 登录地址（fragment 携带当前守护进程有效的 Owner API 密钥）
owlagent webui

# 3. 需要前台显式托管时，默认监听 127.0.0.1:7420
owlagent server
```

在浏览器中打开 `owlagent webui` 输出的地址后，前端会用 fragment 核验当前守护进程有效的 Owner API 密钥、签发有效期 7 天的 `HttpOnly; SameSite=Lax` 会话 Cookie，并从地址栏历史中清除 fragment。该 fragment 携带的是有效的长期 Owner API 密钥，核验过程不会将其消费或轮换，请按正式凭据妥善保管，切勿当作一次性链接传播。访问 WebUI 中的 `/setup` 即可按三步向导完成初始化：

1. **账号与密钥** — 登录模型订阅账号，或录入静态 API 密钥引用。
2. **选择默认项** — 将默认模型、智能体和工作区选项写入 `owlagent.yaml`。
3. **打开工作台** — 确认当前生效的默认模型并直接开始对话。

### 配置与数据目录结构

配置路径按 `--config`、`OWLAGENT_CONFIG`、`~/.owlagent/owlagent.yaml` 的顺序解析；数据目录按 `--data-root`、`OWLAGENT_DATA_ROOT` 以及配置文件同级 `data/` 目录（Unix 下权限 `0700`）解析。

- 规模较大时可将配置拆分到同级目录（`providers/`、`subscription_groups/`、`agents/`、`mcp/`、`projects/`、`devices/`），以文件名作为资源 ID；全局技能放在 `skills/<name>/SKILL.md`。
- 同级可选的 `AGENTS.md` 用于提供全局指令。
- 每次配置变更都会在校验前后双重读取，并把规范化快照写入 `cas/generations/<sha256>.json`。若编辑存在错误，守护进程会继续保留上一个有效版本，并在 `owlagent config validate` 与 `/settings/diagnostics` 中展示诊断信息。

## 5 厂商 OAuth 订阅池与加权组

所有凭据保存在私密 `auth/` 目录（归属 `0700` 数据目录）下的 `0600` 权限文件中（`api_keys.json`、`oauth_accounts.json`、`oauth/<account_id>.json`），与 YAML 配置、SQLite 和运行历史严格隔离。守护进程为每个厂商与账号维护唯一的 SDK `RotationOwner`。

| 厂商               | 隐式前缀          | 登录方式（`--flow`）               | 说明                                                                |
| ------------------ | ----------------- | ---------------------------------- | ------------------------------------------------------------------- |
| **Codex**          | `codex/`          | `device-code`、`loopback`、`paste` | 支持 `owlagent auth import codex`、加权订阅组与实时额度查询         |
| **ChatGPT**        | `chatgpt/`        | `loopback`、`paste`                | 公共客户端 PKCE；与 Codex 账号彼此独立                              |
| **Copilot**        | `copilot/`        | `device-code`                      | 实时额度缓存（10 分钟）；支持只读绑定本机 Copilot CLI 凭据文件      |
| **Grok**           | `grok/`           | `device-code`、`loopback`、`paste` | 支持 `owlagent auth import grok` 与加权订阅组                       |
| **Google AI Plan** | `google_ai_plan/` | `loopback`、`paste`                | 需提供 `--client-id` 与 `--client-secret-ref`                       |

可在 WebUI（`/settings/accounts`）或 CLI 中管理 API 密钥和订阅账号：

```bash
# 为隐式 `openai` 厂商录入静态 API 密钥（从终端隐藏输入或 stdin 读取）
# 若使用自定义密钥名（如 `openai_main`），需在 provider 配置中显式声明 `auth: { key_ref: openai_main }`
owlagent auth key set openai

# 登录订阅厂商
owlagent auth login codex
owlagent auth login copilot
owlagent auth login google-ai-plan --client-id <id> --client-secret-ref google_oauth_secret

# 一次性导入本机已有的 Codex 或 Grok CLI 凭据（只读复制）
owlagent auth import codex

# 查看、暂停或恢复池内账号，无需退出登录
owlagent auth list
owlagent auth pause <account_id>
owlagent auth resume <account_id>
```

### 订阅池路由与 `subscription_groups`

订阅厂商支持 `strategy: ordered`（优先选用首个健康账号）与 `strategy: round_robin`（新会话轮询分配，健康账号在当前会话内保持粘性），并可配置 `cooldown_seconds`。遇到 `429` 会自动进入冷却，`401` 会标记为需重新认证；派发前失败时，SDK 自动切换到池内健康备用账号。

针对 **Codex** 与 **Grok**，可声明命名 `subscription_groups`（1–256 个账号，权重 1–1000，支持 `strategy: ordered | weighted`、`allow_credits` 默认 `false`、`cooldown_seconds` 默认 `60`）。路由优先使用包含配额或配额未知的账号，高于按积分计费的账号，且仅在所选订阅组内部调度：

```yaml
subscription_groups:
  codex-team:
    provider: codex
    strategy: weighted
    allow_credits: false
    cooldown_seconds: 60
    accounts:
      - account: codex_primary   # 填写 `owlagent auth list` 中的实际账号 ID
        weight: 3
      - account: codex_secondary
        weight: 1

models:
  coding:
    route: codex/gpt-5.4
    subscription_group: codex-team
```

自动提示缓存（`auto_prompt_cache`）默认开启，在适配器边界应用 Anthropic 五分钟缓存断点与 OpenAI 系列自动缓存键策略。OpenAI Responses 预设另支持显式 `prompt_cache.retained`（`in_memory` 或 `24h`）。

若本机已登录 GitHub Copilot CLI，且 `$COPILOT_HOME/config.json`（或 `~/.copilot/config.json`）同级 `settings.json` 显式开启了 `storeTokenPlaintext: true`，所有者可在 OwlAgent 中直接绑定该账号，按需读取访问授权而无需复制令牌。

## 日常工作台：TUI、CLI 与内嵌 WebUI

所有前端通过同一套 `/api/v1` 与 `/api/v1/realtime/ws` 协议接入本地守护进程，实时同步会话状态、审批弹窗与 CRDT 共享草稿。退出终端不会中断守护进程及其后台运行。

### 交互式 TUI 快捷键

| 快捷键                                    | 动作                                                                 |
| ----------------------------------------- | -------------------------------------------------------------------- |
| `Ctrl+T`、`Ctrl+P`、`Ctrl+B`              | 切换会话、切换项目、开关侧栏                                         |
| `Ctrl+K`、`/`、`@`                        | 命令面板、斜杠命令补全、本地工作区路径补全                           |
| `Enter`、`Alt+Enter` / `Ctrl+J`           | 发送或即时引导、插入换行（增强键盘同时支持 `Shift+Enter`）           |
| `Ctrl+O`、`Ctrl+Y`                        | 展开/收起最近一轮的工具与推理块、通过 OSC 52 复制最新回复            |
| `Ctrl+G`、`Ctrl+V`、`/attach <path>`      | 用 `$VISUAL`/`$EDITOR` 编辑草稿、粘贴剪贴板图片、附加本地文件        |
| `y`、`n`、`d`                             | 输入框为空且存在待审批项时：批准、拒绝或查看详情                     |
| `PgUp`、`PgDn`、`Ctrl+U`、`Ctrl+D`、`End` | 按页滚动；输入框为空时半页滚动或按 `End` 返回实时底部                |
| `Esc`、`Ctrl+C`                           | 关闭弹窗或请求取消；连续按两次 `Ctrl+C` 刷新缓冲并退出 TUI           |

常用斜杠命令包括 `/model`、`/agent`、`/mcp`、`/thinking`、`/fast`、`/pro`、`/compact [instruction]`、`/context`、`/status`、`/executions`、`/usage`、`/ps`、`/notes`（`F2`）、`/read`、`/unread`、`/goal`、`/worktree`、`/normal`、`/btw <question>`，以及在空输入框下执行本地命令的 `!cmd`。

### 单轮 CLI 运行

在脚本或终端管道中使用 `owlagent run`（别名 `exec`）：stdout 仅输出根助手文本，stderr 输出工具名；传入 `--json` 输出按行分隔的 JSON 事件流：

```bash
owlagent run --model openai/gpt-5.4 "总结当前仓库未提交的改动"
owlagent run --json "检查失败的测试"
```

### 内嵌 WebUI 与独立 PWA

内嵌 WebUI 同时提供英文（`en`）与简体中文（`zh-CN`）界面，支持 `⌘/Ctrl+K` 命令面板、`⌘/Ctrl+B` 面板开关与 `⌘/Ctrl+1–6` Dock 快捷切换，并可作为独立 PWA 安装到桌面或主屏幕。根作用域 Service Worker（`/sw.js`）负责投递用户手动开启的 RFC 8291/8292 Web Push 通知（涵盖人工审批请求、收件箱新消息、助手回复和运行完成），不缓存业务 API 数据。

继续阅读[核心会话、目标与多智能体协作](./app-collaboration)，了解 Native/ACP 智能体、自动工具交接、可修订目标与共享草稿。
