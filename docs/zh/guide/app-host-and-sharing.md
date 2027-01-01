---
title: 宿主控制、实时电脑、分段听写与分享隔离
description: 使用工作台 6 大 Dock 面板、实时电脑、延迟 MCP OAuth 与独立源 MCP Apps 沙箱、Codex 分段听写以及可实时降权撤销的访客分享。
---

# 宿主控制、实时电脑、听写与分享隔离

OwlAgent 将**所有者宿主控制面**与**受限访客分享（Scoped Sharing）**严格隔离。所有者可使用本机文件、Git、终端、浏览器接管、实时电脑、MCP Apps 与完整听写能力；访客只能在获授的会话或项目范围内查看脱敏后的对话视图。

```mermaid 所有者宿主控制面与受限访客分享的权限边界。
flowchart TD
    Owner[所有者会话 · API 密钥 / Cookie] --> Docks[6 大 Dock · 工作、文件、Git、终端、浏览器、上下文]
    Owner --> Computer[实时电脑 · /computer]
    Owner --> Apps[独立源 MCP Apps 沙箱]
    Guest[访客会话 · /api/v1/guest/share_id/session] --> Sanitized[脱敏会话或项目视图]
    Guest -. 仅限 Prompt 权限 .-> PromptIO[发送消息、即时引导、纯文本草稿、范围内听写]
```

## 工作台 6 大 Dock 与实时电脑

在 WebUI 任意对话中按 `⌘/Ctrl+B` 打开右侧 Dock，或按 `⌘/Ctrl+1–6` 直达对应面板。鼠标中键点击当前激活的 Dock 标签可隐藏面板，同时保留已打开的文件编辑缓冲。

| 面板 | 名称             | 核心能力                                                                                                                                             |
| ---- | ---------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `1`  | **工作（Work）** | 查看运行任务与笔记，管理会话 `worktree` 与 `url` 链接，展示缓存的公开 GitHub/GitLab Issue 与 PR 状态                                                 |
| `2`  | **主机文件**     | 浏览并编辑授权项目根目录、会话根目录与工作树，支持原子版本校验保存、文件传输及内置**画布图片标注（Canvas）**（涂鸦、导出 PNG 或直接添加到对话）      |
| `3`  | **Git 更改**     | 切换 `staged`（已暂存）、`unstaged`（未暂存）、`untracked`（未跟踪）与 `committed`（已提交）四类视图，执行受版本保护的暂存、取消暂存、提交与丢弃操作 |
| `4`  | **终端（PTY）**  | 运行宿主 Shell 会话，保留有界输出回放窗口，区分只读观察者与持有输入代次的活跃控制者，关闭运行中终端需二次确认                                        |
| `5`  | **浏览器**       | 通过同一 CDP 连接被动流式预览 JPEG 画面，支持 5 分钟滑动租约接管、`renew` 续租、释放输入并触发 `browser_notify_on_handback` 通知                     |
| `6`  | **上下文与共享** | 按上下文分组查看输入 Token 构成、子智能体与保留执行记录，并创建、切换权限或撤销受限分享链接                                                          |

已安装且声明了 `dock-panel` 插槽的前端 ESM 插件会自动追加在面板 `6` 之后。

### 浏览器接管与交还

通过 `browser.mode` 选择 `auto`（首次使用时按需启动本机 Chromium，可用 `browser.executable` 指定路径）、`external_cdp`（配置 `browser.cdp_url` 与可选 `browser.auth`，跨网络目标强制 TLS）或 `disabled`。带有浏览器槽的在线 Envd 设备也会自动注册。

当智能体遇到登录验证或需要人工操作时，在浏览器 Dock 点击**接管**获取 5 分钟滑动输入租约。操作完成后点击**交还**（或租约过期/断连），守护进程立即撤销租约并释放按住的按键，同时向已注册 `browser_notify_on_handback` 的会话投递一条信箱通知（可附带所有者备注）。

### 实时电脑（`/computer`）

配置 `computer.enabled` 与实时多模态模型后，可从 WebUI 侧栏进入**电脑（Live Computer）**独立视图：

- **引导模式（Guide）：** 实时传输屏幕帧并渲染视觉叠加层（点、框、椭圆、箭头、文字标签与虚拟光标），不触发原生键鼠输入。
- **控制模式（Control）：** 启用受授权的桌面交互；点击**交还（Yield）**立即切回引导模式。
- 默认采用文字交互，音频输出为按需开启（WebUI 在此页面不打开麦克风）。
- 实时电脑使用独立的保留检查点头 `thread_computer`，加载 `<config_dir>/computer/AGENTS.md` 与独立 `memory/computer` 文件记忆，并支持通过 `computer.compaction_model` 后台压缩历史。

### 关闭宿主电脑共享（`--no-share-computer`）

以 `owlagent server --no-share-computer` 启动时，守护进程独立禁用主机文件、文件传输、Git、PTY 终端、宿主浏览器、本地桌面工具与实时电脑，同时不影响普通智能体运行。守护进程凭据、SQLite 数据库、CAS 快照与私有对象目录（`auth/`、`blobs/`、`memory/`、`objects/`、`cas/`、`threads/`、`state.db`）始终排除在文件与 Git 控制面之外。

## MCP OAuth、项目信任与独立源 MCP Apps 沙箱

### 延迟 MCP OAuth 与 `.mcp.json` 摘要信任

在 `owlagent.yaml`（或 `mcp/` 目录）中配置 stdio 或 Streamable HTTP MCP 服务器。HTTP 服务端支持显式 OAuth 发现（Protected Resource Metadata、动态客户端注册与 PKCE），令牌独立存放在 `auth/mcp_oauth/<server_id>.json`：

```bash
owlagent mcp list
owlagent mcp probe <server_id>
owlagent mcp login <server_id>
owlagent mcp logout <server_id>

# 按预览 SHA-256 摘要信任项目本地 .mcp.json 声明
owlagent mcp trust <project_id> <server_id> --sha256 <digest>
```

项目根目录中的 `.mcp.json` 声明必须先由所有者核对绑定到规范项目根路径的 SHA-256 摘要后才会启动；声明内容或根路径发生变化时必须重新审批。

### 独立源 MCP Apps 沙箱

开启 `webui.mcp_apps` 并配置明确的服务器白名单后，符合条件的工具调用可在对话中展开交互式 `ui://` 应用：

- 每个 MCP App 加载在无凭据的独立来源下，并嵌套于不透明 `credentialless` iframe（`sandbox="allow-scripts allow-same-origin"`、`referrerPolicy="no-referrer"`）。本地使用独立回环端口；远端部署必须配置不同主机名的独立 HTTPS `public_url` 并置于无凭据反向代理之后。
- 仅显式 JSON-RPC 桥接消息可跨越沙箱边界。工具调用、发送消息、将上下文附加到输入框以及打开外部链接均需所有者逐次确认（**仅允许本次** / **拒绝**）。

## 分段听写（Codex 与音频模型）

在 `owlagent.yaml` 中配置语音听写；听写过程无状态，不创建会话运行，也不落盘音频或转写文本：

```yaml
dictation:
  backend: auto         # auto、model、codex 或 openai_transcribe
  model: null           # 可选显式转写路由
  cleanup_model: null   # 可选文本润色与纠错路由
  context_words: 2000   # 0–10000，附近草稿与上下文词数预算
```

- **WebUI 麦克风分段听写：** 选用 **Codex** 后端时，静音停顿检测会将语音切分为有界 PCM16 WAV 片段，并发（最多 2 路）提交到 `/api/v1/dictation/chunk`。有序实时预览仅保留在当前录音标签页内，失败片段可单独重试。点击停止或**添加到对话**时，调用一次 `/api/v1/dictation/finalize` 进行可选纠错（结合最多 7,168 字节的工作区术语），并精准替换录音开始时记录的选区；若润色失败，仍保留原始转写供编辑。
- **CLI 听写：** 直接转写本地 PCM16 WAV 文件（上限 10 MiB）：`owlagent dictation <pcm16.wav> [--locale <lang>]`。

## 受限分享与访客隔离

在**上下文与共享** Dock 或通过 `POST /api/v1/shares` 可为单个会话（自动包含其异步子任务；协调器同时包含其下属 Worker）或整个项目生成分享链接（`lifetime_hours` 可选 `1`、`24`、`168` 或 `null` 永不过期，默认 24 小时）。开启 `--dangerously-skip-permissions` 时分享功能不可用。

访客打开私密链接（`/share/<share_id>#key=<secret>`）后，系统在 `/api/v1/guest/<share_id>/session` 将密钥兑换为作用域受限的 `HttpOnly; SameSite=Strict` 访客 Cookie。

| 功能或控制面                                         | 所有者 | Prompt 访客          | View 访客 |
| ---------------------------------------------------- | ------ | -------------------- | --------- |
| 查看脱敏消息、读取并下载附件内容与查看运行状态       | 支持   | 支持                 | 支持      |
| 发送消息、即时引导、编辑纯文本共享草稿               | 支持   | 支持                 | 禁止      |
| 语音听写（仅限当前共享范围，不注入宿主术语上下文）   | 支持   | 支持                 | 禁止      |
| 原始工具入参/出参、凭据、文件记忆、侧边对话          | 支持   | 禁止                 | 禁止      |
| 主机文件、Git、PTY、浏览器、实时电脑、Bot、计划任务  | 支持   | 禁止                 | 禁止      |
| 前端 ESM 插件、自定义主题、MCP Apps、运行时诊断      | 支持   | 禁止                 | 禁止      |

### 实时降权与撤销

- 随时通过 `PATCH /api/v1/shares/{share_id}` 在 **View** 与 **Prompt** 之间切换权限（无需更换分享密钥），或通过 `DELETE /api/v1/shares/{share_id}` 立即撤销分享。
- 将根会话移出或移入其他项目时，系统立即清空其输入预测并重新核对在线项目访客权限。
- 守护进程在每次写事务、WebSocket 事件以及最长 5 秒的访客租约窗口内持续复核权限与范围。被降权或撤销的访客会立即失去相应实时权限，而此前已接纳的运行仍会正常结算。

继续阅读[前端 ESM 插件（DeskBot）与主题定制](./app-plugins-and-themes)，了解零构建 WebUI 扩展与主题系统。
