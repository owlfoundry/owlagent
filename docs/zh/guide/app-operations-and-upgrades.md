---
title: 运维、运行诊断与签名原子升级
description: 通过 systemd、launchd 或 Windows 任务计划托管 OwlAgent，监控运行时内存与 WAL 指标，并执行 Ed25519 验签与自动回滚升级。
---

# 运维、运行诊断与签名原子升级

OwlAgent 可作为用户级常驻服务或前台服务运行，提供不泄露业务数据的运行时诊断面板，并通过 Ed25519 验签、`VACUUM INTO` 快照试运行与自动回滚机制完成原地原子升级。

## 用户级服务托管（`owlagent service`）

使用 `owlagent service` 为指定数据目录注册并管理用户级进程守护：

```bash
# 注册当前平台默认的用户级托管器（systemd-user、launchd 或 windows-task）
owlagent service install
owlagent service start
owlagent service status
owlagent service restart
owlagent service stop
owlagent service uninstall
```

执行 `service install` 时可通过 `--manager detached|systemd-user|launchd|windows-task` 显式指定托管方式：

| 托管方式                 | 启停与恢复行为                                                                                        |
| ------------------------ | ----------------------------------------------------------------------------------------------------- |
| `detached`               | 以独立 stdio 启动后台守护进程，通过鉴权且校验实例 ID 的关停协议停止                                   |
| `systemd-user`（Linux）  | 通过 `systemctl --user` 管理用户单元，启动前清除失败状态，异常退出 2 秒后自动拉起                     |
| `launchd`（macOS）       | 在新 inode 写入 LaunchAgent plist，停止时等待 `bootout` 卸载完成，启动时调用 `bootstrap`/`kickstart`  |
| `windows-task`（Windows）| 注册最小权限的交互式登录计划任务；回滚前禁用任务并结束试运行，完成后恢复预期状态                      |

`service start` 在守护进程通过鉴权状态探活后才返回成功，`service restart` 会进一步校验新的实例 ID。未注册服务时的临时本地启停可使用 `owlagent daemon status|stop|restart`。

对于外部托管形态——包括前台 `owlagent server`（含 tmux）、系统级 `systemd`、容器、包管理器安装以及 `--remote` 远端连接——升级接口均处于**仅检查（check-only）**模式，生命周期变更权归运维人员所有。

### 跨网络部署检查清单

将 `owlagent server` 绑定到非回环地址（如 `--host 0.0.0.0` 或局域网地址）时：

- 通过 `--api-key-file` 或 `OWLAGENT_API_KEY` 提供显式 API 密钥（非回环监听强制要求）。
- 在 `webui.allowed_origins` 中显式配置允许的浏览器来源，并在 TLS 反向代理层保留原始公网 `Host` 头。
- 无需开放主机文件、Git、PTY 与桌面控制时，启动参数添加 `--no-share-computer`。
- 启用 `webui.mcp_apps` 时，为沙箱配置独立域名的 HTTPS `public_url`，并置于无凭据反向代理之后。

## 运行时诊断与 SQLite/WAL 治理

打开 WebUI **设置 → 健康与更新**（`/settings/diagnostics`）即可在不修改运行态的前提下查看守护进程状态与实时运行指标。该页面汇总三组所有者只读接口：

- **`GET /api/v1/status` 与 `GET /api/v1/config/status`：** 二进制版本、通信协议版本、当前活跃运行数及配置校验诊断信息。
- **`GET /api/v1/diagnostics/runtime`（`Cache-Control: no-store`）：** 返回运行时指标快照，不包含业务 ID、凭据、路径、消息正文或连接端点：
  - `process` — 各平台均返回守护进程 `pid` 与 `uptime_seconds`；`rss_bytes`、`virtual_bytes`、`swap_bytes`、`os_threads`、`fd_counts` 以及归属于守护进程 inode 的 `tcp_states` 仅在 Linux 上采集（不可用时返回 `null`）。
  - `components` — 订阅、会话与各子系统的实时对象计数。
  - `sqlite` — 主库大小、WAL/SHM 体积与页面统计信息。

点击诊断页的**刷新**按钮即可重新采样，不触发重连或状态变更。

### 存储与生命周期治理

守护进程内置 SQLite 并启用 WAL 模式、`synchronous=FULL`、新库增量自动整理（incremental auto-vacuum）、单 FIFO 写队列与 8 条只读连接。优雅停机时会在 15 秒预算内排空 HTTP 连接，以 `TRUNCATE` 模式合并 WAL，删除 `runtime.json` 并释放 `daemon.lock`。

在 `owlagent.yaml` 中按会话家族配置自动归档与清理周期：

```yaml
retention:
  inactivity_archive_days: never     # 正整数天数或 never
  archived_delete_days: never        # 正整数天数或 never
  subagent_detail_retention_days: 7  # 到期后裁剪已结算异步子任务回放页，保留执行回执
```

存在活跃运行、未结束的计划任务执行、待审批或待响应交互、未决副作用、活跃保留执行、运行或等待中的目标、未投递信箱消息、非空未发草稿、未办结（open/unresolved）收件箱项、星标或置顶时，对应会话家族受保护不会被自动归档或删除。仅启用但无未结束执行的计划任务不会阻止目标会话自动归档；目标会话归档时，关联计划任务会自动暂停并记录 `paused_reason: target_archived`。每小时维护任务会在相隔至少 1 小时的两次确认且租约空闲后回收未引用的 CAS 快照，异步释放未固定 SDK Blob，并在空闲窗口回收 SQLite 空闲页。

## 签名原子升级（`owlagent update`）

通过命令行或 WebUI（**设置 → 健康与更新**，仅限同源回环请求）校验并应用签名发布：

```bash
# 仅验证签名元数据，不替换文件也不停止守护进程
owlagent update --check

# 应用最新稳定签名发布（优先 R2 镜像，失败自动回退 GitHub）
owlagent update

# 指定统一发布标签或锁定单一源
owlagent update --version v0.4.0 --source github

# 收敛或回滚被中断的预提交升级事务
owlagent update --recover
```

### 信任模型与防降级保护

1. 从 `v0.4.0` 起，根工作区 SDK crates 与 `owlagent` 单二进制在统一的 `vX.Y.Z` 标签与同一个 GitHub Release 下同步发布。升级器优先从 `https://dl.owlfoundry.org/owlagent/` 解析发布（读取 `latest` 指针，或对 `--version vX.Y.Z` 读取 `https://dl.owlfoundry.org/owlagent/vX.Y.Z/`）；未锁定 `--source` 时，若遇传输、兼容性或完整性错误，整体回退至 GitHub Releases 重新验证。GitHub 自动发现通过检查 `release-manifest.json` 资产自动跳过仅含 SDK 的早期版本（`v0.1.0`–`v0.3.0`）。
2. 升级器使用编译进二进制的 Ed25519 公钥（`OWLAGENT_RELEASE_PUBLIC_KEYS`）校验 `release-manifest.json` 原始字节的 `release-manifest.sig` 签名，再核对目标归档的字节长度与 SHA-256。
3. 低于当前安装版本或稳定签名高水位线的版本会被直接拒绝；预发布版本需通过 `--version` 显式指定，且不会推高稳定高水位线。

### 原子替换、`VACUUM INTO` 试运行与自动回滚

```mermaid 带 SQLite 隔离快照试运行与自动回滚的事务升级状态机。
stateDiagram-v2
    [*] --> Prepared: 获取账户与数据目录锁
    Prepared --> Aborted: 已是最新或预检失败
    Prepared --> Stopping: Ed25519 清单与归档验签通过
    Stopping --> Swapping: 空闲守护进程停机，VACUUM INTO 快照就绪
    Swapping --> Trial: 替换可执行文件（POSIX 原子 rename / Windows 移开后移入）
    Trial --> Committed: 试运行通过并提交决策
    Stopping --> RollingBack: 失败或中断
    Swapping --> RollingBack: 失败或中断
    Trial --> RollingBack: 失败或中断
    RollingBack --> RollbackCommitted: 恢复校验通过的旧程序与 SQLite 备份
    Committed --> [*]
    RollbackCommitted --> [*]
    Aborted --> [*]
```

- **隔离与快照：** `owlagent update` 拉起旧可执行文件的独立副本作为唯一事务日志写入方，请求带计划重启标记的空闲实例停机；旧进程关闭全部数据库句柄后，通过 SQLite `VACUUM INTO` 生成完整一致性备份。
- **双模式试运行：** 替换二进制后（POSIX 为同文件系统单次原子 `rename`；Windows 先将旧可执行文件移至备份路径再移入候选文件，期间存在短暂路径空窗，移入失败时尽力恢复旧文件），候选版本执行**冷试运行**（`--probation-oneshot`：数据库迁移、SQLite 完整性校验与 `__codeact-worker --self-test`）或**热试运行**（绑定原回环地址并通过一次性 HTTP 就绪探针后才开放业务流量，并接续未过期的本地浏览器会话）。
- **自动回滚：** 在写入 `Committed` 之前的任何失败都会撤销试运行准入、隔离候选数据库文件（确认无 WAL/SHM/回滚日志残留）、恢复经校验的 SQLite 备份与摘要一致的原可执行文件，并将控制权交还给原托管器。

## 管理固定版本的 Envd 运行时（`owlagent envd`）

安装、检查或启停与当前 OwlAgent 版本精确绑定的本地 `a13n-envd` 运行时：

```bash
owlagent envd update   # 直接从上游 GitHub Releases 下载所 pin 的 a13n-envd 并按内置大小与 SHA-256 校验
owlagent envd status   # 查看已安装版本、要求版本、来源与在线设备
owlagent envd start
owlagent envd check
owlagent envd stop
```

`owlagent envd update`（及 `POST /api/v1/envd/reinstall`）直接从上游 `converge-ai-labs/agent-foundation` GitHub Releases 下载当前 OwlAgent 版本所 pin 的兼容 `a13n-envd` 构建（不经过 OwlFoundry R2 镜像归档），以签名 `owlagent` 二进制内嵌的归档大小与 SHA-256 为信任锚，校验暂存文件的 `--version` 后原子更新托管二进制，不会覆盖用户显式配置的 `envd.binary`。

本地沙箱隔离通过 `envd.sandbox.mode` 配置（默认 `restricted`，可选 `filesystem` 或 `disabled`）。请求 `sandbox` 配置文件时，守护进程先探测宿主能力，无法满足隔离要求时直接拒绝而不降级为 Direct Local。远端设备则可通过 `a13n-envd connect` 发起反向 EIP v1 WebSocket 配对，并在核对验证码后接入。
