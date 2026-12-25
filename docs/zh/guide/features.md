---
title: OwlAgent Cargo feature 矩阵
description: 按需启用统一入口的 feature，了解每项集成的依赖、导出和宿主绑定。
---

# Feature 矩阵

`owlagent` 的 `default = []`。使用 `default-features = false` 时可用 `core`、`model`、`storage` 和 `harness` 四个基础模块。根据宿主能绑定和授权的资源启用集成。

```toml
# 在 OwlAgent 工作区内使用基础模块和浏览器功能。
owlagent = { path = "crates/owlagent", default-features = false, features = ["browser"] }
```

| 统一入口的 feature | 新增或转发的能力                                                                                   | 宿主提供                                  |
| ------------------ | -------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `acp`              | `harness::subagents::acp`；启用流协议时弱转发到 `stream_protocol::acp`                             | ACP 传输、会话权限和回调                  |
| `browser`          | `harness::browser` 和 CDP 工具                                                                     | 浏览器目录、受限传输与审批策略            |
| `codeact`          | `harness::capability::codeact` 和 `run_code`                                                       | 有界运行时与获准的回调                    |
| `docker`           | `harness::environment::docker`                                                                     | 已固定目标的现有容器                      |
| `e2b`              | `harness::environment::e2b`                                                                        | 已固定目标的现有沙箱                      |
| `envd-client`      | 导出 `envd_client`，转发 Harness 的 `envd`                                                         | EIP 会话、目标和资源权限                  |
| `mcp`              | `harness::mcp`                                                                                     | `McpHost`、传输、工具授权和 Schema 编译器 |
| `mem0`             | `storage::memory::mem0`                                                                            | 受限适配器和记录记忆挂载                  |
| `oauth`            | `model::oauth`                                                                                     | 帐号绑定、租约存储与刷新权限              |
| `otel`             | `harness::otel` 和 OpenTelemetry API                                                               | Provider 句柄和采集策略                   |
| `realtime`         | 双工模型和实时桌面；弱转发到流协议 crate                                                           | 会话、屏幕共享与获准的输入路径            |
| `stream-protocol`  | 导出 `stream_protocol`，提供 AG-UI 与 `DisplayFold`                                                | 面向受众的处理器、持久日志与投递          |
| `prices`           | 导出 `prices`，提供离线价格快照和编译器                                                            | 目录选择与版本固定                        |
| `prices-refresh`   | `prices` 加 HTTP 刷新                                                                              | 刷新调度、HTTP 策略和覆盖规则             |
| `testing`          | 模型和 Harness 的测试夹具模块                                                                      | 脚本输入和测试状态                        |
| `full`             | 恰好包含 `acp,browser,codeact,docker,e2b,envd-client,mcp,mem0,oauth,otel,realtime,stream-protocol` | 按单次运行实际需要绑定能力                |

`acp` 和 `realtime` 只在同时启用 `stream-protocol` 时增加流投影。Envd CDP 隧道需要 `browser,envd-client`。`prices`、`prices-refresh` 和 `testing` 独立于 `full`，需要单独启用。Cargo 的 `--all-features` 会选择指定包的所有 feature。

用 `cargo tree --locked -p owlagent --no-default-features -e normal --format '{p} [{f}]'` 查看正常依赖，追加 `--features realtime` 即可检查弱转发是否保持观察器未启用。feature 统一只改变可用代码，具体运行访问哪些资源由[宿主绑定](./host-runs)决定。
