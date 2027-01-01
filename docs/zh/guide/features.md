---
title: OwlAgent Cargo 功能矩阵
description: 按需启用 Cargo 功能，了解每项集成的依赖、导出和宿主绑定。
---

# Cargo 功能矩阵

先从宿主需要的最小功能集开始。`default = []` 已提供 `core`、`model`、`storage` 和 `harness`。后端服务可直接绑定自己的模型、工具和检查点提交端。用[功能选配器](/zh/#features)生成依赖声明。

## 按应用选择组合

| 场景                                     | 功能                                | 选择依据                             |
| ---------------------------------------- | ----------------------------------- | ------------------------------------ |
| 本地函数和在线模型                       | 基础包                              | 已含四种文本适配器                   |
| 离线测试                                 | `testing`                           | 提供可复现的模型和宿主测试组件       |
| [编码 CLI](./app-cli-agent)              | `prices-refresh`                    | 提供价格缓存，包含离线价格           |
| [带实时界面的服务](./app-hosted-service) | `stream-protocol`、`prices-refresh` | 投影界面事件，按更新后的价格估算费用 |

Cargo 会合并依赖方请求的功能。测试专用的 `testing` 放在 `[dev-dependencies]` 里。需要同时编译 12 项运行时集成时选 `full`，价格和测试功能按需另加 `prices` 或 `prices-refresh`、`testing`。

## 接入 Envd 浏览器

已有获准使用 CDP 隧道的 EIP v1 会话时，同时启用两个功能：

```toml
[dependencies]
owlagent = { version = "0.4", default-features = false, features = ["browser", "envd-client"] }
```

```rust
use owlagent::{
    envd_client::tunnel::BrowserSlot,
    harness::browser::EnvdBrowserSource,
};

fn cdp_source(tunnel: BrowserSlot) -> EnvdBrowserSource {
    EnvdBrowserSource::new(tunnel, None)
}
```

`browser` 提供 CDP 工具，再启用 `envd-client` 即可使用 `EnvdBrowserSource`。宿主传入获准的隧道，并为本次运行绑定浏览器访问范围。

```mermaid 两项功能共同启用隧道适配器，实际访问由宿主授权。
flowchart TD
    B[browser] --> A[EnvdBrowserSource]
    E[envd-client] --> A
    A --> C[浏览器目录]
```

## 功能对照表

| 统一入口的 feature | 新增或转发的能力                                                                                   | 宿主提供                                  |
| ------------------ | -------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `acp`              | `harness::subagents::acp`；启用流协议时弱转发到 `stream_protocol::acp`                             | ACP 传输、会话权限和回调                  |
| `browser`          | `harness::browser` 和 CDP 工具                                                                     | 浏览器目录、受限传输与审批策略            |
| `codeact`          | `harness::capability::codeact` 和 `run_code`, `run_program`                                        | 有界运行时与获准的回调                    |
| `docker`           | `harness::environment::docker`                                                                     | 已固定目标的现有容器                      |
| `e2b`              | `harness::environment::e2b`                                                                        | 已固定目标的现有沙箱                      |
| `envd-client`      | 导出 `envd_client`，转发 Harness 的 `envd`                                                         | EIP 会话、目标和资源权限                  |
| `mcp`              | `harness::mcp`                                                                                     | `McpHost`、传输、工具授权和 Schema 编译器 |
| `mem0`             | `storage::memory::mem0`                                                                            | 受限适配器和记录记忆挂载                  |
| `oauth`            | `model::oauth`                                                                                     | 帐号绑定、租约存储与刷新权限              |
| `otel`             | `harness::otel` 和 OpenTelemetry API                                                               | Provider 句柄和采集策略                   |
| `realtime`         | 双工模型和实时桌面；弱转发到流协议 crate                                                           | 会话、屏幕共享与获准的输入路径            |
| `stream-protocol`  | 导出 `stream_protocol`，提供 AG-UI 与 `DisplayFold`                                                | 面向受众的处理器、持久日志与投递          |
| `prices`           | 用 `bundled_prices()` 和 `genai-prices` 0.4.1 离线估价                                             | 目录选择与版本固定                        |
| `prices-refresh`   | `prices` 加 `PriceCache`，默认缓存一小时                                                           | 刷新调度、HTTP 策略和覆盖规则             |
| `testing`          | 模型和 Harness 的测试夹具模块                                                                      | 脚本输入和测试状态                        |
| `full`             | 恰好包含 `acp,browser,codeact,docker,e2b,envd-client,mcp,mem0,oauth,otel,realtime,stream-protocol` | 按单次运行实际需要绑定能力                |

## 验证依赖隔离

在 OwlAgent 仓库根目录执行以下命令：

```bash
cargo tree --locked -p owlagent --no-default-features -e normal --format '{p} [{f}]'
cargo tree --locked -p owlagent --no-default-features --features realtime -e normal --format '{p} [{f}]'
```

对比依赖图。`realtime` 和 `acp` 采用弱转发，单独选中 `stream-protocol` 才会引入流协议包。把第二条命令改成 `--features realtime,stream-protocol`，即可看到新增依赖。

下一步：[绑定运行权限](./host-runs)。
