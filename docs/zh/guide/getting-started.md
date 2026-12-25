---
title: OwlAgent 快速入门
description: 在本地构建和测试 OwlAgent Rust 工作区，了解已落地的运行时能力、SDK feature 以及待实现的模块边界。
---

# 快速入门

OwlAgent 是一个面向宿主应用的进程内 Rust 智能体 SDK 与执行框架工作区。

## 构建与测试工作区

在[源码仓库](https://github.com/owlfoundry/owlagent)根目录运行：

```sh
cargo check --workspace --all-features --locked
cargo test --workspace --no-default-features --locked
cargo test --workspace --all-features --locked
```

仓库内置的工具链配置会选用支持 Rust 2024 edition 的版本。`owlagent` 入口 crate 提供可选 feature：`oauth`、`realtime`、`testing`、`envd-client`、`stream-protocol`、`browser`、`docker` 和 `e2b`。`full` 一并启用除 `testing` 以外的这些 feature。

## 在已有容器或沙箱中运行工具

启用 `docker` 或 `e2b` feature，将 `owlagent::harness::environment` 下的 `DockerEnvironmentSource` 或 `E2bEnvironmentSource` 绑定到环境挂载。宿主提供完整目标 ID、命名空间和预期的运行代次。E2B 沙箱须处于运行状态，并明确设置 `lifecycle.autoResume: false`。目标的生命周期由宿主管理。

使用前台 Shell 时，提供 POSIX Shell 可执行文件的绝对路径和参数前缀。启用 Files 和 Copy 时，提供目标内可信 Python 3 的绝对路径。上游启动命令的接口无法原子校验运行代次，因此宿主须确保目标在授权期间不重启、不被替换。

启用 `envd-client` 后，将 `owlagent::harness::environment::envd::Envd` 绑定到挂载点，即可在获授权的 EIP v1 Session 中执行操作。

启用 `browser` 后，注册 `BrowserUseCapability`，并通过 `RunBindings::with_browsers` 传入宿主构建的 `BrowserCatalog`。同时启用 `envd-client` 时，可用 `EnvdSource` 接入获授权的 CDP 隧道。`realtime` 独立启用 Live Desktop；再启用 `stream-protocol` 即可通过 `overlay_custom_event` 投影桌面叠加层。

## 启用 OpenTelemetry

启用 `otel` feature 后，通过 `HarnessBuilder::otel` 注册一份 `owlagent::harness::otel::OtelConfig`。使用 `with_tracer_provider` 传入宿主的 tracer provider，并将 `trace_level` 设为 `Some(TraceLevel::Verbose)`；使用 `with_meter_provider` 传入 meter provider，并将 `metrics` 设为 `Some(MetricsLevel::Standard)`。两路信号默认关闭。设置 `read_env` 可在构建时读取环境变量，显式配置优先。

生产环境应使用非阻塞遥测回调和有界批量 span processor。导出器的配置、刷新和关闭由宿主管理。默认只记录结构；用 `CapturePolicy` 明确允许安全来源，用 `RunBindings::with_otel_content_limit` 收窄单次运行的采集范围。为独立调度的子运行传入 `RunBindings::with_otel_link`，即可按 operator 请求中的 `otel_link` 关联父工具。

## 已实现能力

- **`owlagent-core`**：类型化的线程、分支谱系、运行与调用标识；规范化多模态消息与历史/边界校验；用量累计、上下文度量与目录计价。
- **`owlagent-storage`**：私有续跑状态存储 `StateBlobStore`、不可变对象存储 `ObjectStore`（`owlagent-object://obj_*`），以及内存和本地目录参考实现。
- **`owlagent-model`**：路由绑定的 `ModelProfile` 与 `ProviderCatalog`、规范化请求投影 `prepare`、拉取式 `ModelStream`、OpenAI Responses（HTTP/WebSocket）与 Chat Completions、Anthropic Messages、Google GenerateContent（GLA 与 Vertex）、回退与自愈包装、可选的 `oauth` 令牌刷新轮转、可选的 `realtime` 全双工会话，以及 `testing` 测试模型。
- **`owlagent-envd-client`**：覆盖 HTTP、WebSocket 与 stdio 传输的 EIP v1 客户端，内置 schema 校验与有界流式传输。
- **`owlagent-harness`**：`HarnessBuilder` 与 `Agent` 组合、能力生命周期、`RunDriver` 与 `HarnessRunStream`、用量恢复与上报、`BoundarySink` 检查点/恢复/分叉/撤回/压缩、工具注册/权限/风控评审/对象引用/延迟审批与外部工具/`ThreadOrdering`、严格运行中干预（Immediate Steering），以及 `testing` 测试宿主。
- **`owlagent-stream-protocol`**：AG-UI 1.0 类型、Harness 公开事件投影、流校验和自定义事件分片。

## 待实现边界

以下模块边界已保留公开入口，供后续阶段实现：

- `owlagent-storage::memory`（`FileMemoryStore` 与 `RecordMemoryStore`）
- `owlagent-harness::subagents`（子运行与子智能体快照）

阅读[架构](architecture.md)，了解八个 crate 的职责划分。
