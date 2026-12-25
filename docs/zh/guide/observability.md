---
title: 宿主绑定的 OpenTelemetry 观测
description: 注入追踪和指标 Provider，控制采集内容，查看真实运行和工具 span。
---

# 可观测性

**Feature：**`otel`。OwlAgent 通过 `harness::otel::api` 导出 OpenTelemetry API 类型。Provider、导出器、采样和采集策略由宿主配置。构建 Agent 前为 builder 设置 `OtelConfig`：

```rust
use owlagent::harness::otel::{OtelConfig, TraceLevel};

let mut otel = OtelConfig::default().with_tracer_provider(host_tracer_provider);
otel.trace_level = Some(TraceLevel::Verbose);
let agent = builder.otel(otel).build()?;
```

需要指标时，通过 `with_meter_provider` 添加 meter 并选择指标级别。使用 `RunBindings::with_otel_parent` 接入已有的宿主追踪上下文。先采集元数据，再用 `CapturePolicy` 和选定的 `TraceContent` 级别为目标端逐项开放获准的字段。库只依赖 API，宿主可选择 OpenTelemetry SDK 或其他 Provider 实现。

## 验证观测链路

外层运行查看 `harness.run`，实际工具执行查看 `execute_tool`。追踪和指标用于运维观测。费用以[用量快照](./usage-and-pricing)核对，持久提交以宿主[检查点凭据](./host-runs)核对，用户端进度通过 [AG-UI](./stream-and-display)查看。`full_host` 注入计数 tracer 检查运行和工具 span，无需导出器或全局 Provider。
