---
title: 宿主绑定的 OpenTelemetry 观测
description: 注入追踪和指标 Provider，控制采集内容，查看真实运行和工具 span。
---

# 可观测性

将一次运行关联到现有请求的追踪链路。启用 `otel`，由宿主提供追踪 Provider、父级 `Context`、可公开的会话标识、导出器和采样策略。OpenTelemetry 的 API 类型可从 `owlagent::harness::otel::api` 导入。

## 在构建前绑定 Provider

从已设定计价策略的构建器开始。分别设置追踪详细程度与内容采集范围，每次运行再传入父上下文：

```rust
use owlagent::harness::otel::{OtelConfig, TraceContent, TraceLevel};

let mut otel = OtelConfig::default().with_tracer_provider(host_tracer_provider);
otel.trace_level = Some(TraceLevel::Verbose);
otel.trace_content = Some(TraceContent::Standard);
let agent = builder.otel(otel).build()?;
let bindings = bindings
    .with_otel_parent(parent_context)
    .with_otel_session_id("review-session-42");
let result = agent.run((), input, bindings, Default::default()).await?;
```

在父链路下查找 `harness.run`，实际调用工具时还会产生 `execute_tool`。`Standard` 和 `Full` 允许记录长度受限的 `session.id`，未指定时可使用有效的会话线程 ID。该标识不作为指标维度。需要指标时通过 `with_meter_provider` 注入 Provider，并把 `metrics` 设为 `Some(MetricsLevel::Standard)`。

```mermaid 宿主提供上下文与 Provider，采集策略限制可导出的内容。
flowchart TD
    H[父上下文] --> R[运行 span]
    R --> C[采集策略]
    C --> E[宿主导出器]
```

## 解读模型与审批信号

- **首块延迟（TTFT）：** `gen_ai.response.time_to_first_chunk` 记录收到首个非空公开内容块或完整值所需的秒数。元数据、用量和私有重放帧不会提前结束计时。
- **推理用量：** `gen_ai.usage.reasoning.output_tokens` 记录模型报告的数量，包括零。模型未报告时省略该属性。
- **审批决策：** 已接纳的审查和审批决定使用固定标签，不包含理由、参数或审批人身份。

::: warning 导出边界
`TraceContent::None` 会关闭会话关联。需要采集内容时，用 `CapturePolicy` 逐项开放已确认安全的字段。凭据、私有推理和检查点字节应留在宿主内部。确认持久化仍要检查提交回执。
:::

下一步：[生成面向用户的事件流](./stream-and-display)。
