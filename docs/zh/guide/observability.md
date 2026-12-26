---
title: 通过宿主提供的 OpenTelemetry 观测 OwlAgent
description: 为 Rust 智能体接入追踪和指标提供者，配置采集范围，并解读延迟和审批信号。
---

# 可观测性

用 OpenTelemetry 看清一次运行把时间花在了哪里：准备请求、等待供应商、审查工具，还是执行工具。启用 `otel` 特性。宿主配置追踪与指标提供者、采样器和导出器；Harness 执行时通过这些提供者生成 span 和指标。

## 接入服务已有的提供者

构建智能体前安装 `OtelConfig`。每次运行通过 `RunBindings` 传入显式父上下文和会话 ID，就能把运行关联到接纳它的 API 请求或后台任务。OpenTelemetry 的 trait 与 `Context` 可从 `owlagent::harness::otel::api` 导入，确保使用与 SDK 一致的 API 类型。

下面的生产起步配置导出 span 结构与低基数指标，并可选是否带上获准的会话标识。两种模式都沿用默认 `CapturePolicy`，不采集内容。

```rust
use owlagent::harness::otel::{
    MetricsLevel, OtelConfig, TraceContent, TraceLevel,
    api::{
        Context,
        metrics::MeterProvider,
        trace::{Tracer, TracerProvider},
    },
};
use owlagent::{Agent, RunBindings};

fn instrumented_agent<T, M>(
    tracer: T,
    meter: M,
    correlate_sessions: bool,
) -> Result<Agent, owlagent::BuildError>
where
    T: TracerProvider + Send + Sync + 'static,
    T::Tracer: Send + Sync + 'static,
    <T::Tracer as Tracer>::Span: Send + Sync + 'static,
    M: MeterProvider + Send + Sync + 'static,
{
    let mut config = OtelConfig::default()
        .with_tracer_provider(tracer)
        .with_meter_provider(meter);
    config.trace_level = Some(TraceLevel::Verbose);
    config.metrics = Some(MetricsLevel::Standard);
    config.trace_content = Some(if correlate_sessions {
        TraceContent::Standard
    } else {
        TraceContent::None
    });
    Agent::builder("review").otel(config).build()
}

fn request_context<'a>(
    bindings: RunBindings<'a>,
    parent: Context,
    session_id: &str,
) -> RunBindings<'a> {
    bindings
        .with_otel_parent(parent)
        .with_otel_session_id(session_id)
}
```

请求到来时调用 `agent.run(input).host(request_context(...))`，然后在传入的父追踪下面查找 `harness.run`。服务继续负责采样、批量导出和提供者关闭。对于独立异步子任务，可将经授权的父 span 上下文交给 `with_otel_link` 来连接两条追踪，并对子任务单独设置会话策略。

```mermaid
flowchart LR
    R[API 或任务上下文] --> H[Harness 运行 span]
    H --> A[模型尝试与工具 span]
    A --> T[宿主追踪提供者]
    H --> M[宿主指标提供者]
    T --> E[配置的导出器]
    M --> E
```

## 分开配置追踪级别和内容披露

`TraceLevel` 决定是否生成 span，`TraceContent` 决定允许附带的内容类别，`CapturePolicy` 在该上限内选择具体值。`MetricsLevel` 独立控制指标。每种信号还需要配置对应的提供者。

| 服务策略             | `TraceLevel` | `TraceContent` | `MetricsLevel` | `CapturePolicy`                                  |
| -------------------- | ------------ | -------------- | -------------- | ------------------------------------------------ |
| 生产链路与耗时       | `Verbose`    | `None`         | `Standard`     | 默认，只看链路结构和耗时                         |
| 关联请求与会话的排查 | `Verbose`    | `Standard`     | `Standard`     | 默认，用可安全披露的会话 ID 做分组               |
| 定向排查安全结果     | `Verbose`    | `Standard`     | `Standard`     | 显式列出安全的顶层公开标量字段                   |
| 短期定向排查工具     | `Verbose`    | `Full`         | `Standard`     | 用精确工具名、字段和字节上限，并配置隔离的导出器 |
| 只看指标的运营看板   | `Off`        | `None`         | `Standard`     | 默认，仅注入指标提供者                           |

`session.id` 用最多 256 字节的不透明标识。`Standard` 和 `Full` 在未传入标识时可回退到有效的线程 ID。某次请求无需会话关联或内容采集时，选 `None`。处理更敏感的文档时，可用 `with_otel_content_limit` 单独收紧该运行的采集范围。

```rust
use owlagent::{
    RunBindings,
    harness::otel::{CapturePolicy, OtelConfig, TraceContent},
};

fn capture_public_status(config: &mut OtelConfig) {
    config.capture = CapturePolicy {
        public_output_fields: vec!["status".into()],
        ..Default::default()
    };
}
fn private_run(bindings: RunBindings<'_>) -> RunBindings<'_> {
    bindings.with_otel_content_limit(TraceContent::None)
}
```

使用示例清单前，确认智能体的输出契约已经公开 `status`。优先配置字段清单，避免采集自由文本。确认导出器及其受众可以留存哪些数据之前，保持提示、指令、工具参数和输入媒体采集关闭。如果要为某个工具启用 `Full`，先配置精确字段和字节上限，审查脱敏样本后再扩大范围。

如果运维需要通过环境变量控制部署，构建前设 `read_env = true`。变量是 `OWLAGENT_TRACE_LEVEL`、`OWLAGENT_TRACE_CONTENT` 和 `OWLAGENT_METRICS`，取值为枚举名的小写形式。Rust 中显式配置的值优先，包括 `Off`。

## 按时间线解读追踪

| 信号                                                            | 使用方式                                                                       |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| `harness.run`                                                   | 外层运行 span。展开可看到准备、模型尝试和工具执行的上下文。                    |
| `harness.prepare`                                               | 组装输入和准备下一操作的时间。耗时占比高时，检查绑定的上下文来源。             |
| `agent.attempt` 和 `gen_ai.chat`                                | 模型尝试及实际派发的供应商请求。用它们区分被拒绝的尝试、供应商延迟和后续重试。 |
| `execute_tool`                                                  | 实际调用工具的时间。模型请求工具时，在模型尝试之后查看相应 span。              |
| `harness.review_arguments`                                      | 参数审查；与实际执行工具的耗时分开。                                           |
| `harness.replace_model`、`harness.compact`、`harness.read_file` | 模型恢复、上下文压缩和文件／媒体工作。主请求以外开销较大时，分别排查。         |

在 `gen_ai.chat` 上，`gen_ai.response.time_to_first_chunk` 以秒计，到首个非空公开内容片段或一次性值为止。结合供应商 span 总耗时，可以区分首段输出慢和整个流较长。`gen_ai.usage.reasoning.output_tokens` 保存供应商报告的计数，包括明确的零；没有证据时不填。它们是 **span 属性**。用量记录和账单以[用量账本](./usage-and-pricing)为准。

已接纳的审批和审查决策通过 `owlagent.approval.decision` 事件记录有界 `decision` 标签：`allow`、`ask`、`deny` 或 `approve`。可用标签定位决策点，同时避免导出审查者身份、参数和自由文本理由。确需详细信息时，从宿主记录按权限读取。

## 搭建运营看板

指标使用 `owlagent-harness` 埋点范围。按粗粒度维度查看分布，避免请求量上升时看板被高基数拖累：

| 指标                                  | 类型与单位           | 分组方式     |
| ------------------------------------- | -------------------- | ------------ |
| `owlagent.harness.run.active`         | 可增减计数器，运行数 | 服务资源属性 |
| `owlagent.harness.run.duration`       | 直方图，秒           | `outcome`    |
| `owlagent.harness.run.model_attempts` | 直方图，尝试次数     | `outcome`    |
| `owlagent.harness.operation.duration` | 直方图，秒           | `kind`       |

结果分为 `completed`、`failed`、`cancelled` 和 `suspended`。按 `provider_request`、`tool` 或 `review_arguments` 等操作类型查看高分位耗时，避免把 Run、用户、会话和工具名称当指标维度。例如，总耗时变长而供应商延迟稳定时，先看工具与准备阶段的分布，再考虑修改模型配置。如果在途运行增加而耗时变化不明显，去宿主检查待处理输入、任务和清理工作。

### 验证上线配置

1. 在已知的宿主父上下文下发起一个简短、非敏感的请求。检查追踪拓扑，并确认生产配置选用 `None` 时不带会话标识和工具名。
2. 查看一次包含工具调用的请求。供应商和工具 span 对应不同阶段的延迟；分别对照 `provider_request` 和 `tool` 耗时直方图。
3. 请求结束后，确认 `run.active` 回到测试前的值，且耗时样本按终态 `outcome` 分组。若还测试了计价，另查宿主用量账本。

### 排查信号缺失或不完整

1. 没有 span 时，检查 Cargo 特性、追踪提供者、`TraceLevel` 和采样器。若 `harness.run` 成为独立根 span，确认该请求将上下文传给了 `with_otel_parent`。
2. 没有指标时，检查指标提供者、`MetricsLevel` 和导出器采集间隔。关闭追踪后仍可单独开启指标。
3. 恢复工作时查看[宿主检查点日志](./host-runs)和执行回执。遥测负责定位运行，宿主记录负责确认真实提交状态。
