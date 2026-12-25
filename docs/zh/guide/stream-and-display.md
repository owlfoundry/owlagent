---
title: AG-UI 1.0 事件流与可续接的 DisplayFold
description: 记录处理后的 OwlAgent 观察事件，使用获授权的快照及严格后缀恢复稳定展示。
---

# 流与展示

用户重连后恢复工具进度，无需再次执行工具。启用 `stream-protocol`，由宿主提供 `DisplayIdentity`、对同一受众回放结果稳定的 `AguiEventProcessor` 和事件日志。下例用 `futures-util` 消费文本智能体的事件流。

## 先筛选，再入库

```rust
use futures_util::StreamExt;
use owlagent::stream_protocol::HarnessAguiStreamObserver;

let mut observer = HarnessAguiStreamObserver::new(
    display.thread.clone(), display.run.clone(),
).with_processor(audience);
let mut stream = agent.stream((), input, bindings, Default::default());
let (mut frames, mut calls) = (Vec::new(), Vec::new());
while let Some(item) = stream.next().await {
    let batch = observer.observe(&item)?;
    frames.extend(batch.durable);
    calls.extend(batch.associations);
}
observer.finish()?;
```

示例用两个向量收集结果。实际服务应为处理后的每个持久帧连续编号，并在同一位置保存 `FrameCorrelation`。按工具调用 ID 将 `ToolCallStart` 与对应的关联记录配对。一条观察事件可能产生多个帧，不能把来源水位当成帧序号。临时事件只发给在线用户。

```mermaid 观察器按受众筛选事件，再写入该受众的日志。
flowchart TD
    S[运行事件流] --> A[受众处理器]
    A --> J[持久日志]
    A --> L[仅实时投递]
    J --> F[DisplayFold]
```

## 展示结构化工具处置状态

在 AG-UI 的 `TOOL_CALL_RESULT` 中读取 `metadata["owlagent.tool_outcome"]`，无需解析结果文案。`DisplayFold` 会在工具调用条目中保留以下状态：

| 工具处置                       | `owlagent.tool_outcome` | `ItemStatus` | `data.result_outcome` |
| ------------------------------ | ----------------------- | ------------ | --------------------- |
| `Denied`：权限、审查或审批拒绝 | `denied`                | `Failed`     | `denied`              |
| `Skipped`：调用未运行          | `skipped`               | `Completed`  | `skipped`             |

在展示层结合状态和处置值区分「跳过」与正常完成。对同一工具回复，后续消息快照可以替换内容；只要没有冲突，已接受的处置值会保留。完整回放、快照续接以及 `StreamConsumer::messages()` 会得到相同的处置值。

## 从快照之后的第一帧续接

假设 `prefix` 已按从 1 开始的序号处理完前 `n` 个持久帧。将 `prefix.snapshot()` 和日志水位一起保存。重连时，宿主根据可信数据构造 `expected: ResumeExpected`：身份、水位、仍保留的水位帧和关联记录、当前时间及内容可用性。下例中的 `suffix` 从 `n + 1` 开始，每项是 `(u64, Event, FrameCorrelation)`。

```rust
use owlagent::stream_protocol::display::{DisplayFold, FramePosition};

let snapshot = prefix.snapshot();
let mut restored = DisplayFold::new(display.clone());
restored.resume(snapshot, expected)?;
for (position, frame, correlation) in suffix {
    restored.apply(FramePosition::Durable(position), frame, &correlation)?;
}
```

将 `restored.items()` 与不中断处理的结果对比。即使保存快照时工具尚在执行，恢复后的条目 ID、顺序、状态和内容也应一致。受众、生产者实例、处理器版本或保留策略版本不匹配时拒绝恢复。预期身份必须由宿主提供，不能从待验证的快照中读取。

后继运行接续延后任务时，用 `with_prior_calls` 补入尚未答复的调用关联。`realtime` 和 `acp` 各自增加可选投影。下一步：[从宿主检查点恢复执行](./host-runs)。
