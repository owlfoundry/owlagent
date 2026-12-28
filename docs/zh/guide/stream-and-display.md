---
title: 在 Rust 中接入 AG-UI 事件流和可恢复界面
description: 按受众投影 OwlAgent 运行事件，记录持久帧，并在断线重连后恢复界面。
---

# 事件流与界面

启用 `stream-protocol`，把运行转换成聊天或工具进度界面可消费的 AG-UI 1.0 事件。Harness 负责执行，`AguiObserver` 投影并过滤事件，`DisplayFold` 把投影后的事件流折叠成界面条目和补丁。宿主校验查看权限、保存持久记录，并通过应用选择的传输方式交付事件。

## 先投影，再交付

只展示根运行时，用 `AguiObserver::single_run`；需要把内联子运行也展示给同一受众时，用 `AguiObserver::run_tree`。消费首个源事件前安装 `AguiEventProcessor`。同一日志使用稳定的处理策略：按实体判断可见性，再通过内容回调过滤可以渲染的值。

以下示例依赖 `futures-util`，接受一个面向当前受众的处理器。两个回调由宿主对接存储与分发。在宿主任务里持续消费事件流，单个查看者断开时保持该任务运行。任务持有 `RunStream`，释放它会请求取消。`finish()` 检查流中是否包含根运行的终止事件。

```rust
use futures_util::StreamExt;
use owlagent::stream_protocol::{
    AguiEventProcessor, AguiObserver,
    correlation::CallAssociation,
    display::{DisplayIdentity, FrameCorrelation},
    wire::Event,
};
use owlagent::{Agent, RunBindings, RunInput};

type Failure = Box<dyn std::error::Error + Send + Sync>;

async fn drain(
    agent: &Agent,
    input: RunInput,
    bindings: RunBindings<'_>,
    display: &DisplayIdentity,
    audience: impl AguiEventProcessor + Send + Sync + 'static,
    mut append_batch: impl FnMut(
        Vec<(Event, FrameCorrelation)>,
        Vec<CallAssociation>,
    ) -> Result<(), Failure>,
    mut send_live: impl FnMut(Event),
) -> Result<(), Failure> {
    let mut observer = AguiObserver::run_tree(display.thread.clone(), display.run.clone())
        .with_processor(audience);
    let mut stream = agent.run(input).host(bindings).stream();
    while let Some(source_event) = stream.next().await {
        let batch = observer.observe(&source_event)?;
        let rows = batch
            .durable
            .into_iter()
            .map(|frame| {
                let call = match &frame {
                    Event::ToolCallStart { tool_call_id, .. } => batch
                        .associations
                        .iter()
                        .find(|entry| entry.tool_call_id == *tool_call_id)
                        .cloned(),
                    _ => None,
                };
                (
                    frame,
                    FrameCorrelation {
                        call,
                        ..Default::default()
                    },
                )
            })
            .collect();
        append_batch(rows, batch.associations)?;
        for event in batch.transient {
            send_live(event);
        }
    }
    observer.finish()?;
    Ok(())
}
```

`append_batch` 是应用侧接口：给每个持久帧分配连续位点，从 `1` 开始，并在同一事务保存事件、关联信息与调用关联记录。提交成功后再向查看者发布持久帧。示例把普通工具调用的起始帧与 `CallAssociation` 配对；对于分片，仅在最后一片附带关联，中间片使用空关联。除了线上调用 ID，还应保留源运行和调用键。如果应用使用请求键或带作用域的内容引用，也一并装入 `FrameCorrelation`。

`batch.watermark` 是**源事件**序号。一个源事件可能生成若干持久帧，每帧各有自己的**日志**位点。界面重放使用日志位点。

进入 `append_batch` 时，`observe` 已推进序号。提交结果不明时，在 `append_batch` 内部保留原批次并对账，确认写入成功后再返回 `Ok`。返回 `Err` 会结束消费循环并释放事件流；观察器无法重放同一个源事件。

瞬时帧按尽力交付方式转发，例如工具进度、浏览器人工接管通知、桌面叠加层。需要交给 `DisplayFold` 处理时，调用 `apply(FramePosition::Transient, event, &FrameCorrelation::default())`。历史只保存持久帧，重连时以持久帧的日志位点为准。

```mermaid
flowchart LR
    R[宿主持有的运行流] --> A[受众处理器]
    A --> J[持久日志]
    A --> L[实时更新]
    J --> F[界面折叠与快照]
    F --> V[查看者]
    L --> V
```

## 展示工具处置结果

`TOOL_CALL_RESULT.metadata["owlagent.tool_outcome"]` 携带结构化处置结果。`DisplayFold` 将它投影到对应工具条目的 `data["result_outcome"]`。

| 元数据    | 界面 `ItemStatus` | 推荐标签             |
| --------- | ----------------- | -------------------- |
| `denied`  | `Failed`          | 策略、审查或审批拒绝 |
| `skipped` | `Completed`       | 已跳过               |

给已结束的条目加标签时读取结构化字段。后续消息快照可以更新显示内容，已确认的处置结果继续关联原调用。

## 断线后恢复界面

每个授权视图维护一个 `DisplayFold`。按 `FramePosition::Durable(n)` 应用已提交的帧，成功时可得到界面补丁。在已知提交位点调用 `prefix.snapshot()`，把快照和当时的日志位点一起保存。`DisplayIdentity` 将快照位点绑定到线程、运行、生产者实例、受众、处理器版本和留存策略版本。

重连时，从宿主存储查找授权视图和对应检查点，使用查到的标识和位点作为预期值。内容校验回调按当前受众和留存策略解析引用。下例从快照位点之后的第一帧开始恢复。

```rust
use owlagent::stream_protocol::{
    display::{
        ContentAvailability, ContentRef, DisplayError, DisplayFold, DisplayIdentity,
        DisplaySnapshot, FrameCorrelation, FramePosition, ResumeExpected,
    },
    wire::{Event, Timestamp},
};

fn reconnect(
    identity: &DisplayIdentity,
    committed_position: Option<u64>,
    snapshot: DisplaySnapshot,
    now: Timestamp,
    content: &dyn Fn(&ContentRef) -> ContentAvailability,
    suffix: impl IntoIterator<Item = (u64, Event, FrameCorrelation)>,
) -> Result<DisplayFold, DisplayError> {
    let mut restored = DisplayFold::from_snapshot(
        snapshot,
        ResumeExpected {
            identity,
            watermark: committed_position,
            watermark_frame: None,
            now,
            content,
        },
    )?;
    for (position, event, correlation) in suffix {
        restored.apply(FramePosition::Durable(position), event, &correlation)?;
    }
    Ok(restored)
}
```

从 `n + 1` 开始读取后缀（初始状态从 `1` 开始），追到最新已提交位点，再无缝订阅新提交的帧。`DisplayFold` 会校验位点连续性。标识、回放证据或必需内容校验失败时，获取新的兼容快照，或从授权日志重建。可选内容已经不可用时，显示附件不可用。如果传输层有意重发快照位点对应的帧，把日志中的原始事件和关联传给 `watermark_frame`，由 `DisplayFold` 根据保留的证据核对是否为同一帧。

长时间运行的界面可以调用 `DisplayFold::export_paged_snapshot`：多次导出复用不可变的封存页，只复制仍可修改的尾部。将 `PagedDisplaySnapshot` 与受众和日志切点一同保存，再用 `DisplayFold::from_paged_snapshot` 和相同的 `ResumeExpected` 校验恢复。通过 `SealedDisplayPage::verify()` 可单独校验每页的序号范围、摘要和内容清单。恢复时仍需校验完整快照。传输层需要平铺格式时，用 `into_snapshot` 将其展开。

## 跨运行继续执行

查看者重连用 `DisplayFold::resume`；延后执行通过 [`Agent::resume`](./host-runs) 使用新的宿主绑定继续。把待审批和待输入状态与宿主执行记录一起保存，单独接回这部分界面。普通前端工具轮次通过 `RunAgentInput.messages` 提交消息；仅等待供应商的运行由宿主的供应商集成继续。

要让后继运行为尚未答复的工具调用补上结果，先查找已向同一受众发布的调用关联，在首次观察前交给 `AguiObserver::with_prior_calls`，从而保留原线上调用 ID。如果新的 `DisplayFold` 直接收到承接的结果而没有新的起始帧，在该结果的日志位点附上原 `FrameCorrelation.call`，并把原来公开的工具名填入 `FrameCorrelation.prior_call_name`。实际工具授权仍由宿主执行绑定提供。

SSE 分发与审批恢复的完整流程见[多租户服务实战](./app-hosted-service)。
