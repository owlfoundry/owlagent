---
title: AG-UI 1.0 事件流与可续接的 DisplayFold
description: 记录处理后的 OwlAgent 观察事件，使用获授权的快照及严格后缀恢复稳定展示。
---

# 流与展示

**Feature：**`stream-protocol`；需要相应投影时再开启 `acp` 或 `realtime`。宿主将 `Agent::stream` 的输出逐项交给 `HarnessAguiStreamObserver::observe`，读取根运行终态后调用 `finish`。只观察单次运行时也可用 `HarnessAguiObserver`。观察前安装 `AguiEventProcessor`，按受众控制可见性并脱敏允许处理的字段。

## 记录可见帧和关联信息

为处理后的每个持久帧分配连续编号；一次观察产生多帧时也逐帧编号。工具关联与对应帧一同持久化。临时事件只投递给当前在线的观察者。源端水位表示批次覆盖了哪些 Harness 观察，日志编号则定位单个交付帧。

```mermaid
flowchart LR
    Run[Harness 运行流] --> Project[AG-UI 观察器和受众处理器]
    Project --> Journal[持久帧与关联信息]
    Project --> Live[实时临时事件]
    Journal --> Fold[DisplayFold]
    Fold --> Items[条目与有序补丁]
```

## 续接同一受众的展示

1. 创建 `DisplayFold`，通过 `DisplayIdentity` 指定 Thread、Run、生产者实例、受众、处理器版本与保留策略。用 `FramePosition::Durable` 和同位置的 `FrameCorrelation` 应用编号帧。折叠输出有序的 `ItemPatch`，保持身份与序号稳定。
2. 保存 `snapshot()` 和日志水位。重连后，为同一身份创建折叠器并调用 `resume(snapshot, expected)`。从宿主保留的日志和内容策略构造 `ResumeExpected`，不从待验证的快照反推预期条件。
3. 仅投喂快照切点之后的帧。`full_host` 在工具条目仍执行时保存快照，验证续接后的 ID、序号、状态和内容与连续折叠完全一致。恢复展示时不重复执行运行。

新运行恢复延后执行时，用 `with_prior_calls` 提供尚未收到答复的原始关联，保留受众已看到的工具 ID。宿主单独全量替换 `PendingInteractions`，并把反馈送到 MCP 所有者。[执行检查点](./host-runs)与展示快照分别保存和恢复。
