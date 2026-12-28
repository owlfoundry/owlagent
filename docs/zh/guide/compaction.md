---
title: 使用后台压缩管理长时间智能体运行
description: 为摘要绑定独立模型，保留当前任务，并分别管理执行检查点与界面历史。
---

# 上下文与压缩

为可能长时间运行的智能体绑定独立的摘要目标。驱动器可以在后台压缩已结算的历史前缀，同时保留当前任务、待处理工作和用户可见的对话记录。

## 绑定摘要目标

为摘要模型选择一条宿主已批准的路由。摘要请求独立通过生成准入，并单独核算用量。若一次运行可能超过主模型的有效上下文上限，就在绑定时启用它。

```rust
use owlagent::{CompactionOperator, CompactionTarget, ModelBinding, RunBindings};
use std::time::Duration;

fn compaction<'a>(host: RunBindings<'a>, summarizer: ModelBinding<'a>) -> RunBindings<'a> {
    host.with_compaction_operator(CompactionOperator::new(
        CompactionTarget::new(summarizer),
        Duration::from_secs(15),
    ))
}
```

## 了解驱动器何时应用摘要

文本运行达到有效上下文上限的 90% 时，驱动器可以启动一个后台摘要。达到 95% 时，它会在运行截止时间内等待已启动的摘要。只有当已捕获的前缀和依赖项仍然匹配时，驱动器才会在后续投影前应用摘要。实时运行也可以压缩积累的已确认文本和工具载荷。

宿主通过正常的[检查点绑定](./host-runs)发布执行续接状态。[界面续接状态](./stream-and-display)独立保存，让用户仍然能查看原始对话。

## 从提供方上下文超限中恢复

主模型提供方确认上下文超限、常规压缩也超限时，驱动器可以为当前阻塞的决策重建一次有界的续接上下文。`ContextRecoveryOptions` 设置字符预算，也可以指定用于保留历史证据的私有目录。由宿主管控该目录的访问。恢复会保留待处理输入、延后边界和执行归属；历史工具文本只用作核对证据。
