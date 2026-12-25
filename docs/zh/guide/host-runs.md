---
title: 宿主运行、运行中干预与检查点恢复
description: 通过 OwlAgent 的宿主接口绑定权限、提交检查点，并安全恢复运行。
---

# 宿主运行

**Feature：**基础能力。将 `RunIdentity`、`ModelBinding`、实时授权回调与取消令牌交给 `RunBindings::new`。使用 `with_input` 或专用方法绑定各能力的资源。`run` 收集结果，`stream` 可持续读取直到根运行终态。参见[快速入门](./getting-started)。

## 接纳输入与工具执行

- 通过活动运行的 steering 句柄发送 Immediate Steering 请求。接纳边界会记录输入，输入可能在后续模型请求中生效。同步的 `before_accept` 是宿主最后一次策略检查，不执行 I/O。排队输入与本轮干预各有独立的结算路径。
- 用 `ToolPermissions` 声明工具权限，通过审批或审查绑定处理需要当场决策的调用。对于延后审批，保存请求，并在续跑时将反馈与已发布的检查点、进度边界和请求逐一匹配。审批决定与工具实际执行结果应分别确认。
- `ThreadOrdering` 绑定到同一 Thread，`EffectGate` 授权具体操作。工具可在当前运行结束后继续执行时，绑定 `ToolExecutionRuntime`。接收凭据用于证明或转移执行所有权；向原执行方查询证据，确认保留任务和结果未知的操作。

## 发布与恢复

1. 用 `PublicationSelection` 捕获选定的历史与写入者 epoch。绑定 `BoundarySink`，用 `CheckpointCompatibility` 指定定义和输出版本，并通过 `with_checkpoint_store` 绑定私有 `StateBlobStore`。
2. 在一次宿主事务内核对检查点、当前写入者和进度边界。提交后返回 `PublicationReceipt::for_cut`。提交结果不明时按原检查点身份查询，确认前继续保留其引用的字节。
3. 用 `stream_from` 或 `run_from` 启动后继运行，传入 `RestoreRequest`、当前 `RestoreAuthority` 和新运行的绑定。再次授权派发前，先重接或核对已接纳工作。分别检查已提交的边界和运行结果。

```mermaid
flowchart LR
    Input[接纳的输入] --> Driver[运行驱动器]
    Driver --> Cut[候选检查点]
    Cut --> Sink[宿主发布接口]
    Sink --> Head[已提交检查点与凭据]
    Head --> Successor[获准的后继运行]
```

## 按边界压缩历史

绑定 `CompactionBinding`，在满足条件的进度边界生成压缩历史。按 `CompactionBasis` 提交替换：捕获的范围和依赖必须仍然有效。保留已接纳操作的证据和必要上下文；宿主可拒绝过期替换，并单独观测压缩发布。展示续接使用[独立日志](./stream-and-display)。
