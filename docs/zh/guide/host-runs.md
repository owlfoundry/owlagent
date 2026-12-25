---
title: 宿主运行、运行中干预与检查点恢复
description: 通过 OwlAgent 的宿主接口绑定权限、提交检查点，并安全恢复运行。
---

# 宿主运行

在运行中追加指令，再从已提交的检查点续跑。基础版本即可。先准备[运行绑定](./getting-started)、私有 `StateBlobStore` 和宿主实现的 `BoundarySink`。

## 在运行中接纳输入

用 `selection` 记录会话范围、写入者 epoch 和起始版本，`compatibility` 记录定义与输出版本。运行任务持续消费事件流；另一个输入任务用 `SteeringAdmission` 和 `SteeringOptions` 调用 `submit`。

```rust
let bindings = bindings
    .with_boundary_sink(sink)
    .with_publication_selection(selection)
    .with_checkpoint_compatibility(compatibility)
    .with_checkpoint_store(store);
let stream = agent.stream((), input, bindings, Default::default());
let steering = stream.steering();

// In the input task, while the run task drains `stream`:
let receipt = steering.submit(offer, options, before_accept).await?;
```

`before_accept` 是接纳前最后一次同步权限检查。它可以拒绝输入，但不能执行 I/O 或重入当前运行。回执只能确认已接纳；要判断哪次模型请求实际收到了指令，还要查看投递记录。

## 提交检查点并续跑

在 `BoundarySink::publish` 中，用同一笔事务核对写入者、选定版本和执行进度，再保存检查点。版本提交成功后才返回 `Publication::Committed(PublicationReceipt::for_cut(&cut, revision))`。回执丢失时，通过 `BoundarySink::reconcile` 查询原检查点，核对完成前保留它引用的私有数据。

```mermaid 宿主先提交候选检查点，再授权后继运行。
flowchart TD
    C[候选检查点] --> S[宿主事务]
    S --> R[提交回执]
    R --> N[后继运行]
```

选取允许追加输入的已提交检查点，为后继运行准备新的 `successor` 绑定，接入兼容的存储和新的写入者选择，再提供当前的 `RestoreAuthority`：

```rust
use owlagent::harness::checkpoint::RestoreRequest;

let mut request = RestoreRequest::new(committed_cut);
request.input = Some(next_input);
let bindings = successor.with_restore_authority(restore_authority);
let result = agent.run_from((), request, bindings, Default::default()).await?;
```

::: danger 工具执行结果不明
审批通过只说明允许执行。再次派发前，要通过原来的 `ToolExecutionRuntime` 和 `EffectGate` 核对实际结果。延后审批的回复必须匹配已发布的请求和执行进度。
:::

参见[完整提交端实现](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs)。下一步：[检查模型实际收到的请求](./models-and-testing)。
