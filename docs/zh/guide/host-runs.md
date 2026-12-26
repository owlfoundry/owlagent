---
title: 宿主运行、运行中干预与检查点恢复
description: 通过 OwlAgent 的宿主接口绑定权限、提交检查点，并安全恢复运行。
---

# 宿主运行

在运行中追加指令，再从已提交的检查点续跑。基础版本即可。先准备[运行绑定](./getting-started)、私有 `StateBlobStore` 和宿主实现的 `BoundarySink`。

## 绑定本次运行的权限和资源

从[多租户示例](./getting-started)的 `RunBindings::new` 开始。`ordering` 负责同一会话内的执行顺序，`gate` 记录工具操作的认领和结果。用宿主分配的稳定请求 ID 构造输入，便于宿主去重：

```rust
use owlagent::RunInput;

let input = RunInput::keyed_text("api", request_id, prompt);
let bindings = bindings
    .replace_host_configuration(tenant_policy)
    .with_execution_guards(ordering, gate);
```

`replace_host_configuration` 会替换整份宿主策略，包括预算和准入要求。设置 `HostConfiguration::require_generation_admission` 后，必须通过 `with_generation_admission` 提供生成准入检查。只想收紧限制时用 `restrict_host_limits`。对需要运行时输入的能力，用 `bindings.with_capability_input(&capability, input)` 绑定对应类型，例如 [MCP 和 CodeAct](./tools-and-connectors)。

## 在运行中接纳输入

用 `selection` 记录会话范围、写入者 epoch 和起始版本，`compatibility` 记录定义与输出版本。运行任务持续消费事件流；另一个输入任务用 `SteeringAdmission` 和 `SteeringOptions` 调用 `submit`。

```rust
use owlagent::CheckpointBinding;

let bindings = bindings.with_checkpoint(CheckpointBinding::new(selection, compatibility, sink, store));
let stream = agent.run(input).host(bindings).stream();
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

let request = RestoreRequest::new(committed_cut).with_input(next_input);
let bindings = successor.with_restore_authority(restore_authority);
let result = agent.resume(request).host(bindings).await?;
```

对 `result` 调用 `into_output()` 可取出已完成的输出。若运行暂停、失败、取消，或已完成但没有输出，返回的 `IntoOutputError` 仍保留完整结果。用 `result().view()` 区分延后工具请求、供应商暂停等状态，再用 `into_result()` 取回用量和续跑证据。

::: danger 工具执行结果不明
审批通过只说明允许执行。再次派发前，要通过原来的 `ToolExecutionRuntime` 和 `EffectGate` 核对实际结果。延后审批的回复必须匹配已发布的请求和执行进度。
:::

参见[完整提交端实现](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs)。下一步：[检查模型实际收到的请求](./models-and-testing)。
