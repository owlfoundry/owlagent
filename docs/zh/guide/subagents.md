---
title: 将任务委派给内联、后台和外部智能体
description: 选择执行所有者、绑定最小权限子任务资源，并查看或恢复 OwlAgent 和 ACP 工作。
---

# 子智能体

将一个明确的步骤交给具备相应工具和上下文的子智能体。内联和异步委派包含在基础 SDK 中；通过 Agent Client Protocol 连接外部智能体时，启用 `acp`。先确定父运行停止等待后谁还负责推进任务，再为这个执行方绑定相应权限。

## 选择子任务的运行方式

| 模式     | 适用场景                                         | 执行归属和返回值                                               |
| -------- | ------------------------------------------------ | -------------------------------------------------------------- |
| 内联     | 父智能体本轮需要一个范围明确的回答               | Harness 在父运行中驱动子任务；工具返回结果和引用               |
| 异步     | 子任务可能跨越父运行生命周期，或需要等人工反馈   | 宿主操作方管理准入、执行、状态和恢复；委派返回已接纳的执行标识 |
| 外部 ACP | 独立进程或宿主传输背后的智能体负责模型和工具执行 | 对端驱动其会话；本端 `Client` 管理连接、回调边界与有序观测     |

```mermaid
flowchart TD
    P[父任务] --> I[本次运行内的子智能体]
    P --> H[宿主管理的后台任务]
    P --> A[ACP 对端会话]
    I --> S[范围明确的回答]
    H --> E[执行状态和结果]
    A --> U[按顺序收到的对端事件]
```

## 声明子智能体并绑定权限

`ChildEdge` 记录子智能体定义、兼容的定义和输出版本，以及宿主策略选择器，例如 `reports-read`。默认上下文投影传入任务。子智能体确实需要原始输入时，只投影当前任务所需并且有权披露的内容。构造子运行绑定前，用选择器解析当前主体与收窄后的资源权限。

```rust
use owlagent::harness::{
    checkpoint::CheckpointCompatibility,
    subagents::{ChildEdge, InlineHost, SubagentOperator},
};
use owlagent::{Agent, RunBindings};
use std::sync::Arc;

fn review_parent(child: &Agent) -> Result<Agent, owlagent::BuildError> {
    let edge = ChildEdge::new(
        "reader",
        child.definition().clone(),
        CheckpointCompatibility {
            definition: "reader-v1".into(),
            output: "text-v1".into(),
        },
        "reports-read",
    );
    Agent::builder("review").subagent_edge(edge).build()
}
fn delegate_bindings<'a>(
    bindings: RunBindings<'a>,
    inline: Arc<dyn InlineHost>,
    operator: Arc<dyn SubagentOperator>,
) -> RunBindings<'a> {
    bindings
        .with_inline_host(inline)
        .with_subagent_operator(operator)
}
```

只绑定实际开放的委派模式。对 `reports-read`，绑定该租户获准的模型和只读报告挂载视图，把 Shell 与无关标签页留在绑定之外。每次调用都重新检查选择器，包括父任务或子任务恢复之后。

## 驱动限时内联子任务

`InlineHost::principal` 根据父调用和声明解析获准主体。`claim` 认领子任务的当前写入位点；恢复时还要核对留存检查点并对账未结操作。`bind` 提供当前模型、限额和授权。Harness 设置子运行自己的身份、模式、继承限制和取消范围。用 `InlineResources` 借入选定的挂载实例、操作，以及适用时选定的浏览器目标。

下面把这三个步骤接到业务策略与操作日志。`claim` 返回未结操作错误时，子任务会在派发前停下。

```rust
use owlagent::harness::subagents::{ChildEdge, InlineHost, InlineInvocation, ParentCall};
use owlagent::{BoxFuture, RunBindings, SafeFailure};

trait ReaderPolicy: Send + Sync {
    fn read_principal(&self, parent: &ParentCall, selector: &str) -> Result<String, SafeFailure>;
    fn claim_frontier(
        &self,
        invocation: &InlineInvocation,
    ) -> BoxFuture<'_, Result<(), SafeFailure>>;
    fn read_only_bindings(
        &self,
        invocation: &InlineInvocation,
    ) -> Result<RunBindings<'static>, SafeFailure>;
}
struct ReaderHost<P>(P);
impl<P: ReaderPolicy> InlineHost for ReaderHost<P> {
    fn principal(&self, parent: &ParentCall, edge: &ChildEdge) -> Result<String, SafeFailure> {
        self.0.read_principal(parent, &edge.authority)
    }
    fn claim(&self, invocation: &InlineInvocation) -> BoxFuture<'_, Result<(), SafeFailure>> {
        self.0.claim_frontier(invocation)
    }
    fn bind(&self, invocation: &InlineInvocation) -> Result<RunBindings<'static>, SafeFailure> {
        self.0.read_only_bindings(invocation)
    }
}
```

父智能体本轮通过 `delegate` 传入 `name: "reader"` 和任务，并把子任务答案用于自己的回复。之后要继续同一个子任务，就保留返回的精确引用，通过 `resume_subagent` 传入同一个子智能体名称、该引用和后续任务。需要展示子任务观测时，给父运行的观察器选择[运行树模式](./stream-and-display)。

## 托管独立异步子任务

`SubagentOperator` 实现 `delegate`、`info`、`wait`、`steer`、`cancel` 和 `resume`，把 OwlAgent 接到宿主的任务存储和调度器上。用一个事务做准入：核对调用者和执行计划、认领父历史分支及调用键、持久化原请求与执行标识，再安排调度。`AdmissionOutcome::Accepted(receipt)` 给父智能体一个跟踪入口。回执丢失时，先用相同的 `Query::Admission` 键核查原接纳。同一个准入身份对应的参数不同，应报告冲突。

| 智能体工具              | 输入                                       | 如何处理响应                                                 |
| ----------------------- | ------------------------------------------ | ------------------------------------------------------------ |
| `delegate_async`        | `name`、`task`                             | 保存已接纳的执行标识，同时推进其他工作。                     |
| `subagent_info`         | `execution` 或 `cursor`、`limit`、`status` | 查看单次执行，或分页查看已授权的子执行。                     |
| `subagent_wait`         | `executions`、`timeout_ms`、可选 `mode`    | 最多观察 16 个子执行，任一或全部结算时返回，也可以限时返回。 |
| `subagent_steer`        | `execution`、`text`、可选 `mode`           | 记录输入接纳，然后跟踪实际交付。                             |
| `subagent_cancel`       | `execution`                                | 请求取消，再查询最终状态。                                   |
| `resume_subagent_async` | `name`、`task`、`execution`、`cut`         | 核对当前权限与前驱，在同一线程接纳关联执行。                 |

宿主工作进程根据保存的计划和当前授权创建子运行 `RunBindings`，用选中的子任务 writer epoch 隔离写入。子任务正在等待审批时，继续原执行，在一个新 Run 中接纳已确认的反馈；从精确检查点发起关联恢复时，则分配新的执行标识。两种情况都走[检查点恢复](./host-runs)，并分别处理父运行的取消与已接纳的后台任务。

```rust
use owlagent::{
    ExecutionId, ExecutionInfo, SafeFailure, SubagentOperator, SubagentWaitMode, WaitRequest,
    harness::subagents::ParentCall,
};
use std::time::Duration;

async fn check_child(
    operator: &dyn SubagentOperator,
    caller: ParentCall,
    children: Vec<ExecutionId>,
) -> Result<Vec<ExecutionInfo>, SafeFailure> {
    operator.wait(caller, WaitRequest {
        executions: children,
        mode: SubagentWaitMode::Any,
        budget: Duration::from_secs(2),
    }).await
}
```

将 `Accepted`、`Running` 或 `Waiting` 作为进度展示。执行报告 `Completed` 时发布答案；`Failed`、`Cancelled` 和 `Lost` 则按宿主相应的恢复策略处理。等待超时后，可以重新发起有授权的状态查询。

## 接入外部 ACP 会话

启用 `acp` 后，通过 `subagents::acp::Client` 在已获准的 stdio 或宿主流上打开会话。`SessionSetup` 将对端和宿主的线程及配置关联起来。需要环境回调时，可在 `Prompt.callbacks` 提供 `EnvironmentCallbacks`，连接一个获准的[环境视图](./environments)。回调按对端声明的 `PathStyle` 解析路径，在 `EnvironmentHost::map_path` 进行映射，然后针对获准挂载核对精确用途。若只开放一个文件，可在 `map_path` 中使用如下映射：

```rust
use owlagent::harness::{
    environment::EnvironmentFileRef,
    subagents::acp::{CallbackScope, environment::PathUse},
};

fn report_path(
    active: &CallbackScope,
    caller: &CallbackScope,
    use_: PathUse,
    path: &str,
) -> Option<EnvironmentFileRef> {
    (active == caller && use_ == PathUse::Read && path == "/reports/summary.txt").then(|| {
        EnvironmentFileRef {
            alias: "review".into(),
            path: "/srv/review/summary.txt".into(),
        }
    })
}
```

在 `EnvironmentHost::authorize` 中授权精确目标和操作，并在 `settle` 中保存处置证据。把 `EnvironmentCallbacks::new(view, host)` 接入提示，同时消费观测通道。派发前可先调用 `client.check_prompt(&content)` 在本地预检会话关联、已协商的内容能力与传输帧大小上限，既不分配请求 ID 也不触发网络/管道写入。把指定会话的对端更新投影到界面；同时启用 `stream-protocol` 和 `acp` 后，也可使用 [AG-UI 适配](./stream-and-display)。连接的拥有期结束后关闭客户端；提示结果丢失时，先向原对端核查证据，再决定是否发送新提示。

```rust
use owlagent::{
    CancellationToken,
    harness::subagents::acp::{AcpError, Client, Prompt, PromptControls, SessionSetup, StopReason},
};

async fn prompt_once(
    client: &mut Client,
    setup: SessionSetup,
    prompt: Prompt,
    cancel: CancellationToken,
) -> Result<StopReason, AcpError> {
    client.open(setup).await?;
    let (controls, _steer) = PromptControls::new(cancel);
    let result = client.prompt(prompt, controls).await;
    let closed = client.close().await;
    let reason = result?;
    closed?;
    Ok(reason)
}
```
