---
title: 托管智能体运行、提交检查点与恢复
description: 在 Rust 服务中嵌入 OwlAgent，为每次请求绑定权限、接纳有序输入，并通过事务检查点恢复。
---

# 宿主运行

Rust 服务需要按用户授权、取消任务或在重启后恢复时，用 `RunBindings` 提供当前请求上下文。宿主管理持久记录，Harness 驱动智能体并在关键运行边界提出检查点。关闭 Cargo 默认特性即可使用本页 API。

## 绑定权限和资源

构建一次 `Agent`，供多个请求复用。每次请求通过认证后，分配 Run ID、选定历史范围，再根据调用方当前权限构造绑定。可以从[多租户示例](./app-hosted-service)起步，按服务需要加入下列资源。

| 绑定                | 宿主提供的内容                                                                     |
| ------------------- | ---------------------------------------------------------------------------------- |
| `RunIdentity`       | `HistoryScope` 中的线程和历史分支（`lineage_id`）、唯一 Run ID，以及通过认证的主体 |
| `RunAuthority`      | 针对具体 `RunUse` 的同步授权，例如进入运行、使用某条模型路由或执行某个操作         |
| `ModelBinding`      | 所选适配器及其能实施的出站限制，可选供应商目录或路由解析器                         |
| `CancellationToken` | 由请求或后台任务持有的取消信号                                                     |
| `HostConfiguration` | 租户限额、必需的准入和检查点边界，以及延后工具支持                                 |
| 执行保护            | 同一线程共享一个 `ThreadOrdering`，用 `EffectGate` 接纳具体操作并记录结果          |
| `CheckpointBinding` | 选中的写入方、兼容性版本、`BoundarySink` 和私有 `StateBlobStore`                   |

先完成授权，再装配绑定；真正执行操作时，由资源拥有者复核该操作的权限，例如用户可能在工具等待期间撤回授权。线程状态、操作记录和检查点存储使用一致的租户范围。

在内存中同步查找当前授权。下面的 `current` 核对租户成员资格、主体、线程、历史分支和 Run ID。每份授权限定一条模型路由、可选的前序检查点和一个本地操作。其他执行方按各自的授权单独检查。

```rust
use owlagent::{core::CutId, model::ModelRoute};
use owlagent::harness::{run::{RunAuthority, RunIdentity, RunUse}, tools::EffectTarget};
use std::sync::Arc;

struct Grant { route: ModelRoute, cut: Option<CutId>, target: EffectTarget, method: String }

fn authority(current: impl Fn(&RunIdentity) -> Option<Grant> + Send + Sync + 'static)
    -> Arc<RunAuthority>
{
    Arc::new(move |id, action| {
        let Some(grant) = current(id) else { return false };
        match action {
            RunUse::EnterRun => true,
            RunUse::Model(route) => route == &grant.route,
            RunUse::Restore(cut) => Some(cut) == grant.cut.as_ref(),
            RunUse::Effect { target, method, execution: None } =>
                target == &grant.target && method == grant.method,
            _ => false,
        }
    })
}
```

打开线程时创建一次 `ThreadOrdering`，在下文的 `request` 中复用它的 `Arc`。为每个写入者调用 `selection`，传入宿主在同一事务中取得的前序检查点、版本和代次。空分支的前序为 `None`，初始版本为 `0`。

```rust
use owlagent::{core::CutId, harness::{checkpoint::PublicationSelection,
    run::{RunAuthority, RunIdentity}, tools::ThreadOrdering}};
use std::sync::Arc;

fn open_thread(id: &RunIdentity, grants: Arc<RunAuthority>) -> Arc<ThreadOrdering> {
    Arc::new(ThreadOrdering::new(id.history.thread_id.clone(), grants))
}

fn selection(id: &RunIdentity, predecessor_cut_id: Option<CutId>,
             base_revision: u64, writer_epoch: u64) -> PublicationSelection {
    PublicationSelection {
        scope: id.history.clone(), writer_run: id.run_id.clone(),
        predecessor_cut_id, base_revision, writer_epoch,
    }
}
```

## 设置租户策略和请求去重

用 `replace_host_configuration` 安装完整的租户策略。如果某条路由只需缩小预算，在原策略上使用 `restrict_host_limits`，保留既有的准入要求和其他租户设置。

```rust
use owlagent::harness::{
    run::{BudgetLimits, HostConfiguration, RunLimits},
    tools::{EffectGate, ThreadOrdering},
};
use owlagent::{RunBindings, RunInput};
use std::sync::Arc;

fn request<'a>(
    bindings: RunBindings<'a>,
    tenant: HostConfiguration,
    ordering: Arc<ThreadOrdering>,
    gate: Arc<dyn EffectGate>,
    request_id: &str,
    prompt: &str,
) -> (RunBindings<'a>, RunInput) {
    let short_route = RunLimits {
        budget: BudgetLimits {
            requests: Some(4),
            ..Default::default()
        },
        ..Default::default()
    };
    let bindings = bindings
        .replace_host_configuration(tenant)
        .restrict_host_limits(&short_route)
        .with_execution_guards(ordering, gate);
    (bindings, RunInput::keyed_text("api", request_id, prompt))
}
```

用同一个来源和请求 ID 处理 HTTP 客户端重试。宿主先在请求表里认领 `(租户, 历史范围, 来源, 请求 ID)`，再启动驱动器。相同请求返回原 Run 链接；内容变了，就请客户端换一个请求 ID。需要强制模型准入时，设置 `HostConfiguration::require_generation_admission`，并用 `with_generation_admission` 提供回调。

## 在事务中提交检查点

`CheckpointCandidate` 是某个运行边界的独立快照。`BoundarySink::publish` 把它接纳进宿主日志；引用的私有字节由 `StateBlobStore` 保存。`PublicationSelection` 记录历史范围、起始头版本、前驱检查点、写入 Run 和 writer epoch。通过 `HostConfiguration::required_boundaries` 声明业务要求：例如必须在派发前保存精确操作标识的场景，可以要求提交 `BeforeEffect` 检查点。

数据库适配器用一个事务实现 `commit_exact`：

1. 先查精确的 cut ID。该候选已提交时，返回原回执。选定候选前，确认它引用的私有数据已经封存并保留。
2. 锁定历史分支记录，或执行比较并交换。核对启动时选定的写入方与当前 epoch，再确认边界序号严格递增。
3. 同一事务保存候选并推进头版本。提交完成后返回 `PublicationReceipt::for_cut(&cut, revision)`。启动后继 Run 前，在另一个选主事务中推进 writer epoch。
4. 数据库响应不明确时返回 `Publication::Unknown`，保留候选及其数据保留记录。`lookup_exact` 只查询该次提交的证据；能确认它今后也不会提交时，才使用 `Declined` 或 `Rejected`。

下面的 `Journal` 是宿主自定义的适配器接口。数据库实现负责上述两项操作，外围的 sink 则直接实现 SDK 的 `BoundarySink`。

```rust
use owlagent::harness::checkpoint::{
    BoundarySink, CheckpointCandidate, CheckpointCompatibility, Publication, PublicationSelection,
};
use owlagent::storage::state::StateBlobStore;
use owlagent::{BoxFuture, CheckpointBinding, RunBindings};
use std::sync::Arc;

trait Journal: Send + Sync {
    fn commit_exact(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication>;
    fn lookup_exact(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication>;
}
struct Sink<J>(J);
impl<J: Journal> BoundarySink for Sink<J> {
    fn publish(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication> {
        self.0.commit_exact(cut)
    }
    fn reconcile(&self, cut: Arc<CheckpointCandidate>) -> BoxFuture<'_, Publication> {
        self.0.lookup_exact(cut)
    }
}

fn checkpoint<'a>(
    bindings: RunBindings<'a>,
    selection: PublicationSelection,
    journal: impl Journal + 'static,
    store: Arc<dyn StateBlobStore>,
) -> RunBindings<'a> {
    bindings.with_checkpoint(CheckpointBinding::new(
        selection,
        CheckpointCompatibility {
            definition: "assistant-v3".into(),
            output: "text-v1".into(),
        },
        Arc::new(Sink(journal)),
        store,
    ))
}
```

每个已提交候选都应保留日志记录，供后续对账查询；此时头指针可能已经前进。`latest_candidate()` 和候选状态适合诊断，恢复时应从宿主已提交的日志选择输入。

本地私有 Blob 后端可以用 `LocalDirStateBlobStore`。同一作用域内，相同载荷共享 SHA-256 内容地址，保留标记记录仍依赖该载荷的已提交检查点。发布结果不明确时保留标记；只有明确拒绝或检查点退役后才释放。后台历史替换见[上下文与压缩](./compaction)。

## 在运行中接纳补充输入

在运行任务中持续轮询 `agent.run(input).host(bindings).stream()`，并把 `stream.steering()` 克隆给输入任务。为每次提交使用稳定的提交 ID；例如选择 `HandoffMode::Queued`，让输入在下一次合规的模型请求边界进入。接纳时，在内存中同步核对调用方的当前权限。将检查作为 [`before_accept`](./human-in-the-loop-and-steering) 传入，回调内禁止 I/O，也不能重入运行或引导句柄。保存接纳回执，再用原来源和提交 ID 查询 `delivery`，向界面说明该输入何时进入模型请求。

## 用当前权限恢复运行

选定精确的已提交前驱，并取得后继 Run 的 writer epoch。按当前认证主体重新装配权限、模型和取消信号。让 `RestoreAuthority` 验证留存的检查点、当前选择，以及需要的操作和用量证据。

```rust
use owlagent::harness::{
    checkpoint::{CheckpointCandidate, RestoreAuthority, RestoreRequest},
    run::StreamTruncated,
};
use owlagent::{Agent, RunBindings, RunResult};
use std::sync::Arc;

async fn resume_message(
    agent: &Agent,
    cut: Arc<CheckpointCandidate>,
    follow_up: String,
    successor: RunBindings<'_>,
    authority: Arc<dyn RestoreAuthority>,
) -> Result<RunResult<String>, StreamTruncated> {
    let successor = successor.with_restore_authority(authority);
    agent
        .resume(RestoreRequest::new(cut).with_input(follow_up))
        .host(successor)
        .await
}
```

提取业务值前，先根据终态 `result.view()` 分流：

| 终态                     | 服务端处理                                                                             |
| ------------------------ | -------------------------------------------------------------------------------------- |
| `Completed(Some(value))` | 保存或返回类型化值；用 `into_output()` 取出它。                                        |
| `Completed(None)`        | 正常结束会话，业务载荷为空。                                                           |
| `Deferred(requests)`     | 保存待处理请求，收集经授权的反馈，再[恢复对应批次](./human-in-the-loop-and-steering)。 |
| `ProviderSuspended`      | 保留供应商关联，按[用量连续性](./usage-and-pricing)恢复。                              |
| `Cancelled`              | 关闭请求，并保留尚未完成的清理和操作证据供对账。                                       |
| `Failed(error)`          | 返回安全错误，梳理未结事项后再决定是否安排下一次尝试。                                 |

工具结果不明时，保留原操作标识并查看 `result.execution_obligations`。向原执行方查询结果，由操作回执的所有者登记已证实的结果；尚无法确认的操作继续保持待对账状态。确认当前证据允许后再派发。收到 `StreamTruncated` 时，从宿主日志和执行方查询终态；客户端重连时，按 [AG-UI 显示恢复](./stream-and-display)重放已发布帧。
