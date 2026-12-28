---
title: 在 Rust 中接入人工审批与即时引导
description: 评估敏感工具调用的风险，带审批记录恢复暂停批次，向正在生成的模型补充指令。
---

# 人工审批与即时引导

某项操作需要用户同意时，用**审批**。用户想在运行途中调整任务时，用**即时引导**。审批结论对应已提交的工具请求；引导则向正在执行的运行提交新输入。

## 为工具声明审批策略

以发布版本说明为例。审批人需要知道目标频道，完整草稿则留在获准的执行路径中。下面的函数包装一个已有的 `Tool`，其参数包含 `channel` 字段。

```rust
use owlagent::{RunBindings, Tool};
use owlagent::harness::tools::{PermissionMode, ReviewAction, ReviewRule, Risk, ModelToolReviewer};
use serde_json::json;
use std::time::Duration;

fn reviewed(tool: Tool) -> Tool {
    tool.permission_mode(PermissionMode::Review)
        .review_rule(ReviewRule {
            threshold: Some(Risk::Medium),
            at_threshold: Some(ReviewAction::Ask),
            on_failure: Some(ReviewAction::Deny),
        })
        .redact_review_args(|args| json!({"channel": args["channel"]}))
}

fn reviewer(host: RunBindings<'_>) -> RunBindings<'_> {
    host.with_model_reviewer(ModelToolReviewer {
        task: Some("Publishing to a public channel needs review.".into()),
        timeout: Duration::from_secs(10),
        ..Default::default()
    })
}
```

构建时使用 `.tool(reviewed(publish))`，运行时传入 `reviewer(bindings)`。`ModelToolReviewer` 在获准的模型路由上单独发出评估请求。这里中等及以上风险转人工，评估失败则拒绝执行。每次都要人工确认时选 `PermissionMode::Ask`，策略禁止的工具选 `Deny`。

## 在已提交的边界暂停

1. 按[服务实战](./app-hosted-service)绑定支持原子认领的检查点提交端、私有存储、执行保护和当前权限。打开 `HostConfiguration.deferred_tools_supported`，将 `Waiting`、`BeforeEffect` 设为必需边界。
2. 为本次运行开启工具暂停。读到终态后检查 `view()`。从已确认批次的 `DeferredToolRequests` 读取每项请求的 ID、目标和过期时间，展示给审批人。

```rust
use owlagent::{Agent, RunBindings, RunResult, RunResultView};
use owlagent::harness::run::{RunOverrides, StreamTruncated};

async fn publish(agent: &Agent, bindings: RunBindings<'_>)
    -> Result<RunResult<String>, StreamTruncated>
{
    let result = agent.run("Publish the release notes")
        .overrides(RunOverrides { deferred_tools: Some(true), ..Default::default() })
        .host(bindings).await?;
    if let RunResultView::Deferred(batch) = result.view() {
        for request in &batch.requests {
            eprintln!("{}: {} until {}", request.request_id, request.target, request.expires_at);
        }
    }
    Ok(result)
}
```

`ProviderSuspended` 走模型续接流程。遇到 `Deferred` 时，将等待中的检查点与批次一起保存。`DeferredRequestKind::Approval` 展示审批控件，`ExternalResult` 则收集外部执行结果。

## 带审批结论恢复

下面处理只有一个审批项的批次。核对用户权限、请求 ID 和有效期后，从可信存储一起读出 `batch` 和 `cut`。批准时传入可审计的决策编号，拒绝时传 `None`。

```rust
use owlagent::{Agent, RunBindings, RunStream};
use owlagent::harness::{
    checkpoint::{CheckpointCandidate, RestoreRequest}, run::RunOverrides,
    tools::{ApprovalDecision, DeferredFeedback, DeferredRequestKind,
        DeferredToolEntry, DeferredToolRequests, DeferredToolResume},
};
use std::sync::Arc;

fn resume(agent: &Agent, host: RunBindings<'_>, cut: Arc<CheckpointCandidate>,
          batch: DeferredToolRequests, approved: Option<String>)
    -> Result<RunStream<String>, &'static str>
{
    let [item] = batch.requests.as_slice() else { return Err("expected one request") };
    if !matches!(item.kind, DeferredRequestKind::Approval(_)) {
        return Err("external result required");
    }
    let decision = match approved {
        Some(decision_ref) => ApprovalDecision::Approve { authorized_override: None, decision_ref },
        None => ApprovalDecision::Deny,
    };
    let mut request = RestoreRequest::new(cut);
    request.deferred = Some(DeferredToolResume {
        scope: batch.scope, response_id: batch.response_id, batch_id: batch.batch_id,
        entries: vec![DeferredToolEntry {
            request_id: item.request_id.clone(), occurrence: item.occurrence.clone(),
            feedback: DeferredFeedback::Approval(decision),
        }],
    });
    Ok(agent.resume(request)
        .overrides(RunOverrides { deferred_tools: Some(true), ..Default::default() })
        .host(host).stream())
}
```

为同一段历史绑定新的写入者和恢复权限。混合批次中，每个待处理请求恰好对应一条反馈，保留原调用标识和反馈类型。先校验全部条目，再在同一事务中认领批次。获批操作可直接执行还是要先核对原操作，取决于执行方提供的证据。

## 引导正在进行的运行

读取事件流前先取得 `let handle = stream.steering();`。运行任务持续消费事件，另一个输入任务负责提交指令。用户消息和本次提交分别使用稳定 ID。

```rust
use owlagent::{RunInput, SafeFailure, core::SubmissionId};
use owlagent::harness::steering::{AdmissionRecord, HandoffMode, SteeringAdmission, SteeringHandle,
    SteeringOptions, SteeringReceipt};
use std::time::Duration;

async fn steer(
    handle: &SteeringHandle,
    id: &str,
    before_accept: impl FnOnce(&AdmissionRecord) -> Result<(), SafeFailure> + Send,
) -> Result<SteeringReceipt, SafeFailure> {
    let offer = SteeringAdmission {
        input: RunInput::keyed_text("editor", id, "Focus on migration tests"),
        submission_id: SubmissionId::new(id),
        mode: HandoffMode::BestEffortPreempt,
    };
    let options = SteeringOptions {
        readiness_budget: Some(Duration::from_secs(2)), ..Default::default()
    };
    handle.submit(offer, options, before_accept).await
}
```

| `HandoffMode`       | 主模型正在生成                       | 正在等待阻塞工具           |
| ------------------- | ------------------------------------ | -------------------------- |
| `Queued`            | 排队等待下个输入点                   | 继续等待                   |
| `BestEffortPreempt` | 已绑定执行运行时时，取消当前生成尝试 | 可移交则释放等待，否则排队 |
| `StrictPreempt`     | 要求运行时支持并满足移交条件         | 在预算内等待，超时拒绝     |

即时引导需通过 `with_tool_execution_runtime` 绑定 `ToolExecutionRuntime`。缺少运行时时，尽力模式排队，严格模式拒绝。接纳时，在内存中同步核对调用方的当前权限。[宿主](./host-runs)提供 `before_accept`，回调内禁止 I/O，也不能重入运行或引导句柄。通过 `receipt.action` 和 `position` 确认接收方式和顺序，再跟踪事件流获取执行结果。回执丢失时，用原标识调用 `handle.delivery(&source, &submission_id)`。
