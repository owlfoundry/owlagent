---
title: Human approval and live steering in Rust
description: Review sensitive tool calls, resume deferred batches with recorded decisions and steer an active generation.
---

# Human review and steering

Use **approval** when a specific action needs consent. Use **steering** when the user changes the task while a run is active. An approval travels with a committed tool request; steering submits new input to a live run.

## Mark a tool for review

Take a tool that publishes release notes. Keep the channel visible to the reviewer and the full draft in the authorized execution path. This helper wraps an existing `Tool` whose arguments include a `channel` field.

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

Use `.tool(reviewed(publish))` on the builder and `reviewer(bindings)` for this run. `ModelToolReviewer` uses an isolated request on the authorized model route. Here medium or higher risk asks a person; assessment failure denies the action. Choose `PermissionMode::Ask` when every call needs consent. Use `Deny` to block a tool by policy.

## Pause at a committed boundary

1. Bind a checkpoint sink with atomic deferred claims, a private store, execution guards and current authority as in the [service guide](./app-hosted-service). Enable `HostConfiguration.deferred_tools_supported` and require `Waiting` and `BeforeEffect` boundaries.
2. Opt into deferred tools on the run. Drain the terminal result and inspect `view()`. Present `DeferredToolRequests` from the confirmed batch, including each request ID, target and expiration.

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

`ProviderSuspended` follows the model continuation path. For `Deferred`, store the waiting checkpoint and batch together. Present an approval control for `DeferredRequestKind::Approval` and collect an external reply for `ExternalResult`.

## Resume with a decision

This handler covers one approval. Load `batch` and `cut` together from trusted storage after checking the user's access, request ID and expiry. Pass an audited decision reference for approval or `None` for denial.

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

Bind a fresh writer and restore authority for the same history. For a mixed batch, collect exactly one entry per open request, preserving each occurrence and feedback type. Verify every entry before claiming the batch in one transaction. The execution owner determines whether an approved operation can run or needs reconciliation.

## Steer an active run

Obtain `let handle = stream.steering();` before draining the stream. Keep polling the stream on the run task and submit from a separate input task. Use stable IDs for the user message and submission.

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

| `HandoffMode`       | Active primary generation                  | Blocking tool wait                          |
| ------------------- | ------------------------------------------ | ------------------------------------------- |
| `Queued`            | Queue at the next input point              | Keep waiting                                |
| `BestEffortPreempt` | With a runtime, cancel the current attempt | Release transferable waits, otherwise queue |
| `StrictPreempt`     | Require a runtime and an eligible handoff  | Wait within budget or reject                |

Bind `ToolExecutionRuntime` through `with_tool_execution_runtime` for immediate steering. Without it, best effort queues and strict mode rejects. At acceptance, synchronously check the caller's current grant in memory. The [host](./host-runs) supplies `before_accept`; keep the guard free of I/O and reentry into the run or steering handle. Check `receipt.action` and `position` for admission, then follow stream events for the outcome. After a lost reply, use `handle.delivery(&source, &submission_id)` with the original identifiers.
