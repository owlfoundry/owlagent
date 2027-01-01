---
title: Delegate tasks to inline, background, and external agents
description: Choose an execution owner, bind least-privilege child resources, and observe or resume OwlAgent and ACP work.
---

# Subagents

Delegate a focused step to a child that has the tools and context for that job. Inline and Async delegation are in the base SDK; enable `acp` when you need an external peer over Agent Client Protocol. Choose who keeps driving the child after the parent stops waiting, then bind that owner's authority.

## Choose how the child runs

| Mode         | Pick it when                                                         | Execution owner and return value                                                                                      |
| ------------ | -------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Inline       | The parent needs a bounded answer in the current turn                | The Harness drives the child as part of the parent Run; the tool returns a child result and reference                 |
| Async        | The child may outlive the parent or wait for a person                | Your Host operator owns admission, execution, status and recovery; delegation returns its accepted execution identity |
| External ACP | A separate agent process or Host transport owns model/tool execution | The peer drives its session; your `Client` owns the connection, callback boundary and ordered observations            |

```mermaid
flowchart TD
    P[Parent task] --> I[Inline child in current Run]
    P --> H[Host-owned background job]
    P --> A[ACP peer session]
    I --> S[Bounded answer]
    H --> E[Execution status and result]
    A --> U[Ordered peer observations]
```

## Declare the child and bind its authority

A `ChildEdge` identifies the declared child, compatible definition and output revisions, and a Host policy selector such as `reports-read`. The default context projection passes the task. If the child needs original inputs, project only the authorized items needed for the task. Resolve the selector to a fresh principal and constrained resources before binding child execution.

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

Use only the binding for the delegation mode you offer. For `reports-read`, bind a model allowed for this tenant and a narrowed, read-only view of the report mount. Keep Shell and unrelated browser tabs outside the binding. Recheck the selector for every invocation, including after the parent or child is recovered.

## Run a bounded inline child

`InlineHost::principal` resolves the authorized principal from the parent call and declaration. `claim` claims the child frontier; on resume it also checks the retained cut and reconciles prior effects still outstanding. `bind` supplies current model, limits, and grants. The Harness installs the child's own identity, mode, inherited constraints and cancellation scope. Use `InlineResources` to borrow only the selected mount incarnations, actions and, when applicable, browser targets.

The adapter below passes those three steps into your application's policy and effect journal. Returning an unresolved-effect failure from `claim` stops the child before dispatch.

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

In the parent turn, call `delegate` with `name: "reader"` and the task. Include the returned child answer in the parent response. If you need to advance the same child later, keep its exact reference and pass it to `resume_subagent` alongside the same child name and the follow-up task. To display its child observations, use the parent observer's [run-tree mode](./stream-and-display).

## Own an independent async child

A `SubagentOperator` implements `delegate`, `info`, `wait`, `steer`, `cancel`, and `resume`. It is the adapter between OwlAgent and your job store and scheduler. Implement admission in one transaction: authorize the caller and plan, claim the parent lineage and call key, persist the immutable request and execution identity, then schedule it. Returning `AdmissionOutcome::Accepted(receipt)` gives the parent a way to track the job. If the response is lost, resolve the same `Query::Admission` key before trying again. Changed operands under the same admission identity are a conflict.

| Agent tool              | Inputs                                      | How to act on the response                                                            |
| ----------------------- | ------------------------------------------- | ------------------------------------------------------------------------------------- |
| `delegate_async`        | `name`, `task`                              | Keep the accepted execution identity and continue with independent work.              |
| `subagent_info`         | `execution` or `cursor`, `limit`, `status`  | Read one execution or a page of authorized child executions.                          |
| `subagent_wait`         | `executions`, `timeout_ms`, optional `mode` | Observe up to 16 children until `any` or `all` settle or time runs out.               |
| `subagent_steer`        | `execution`, `text`, optional `mode`        | Record input admission; observe delivery later.                                       |
| `subagent_cancel`       | `execution`                                 | Request cancellation and query for terminal state.                                    |
| `resume_subagent_async` | `name`, `task`, `execution`, `cut`          | Check current authority and predecessor; admit a linked execution in the same Thread. |

Build the child `RunBindings` in the Host worker from its stored plan and fresh permissions; fence writes by the selected child writer epoch. When a child waits for approval, resume the existing execution with a fresh Run for its accepted feedback. Linked resume from an exact cut instead gets a new execution identity. In both cases, use [checkpoint recovery](./host-runs) and route parent cancellation independently from accepted background jobs.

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

Show `Accepted`, `Running` or `Waiting` as progress. Publish an answer when the execution reports `Completed`; route `Failed`, `Cancelled`, and `Lost` through the corresponding Host recovery policy. Use a new authorized lookup when a wait times out.

## Connect an external ACP session

With `acp`, use `subagents::acp::Client` to open a session over authorized stdio or a Host stream. A `SessionSetup` associates the peer with the Host thread and configuration. `Prompt.callbacks` optionally provides an `EnvironmentCallbacks` adapter to an authorized [Environment view](./environments). The callback first parses a peer path under its declared `PathStyle`, maps it in `EnvironmentHost::map_path`, and checks the exact use against the authorized mount. For one approved file, your `map_path` implementation can use this mapping:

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

Implement `EnvironmentHost::authorize` for that exact endpoint and operation, and record final effect evidence in `settle`. Attach `EnvironmentCallbacks::new(view, host)` to the prompt and drain its observation channel concurrently. Before sending a turn, call `client.check_prompt(&content)` to validate local session association, negotiated content capabilities, and the transport frame size limit without allocating a request ID or contacting the peer. Project scoped peer updates into your UI; with `stream-protocol` and `acp` enabled you can use the [AG-UI adapter](./stream-and-display). Close the client at the end of its ownership window, and use the original peer's evidence to resolve a lost prompt before sending a replacement.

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
