---
title: Host agent runs, publish checkpoints, and resume safely
description: Embed OwlAgent in a Rust service with per-request authority, ordered input, and transactional checkpoint recovery.
---

# Host runs

Use `RunBindings` when a Rust service needs per-user authority, cancellation, or restart recovery. The Host supplies the current request context and owns durable records. The Harness runs the agent and offers checkpoints at semantic boundaries. These APIs are available with default Cargo features disabled.

## Bind authority and resources

Build the `Agent` once. For each authenticated request, allocate a Run ID, choose its history scope, and assemble the bindings from the caller's current permissions. Start with the [multi-tenant example](./app-hosted-service) and add the resources your service needs.

| Binding             | What the Host supplies                                                                                                   |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `RunIdentity`       | Thread and lineage in `HistoryScope`, a unique Run ID, and the authenticated principal                                   |
| `RunAuthority`      | A synchronous decision for the specific `RunUse`, such as entering the Run, using a model route, or attempting an effect |
| `ModelBinding`      | The selected adapter and the egress it can enforce; optionally a provider catalog or resolver                            |
| `CancellationToken` | The cancellation signal owned by this request or job                                                                     |
| `HostConfiguration` | Tenant limits, required gates and checkpoint boundaries, and deferred-tool support                                       |
| Execution guards    | A shared per-Thread `ThreadOrdering` and an `EffectGate` that admits exact effects and records outcomes                  |
| `CheckpointBinding` | The selected writer, compatible definition revisions, a `BoundarySink`, and a private `StateBlobStore`                   |

Resolve authorization before building bindings. At each effect, have the resource owner check the exact operation again: a user can lose a grant while the agent is waiting for a tool. Scope thread state, effect records, and checkpoint storage to the same tenant.

Use a synchronous in-memory lookup for current grants. In this example `current` checks tenant membership, principal, thread, lineage and Run ID. Each grant permits one route, an optional predecessor and one local operation. Additional execution owners need their own checks.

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

Create `ThreadOrdering` once when opening the thread. Reuse its `Arc` in `request` below. For each writer, pass `selection` the predecessor, revision and epoch acquired together in the host transaction. An empty branch starts with `None` and revision `0`.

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

## Set a tenant policy and deduplicate requests

Install the complete tenant policy with `replace_host_configuration`. If a route only needs a smaller budget, apply `restrict_host_limits` to the existing policy. This keeps required gates and other tenant settings in place.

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

Use the same source and request ID when an HTTP client retries. In your request table, claim `(tenant, history scope, source, request ID)` before starting a driver. Return the original Run link for repeated input, and ask for a new request ID if the payload changes. For a required model gate, set `HostConfiguration::require_generation_admission` and attach the callback with `with_generation_admission`.

## Publish a checkpoint transaction

A `CheckpointCandidate` is a detached snapshot of a specific boundary. `BoundarySink::publish` accepts it into the Host journal; `StateBlobStore` holds any referenced private bytes. `PublicationSelection` captures the scope, starting head revision, predecessor cut, writer Run, and writer epoch. Declare the boundaries your application needs in `HostConfiguration::required_boundaries`; for example, require `BeforeEffect` when recovery must retain the exact operation correlation before dispatch.

In the database adapter, implement `commit_exact` as one transaction:

1. Look up the exact cut ID. If this offer already committed, return that receipt. Verify the private blob references are sealed and retained before selecting the cut.
2. Lock or compare-and-swap the lineage row. Check the captured selection against the current writer and epoch, then check that the boundary sequence advances the current writer's frontier.
3. Store the candidate and advance the head revision together. Return `PublicationReceipt::for_cut(&cut, revision)` after commit. Choose a new writer epoch in a separate successor-selection transaction before a successor starts.
4. After an ambiguous database response, return `Publication::Unknown` and retain the cut and its pins. Implement `lookup_exact` as a read of that offer's recorded outcome; use `Declined` or `Rejected` only once the store can establish that the write cannot commit later.

The following `Journal` is an application-owned adapter interface. Its database implementation supplies the two operations above; the surrounding sink uses the SDK's `BoundarySink` contract directly.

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

Keep a journal entry for each committed cut while it can still be reconciled. The current head may already have advanced. Expose `latest_candidate()` and its status for diagnostics; select recovery input from the Host's committed journal.

For a local private blob backend, use `LocalDirStateBlobStore`: payloads share SHA-256 content addresses within one scope, while pins track which committed cuts still need those payloads. Keep the pin when publication is uncertain; release it after definite rejection or retirement. See [context and compaction](./compaction) for background history replacement.

## Admit input while the run is active

Drive `agent.run(input).host(bindings).stream()` in the Run task. Clone `stream.steering()` into the input task. Offer an input with a stable submission ID and a `HandoffMode` such as `Queued` for the next legal request boundary. At acceptance, synchronously check the caller's current grant in memory. Pass this check as [`before_accept`](./human-in-the-loop-and-steering); keep the guard free of I/O and reentry into the run or steering handle. Store the acceptance receipt and use `delivery` with the original source and submission ID to show when the input reached a model request.

## Resume with fresh authority

Choose the exact committed predecessor and acquire its successor writer epoch. Rebuild the grants, model, and cancellation for the authenticated principal. Configure `RestoreAuthority` to verify the retained cut and current selection, including any required effect and usage evidence.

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

Route the terminal `result.view()` before extracting a business value:

| View                     | Service action                                                                                             |
| ------------------------ | ---------------------------------------------------------------------------------------------------------- |
| `Completed(Some(value))` | Persist or return the typed value. `into_output()` extracts it.                                            |
| `Completed(None)`        | Close the session successfully, with no business payload.                                                  |
| `Deferred(requests)`     | Store open requests, collect authorized feedback and [resume the batch](./human-in-the-loop-and-steering). |
| `ProviderSuspended`      | Keep the provider correlation and use [usage continuity](./usage-and-pricing).                             |
| `Cancelled`              | Close the request and keep outstanding cleanup or effect evidence for reconciliation.                      |
| `Failed(error)`          | Return a safe error and classify the outstanding obligations before scheduling another attempt.            |

For an uncertain tool outcome, keep the original operation identity and inspect `result.execution_obligations`. Ask the original execution owner for its outcome; record confirmed evidence through the effect owner or leave the operation pending. Schedule a new dispatch only after verified evidence permits it. If the event stream returns `StreamTruncated`, query the Host journal and execution owner for terminal state. Use [AG-UI display recovery](./stream-and-display) for reconnecting a viewer to published frames.
