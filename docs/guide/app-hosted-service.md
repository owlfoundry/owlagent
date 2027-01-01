---
title: Embed OwlAgent in a multi-tenant Rust service
description: Bind tenant authority, commit checkpoints with PostgreSQL, handle approval requests and replay AG-UI over SSE.
---

# Build a multi-tenant service

Share one agent definition across tenants. Give each request its own authority and budget. Keep two records: a private checkpoint for the next worker and a filtered event journal for the next browser connection.

```mermaid Closing the browser leaves the worker in charge of the run.
flowchart TD
    H[HTTP] -->|Tenant + request ID| W[Run worker]
    W -->|Publish| C[(Checkpoint)]
    C -->|Approval + restore| W
    W --> A[AG-UI processor]
    A --> J[(Audience journal)]
    J -->|SSE| B[Browser]
```

## Share a definition, bind a tenant

Start in your backend crate. The following modules use SQLx for PostgreSQL. Your service supplies the authenticated principal, tenant-scoped database access, model route, effect gate and private blob store.

```bash
cargo add owlagent@0.4 --features prices-refresh,stream-protocol
cargo add futures-util serde_json
cargo add sqlx@0.8 --no-default-features --features postgres,runtime-tokio
```

Build the agent and open `PriceCache` once at startup. `publish` below is your [reviewed tool](./human-in-the-loop-and-steering). Use server-issued IDs scoped to the tenant. Check the authenticated principal's membership before looking up a thread.

```rust
use std::sync::Arc;
use owlagent::{Agent, BuildError, CancellationToken, CheckpointBinding, ModelBinding,
    PriceCache, RunBindings, Tool, core::{HistoryScope, LineageId, RunId, ThreadId}};
use owlagent::harness::{
    checkpoint::BoundaryKind,
    run::{BudgetLimits, HostConfiguration, RunAuthority, RunIdentity, RunLimits},
    tools::{EffectGate, ThreadOrdering, ModelToolReviewer},
};

fn shared(publish: Tool) -> Result<Arc<Agent>, BuildError> {
    Agent::builder("release-desk").tool(publish).build().map(Arc::new)
}

fn identity(thread: &str, branch: &str, run: &str, principal: String) -> RunIdentity {
    RunIdentity {
        history: HistoryScope { thread_id: ThreadId::new(thread), lineage_id: LineageId::new(branch) },
        run_id: RunId::new(run), principal,
    }
}

struct TenantRun {
    id: RunIdentity,
    authorize: Arc<RunAuthority>,
    policy: HostConfiguration,
    ordering: Arc<ThreadOrdering>,
    effects: Arc<dyn EffectGate>,
    checkpoint: CheckpointBinding,
}

fn bind<'a>(mut run: TenantRun, model: ModelBinding<'a>, prices: &PriceCache,
            cancel: CancellationToken) -> RunBindings<'a> {
    run.policy.required_boundaries.extend([
        BoundaryKind::BeforeEffect, BoundaryKind::Waiting, BoundaryKind::Terminal,
    ]);
    RunBindings::new(run.id, model, run.authorize, cancel)
        .replace_host_configuration(run.policy)
        .restrict_host_limits(&RunLimits {
            budget: BudgetLimits { requests: Some(8), total_tokens: Some(32_000),
                ..Default::default() }, ..Default::default()
        })
        .with_cost_catalog(prices.current_catalog())
        .with_execution_guards(run.ordering, run.effects)
        .with_model_reviewer(ModelToolReviewer::default())
        .with_checkpoint(run.checkpoint)
}
```

- **Authority.** `RunAuthority` receives `(&RunIdentity, RunUse)` at each check. Validate the active identity and route for `Model`, the selected cut for `Restore`, and the target, method and original execution grant for `Effect`. Keep the thread's ordering coordinator shared across workers handling the same thread.
- **Limits.** Narrow the tenant policy with `restrict_host_limits`. Pin the price catalog per request. For suspended provider work, rebind its original revision and usage ownership. Use generation admission to reserve a tenant-wide budget before dispatch.
- **Request ownership.** Deduplicate `(tenant, request_id)` durably. Run `agent.run(RunInput::keyed_text("api", request_id, prompt)).host(bindings).stream()` in a worker. Give the worker the cancellation token; the SSE handler owns its subscription.

## Commit a checkpoint in PostgreSQL

A `BoundarySink` is the storage interface the harness calls at execution boundaries. The worker acquires an exclusive writer epoch for one `(tenant, thread, lineage)` in a transaction. Give that tuple a unique server-side `scope` key. Capture the current `head` and `revision` as the writer's `predecessor` and `base`, reset `seq` to zero, and record the new run and epoch. Use the same values in `PublicationSelection`.

```sql
CREATE TABLE run_heads (
    scope text PRIMARY KEY, head text, revision bigint NOT NULL,
    writer text NOT NULL, epoch bigint NOT NULL, seq bigint NOT NULL,
    predecessor text, base bigint NOT NULL, active boolean NOT NULL
);
CREATE TABLE run_cuts (
    scope text REFERENCES run_heads, cut text NOT NULL, revision bigint NOT NULL,
    payload bytea NOT NULL, PRIMARY KEY (scope, cut), UNIQUE (scope, revision)
);
```

Use a tenant-scoped database role or row-level policy for both tables. Authorize and pin the complete blob closure before publication. Tie revocation to the same head lock: set `active = false` or rotate the epoch. Only the admitted writer can advance the head.

```rust
use owlagent::{BoxFuture, SafeFailure, core::{ErrorKind, HistoryScope}};
use owlagent::harness::checkpoint::{BoundarySink, CheckpointCandidate as Cut,
    Publication, PublicationReceipt};
use sqlx::PgPool;
use std::sync::Arc;

struct PgSink { pool: PgPool, scope: String, history: HistoryScope }

fn uncertain() -> Publication {
    Publication::Unknown(SafeFailure::new(ErrorKind::StateOrIntegrity,
        "publication_unknown", "Reconcile the retained checkpoint."))
}

impl PgSink {
    async fn transact(&self, cut: &Cut, publish: bool)
        -> Result<Publication, Box<dyn std::error::Error + Send + Sync>>
    {
        if cut.state().history.scope != self.history { return Ok(Publication::Declined); }
        let id = cut.cut_id().as_str();
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT scope FROM run_heads WHERE scope=$1 FOR UPDATE")
            .bind(&self.scope).fetch_one(&mut *tx).await?;
        let saved: Option<(Vec<u8>, i64)> = sqlx::query_as(
            "SELECT payload,revision FROM run_cuts WHERE scope=$1 AND cut=$2")
            .bind(&self.scope).bind(id).fetch_optional(&mut *tx).await?;
        if let Some((bytes, revision)) = saved {
            if &serde_json::from_slice::<Cut>(&bytes)? != cut { return Ok(Publication::Declined); }
            return Ok(Publication::Committed(PublicationReceipt::for_cut(
                cut, revision.try_into()?)));
        }
        if !publish { return Ok(uncertain()); }
        let next: Option<i64> = sqlx::query_scalar(
            "UPDATE run_heads SET head=$2,revision=revision+1,seq=$3
             WHERE scope=$1 AND active AND writer=$4 AND epoch=$5 AND seq<$3
               AND base=$6 AND predecessor IS NOT DISTINCT FROM $7
               AND (seq>0 OR (revision=base AND head IS NOT DISTINCT FROM predecessor))
             RETURNING revision")
            .bind(&self.scope).bind(id).bind(i64::try_from(cut.boundary_seq())?)
            .bind(cut.run_id().as_str()).bind(i64::try_from(cut.writer_epoch())?)
            .bind(i64::try_from(cut.base_revision())?)
            .bind(cut.predecessor_cut_id().map(|key| key.as_str()))
            .fetch_optional(&mut *tx).await?;
        let Some(revision) = next else { return Ok(Publication::Declined) };
        sqlx::query("INSERT INTO run_cuts(scope,cut,revision,payload) VALUES ($1,$2,$3,$4)")
            .bind(&self.scope).bind(id).bind(revision).bind(serde_json::to_vec(cut)?)
            .execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Publication::Committed(PublicationReceipt::for_cut(cut, revision.try_into()?)))
    }
}

impl BoundarySink for PgSink {
    fn publish(&self, cut: Arc<Cut>) -> BoxFuture<'_, Publication> {
        Box::pin(async move { self.transact(&cut, true).await.unwrap_or_else(|_| uncertain()) })
    }
    fn reconcile(&self, cut: Arc<Cut>) -> BoxFuture<'_, Publication> {
        Box::pin(async move { self.transact(&cut, false).await.unwrap_or_else(|_| uncertain()) })
    }
}
```

Construct `CheckpointBinding::new(selection, compatibility, sink, store)` using this sink and the tenant's `StateBlobStore`. Set `CheckpointCompatibility.definition` and `.output` to stable revisions. The first cut compares the captured predecessor. Later cuts from the same fenced writer advance the current revision with a strictly increasing sequence.

::: warning Lost commit acknowledgement
`reconcile` reads the original payload by cut ID, including intermediate commits. This sample keeps an absent record `Unknown`. Retain the cut and blob pins while checking the original transaction. Resolve a definitive rejection only after fencing a late commit. For production, classify local encoding and database failures separately and log the internal cause.
:::

## Expose an approval endpoint

The SQL adapter above handles ordinary publication. Extend it with the deferred claim protocol before enabling `HostConfiguration.deferred_tools_supported` and `RunOverrides.deferred_tools = Some(true)`. Those two settings apply to the initial and successor runs.

```http
POST /threads/t7/runs/r8/approvals/a9 HTTP/1.1
Content-Type: application/json
Idempotency-Key: decision-371

{"decision":"approve"}
```

1. **Authenticate.** Read the tenant and reviewer from the session. Resolve `a9` against the server's committed open batch. Check expiry and access. Record the decision reference; map repeats to the original response and conflicting payloads to HTTP 409.
2. **Prepare.** Gather one decision or external result for every pending slot. Build the [typed resume request](./human-in-the-loop-and-steering) from stored IDs. Select a new writer and call `with_restore_authority` with a `RestoreAuthority` implementation. Its `verify` checks the predecessor and current grants; `rebind` reattaches a suspended generation when needed.
3. **Claim.** On `BoundarySink`, enable `supports_deferred_claim` and implement `deferred_incarnation`, `verify_deferred`, `deferred_replay` and `deferred_decision_current` for the current target, decision and execution evidence. Implement `BoundarySink::claim_deferred` as one transaction: lock the head and open batch, compare scope, response, batch, revision and epoch, recheck authority, expiry and execution evidence, consume the batch, and save the accepted cut and feedback. Transfer usage ownership in that transaction when requested.
4. **Dispatch.** A different offer for already accepted feedback returns `Publication::Observed`. The winning worker continues under the effect gate. Return HTTP 202 with the successor run ID once durably queued; report tool completion through the event stream.

## Stream a run tree over SSE

Use one observer per audience. Pass a stable redaction policy to `with_processor`. Give the run worker a journal callback that appends each `ObservationBatch` before notifying SSE subscribers.

```rust
use futures_util::StreamExt;
use owlagent::{RunEvent, RunResult, RunStream, stream_protocol::{
    AguiEventProcessor, AguiObserver, display::DisplayIdentity,
    correlation::CallAssociation, observer::ObservationBatch, wire::Event,
}};

type Error = Box<dyn std::error::Error>;

async fn project<F: Future<Output = Result<(), Error>>>(
    mut stream: RunStream<String>, id: &DisplayIdentity,
    audience: impl AguiEventProcessor + Send + Sync + 'static,
    prior: Vec<CallAssociation>,
    mut append: impl FnMut(ObservationBatch) -> F,
) -> Result<RunResult<String>, Error> {
    let mut observer = AguiObserver::run_tree(id.thread.clone(), id.run.clone())
        .with_processor(audience)
        .with_prior_calls(prior)?;
    while let Some(item) = stream.next().await {
        append(observer.observe(&item)?).await?;
        if let RunEvent::Result(done) = item {
            observer.finish()?;
            return Ok(done.result);
        }
    }
    Err("run stream truncated".into())
}

fn sse(position: u64, frame: &Event) -> Result<String, serde_json::Error> {
    Ok(format!("id: {position}\ndata: {}\n\n", serde_json::to_string(frame)?))
}
```

Append `batch.durable` in order, numbering frames from 1. Store their `FrameCorrelation`, matching `associations` and the source `watermark` atomically. Keep transient overlays on the live channel. Pass an empty `prior` on the first run. For a successor, load unanswered call associations for this audience before the first observation. Attach the original call and published name to the inherited result as described in [frame correlation](./stream-and-display).

Serve `GET /threads/t7/runs/r8/events` as `text/event-stream`. Authorize the audience on every connection. Format **committed** frames with `sse`, using the durable journal position as `id`. A slow subscriber can resume from the journal.

`observe` has already advanced the sequence when `append` starts. Keep the batch inside `append` while reconciling an uncertain commit. Return `Ok` after confirming the write. Returning `Err` exits the loop and drops the stream; the observer cannot replay that source event.

## Reconnect from a display snapshot

`DisplayFold` converts ordered frames into UI items. Store `fold.snapshot()` at durable position `n`. Build `ResumeExpected` from the authorized journal, including producer incarnation, audience, processor and retention versions, watermark, time and content availability.

```rust
use owlagent::stream_protocol::{display::{DisplayError, DisplayFold, DisplaySnapshot,
    FrameCorrelation, FramePosition, ResumeExpected}, wire::Event};

fn reconnect(snapshot: DisplaySnapshot, expected: ResumeExpected<'_>,
             suffix: impl IntoIterator<Item = (u64, Event, FrameCorrelation)>)
    -> Result<DisplayFold, DisplayError>
{
    let mut view = DisplayFold::new(expected.identity.clone());
    view.resume(snapshot, expected)?;
    for (position, frame, correlation) in suffix {
        view.apply(FramePosition::Durable(position), frame, &correlation)?;
    }
    Ok(view)
}
```

For a tab retaining its fold, validate `Last-Event-ID` and send frames strictly after it. For a fresh tab, restore the saved snapshot and send `n + 1` onward. Read backlog and live updates from the same ordered cursor. On identity change or retention gaps, obtain a fresh authorized snapshot.

**Verify the service.** Race two approvals and assert one effect. Disconnect after the database commits and recover the exact receipt. Cut the SSE stream during a tool call, then compare `items()` after replay with an uninterrupted fold. Repeat under another tenant to verify isolation. See [host recovery](./host-runs) and [stream and display](./stream-and-display).
