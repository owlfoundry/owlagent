# Execution ownership and effect recovery

The `RunDriver` owns the tool-call boundary in canonical history. An authorized target owns
actual I/O. A Host-bound `ToolExecutionRuntime` can take over an admitted invocation
independently of the Run that requested it. Each owner reports the evidence it has; foreground
release, native completion, history incorporation, and durable settlement are separate facts.

## Ownership

| Concern                                   | Owner                                                    |
| ----------------------------------------- | -------------------------------------------------------- |
| Call identity and position in history     | Harness                                                  |
| Prepared target and invocation policy     | Harness and current Host bindings                        |
| Foreground and retained admission         | Run until transfer; `ToolExecutionRuntime` on acceptance |
| Native resources and operation evidence   | Provider or external executor                            |
| Effect intent policy and durable records  | Host                                                     |
| Authentication, receipts, and wakes       | Host                                                     |
| Canonical return or handoff incorporation | `RunDriver`                                              |

A live runtime can use an in-memory store. Persistence of an execution record does not persist a
task, provider connection, or interpreter. A Host that needs continuity across worker loss
supplies a durable intent/record boundary and a provider recovery route for any work it claims
to recover.

`EmbeddedHost` supplies ordering and a per-Run effect gate for statically declared local application
tools. It grants no dynamic or external execution authority and has no durable recovery boundary.

## Identity and correlation

```mermaid
flowchart LR
    C[Lineage and CallKey] --> T[Prepared real target]
    T --> E[ExecutionId]
    E --> O1[OperationId in target scope]
    E --> O2[Further OperationIds]
    O1 --> X[Provider evidence]
    O2 --> X
```

The [canonical call](01-messages-content-and-history.md#response-and-call-identity) identifies
one history slot. Bind it to the prepared target, authority-relevant arguments and provider or
external surface. Repeated provider labels or equal arguments in separate responses remain
distinct. A fork retains history without inheriting the original control route.

`ExecutionId` identifies admitted work within its owner's retention scope. Each `OperationId`
identifies one effect attempt within the target's scope, including Device, generation and Session
for EIP. A single execution can produce multiple operations. `ToolCallContext` gives a local callable
its admitted operation, target occurrence, cancellation and deadline for correlation. The context
observes cancellation without control of the execution lease. Cancelling a low-level callback
token stops work beneath that callback without cancelling the lease.

A proxy or runner resolves and checks the actual called target at each dispatch. It retains the
enclosing call identity and uses a distinct, scoped occurrence for each nested invocation. Each
effectful nested target receives its own intent and operation correlation. A wrapper permission,
a parent receipt, or reuse of a nested tool name cannot identify or authorize the inner effect.
The outer admission does not imply separate retained ownership for each nested invocation.

A recovery lookup verifies the original identity chain and immutable operands. Reuse of a
correlated identity with a different target, method, or arguments is a conflict. Creating a new
`OperationId` does not resolve an old operation; it means a genuinely new attempt becomes
eligible only under ordinary admission policy.

## Before-effect gate

`EffectGate.before_effect` registers an exact operation after validation, approval, readiness
and target binding. Reads that mutate resources, allocate visible work or trigger actions use
the same boundary. Bind the intent to the Run, invocation, execution when present, scoped
operation, target incarnation, immutable operands and current authority fence.

The Host defines the required acknowledgement and retention for managed effects. A durable
policy requires a recoverable intent before dispatch. The
[checkpoint](07-checkpoints-context-and-compaction.md) captures the continuation frontier;
the gate authorizes one operation. Neither acknowledgement
substitutes for the other.

```mermaid
sequenceDiagram
    participant H as Invocation owner
    participant S as BoundarySink
    participant G as EffectGate
    participant P as Target
    H->>S: Emit BeforeEffect cut
    break Required cut not confirmed
        S-->>H: Stop before requesting permission
    end
    H->>G: Register scoped operation and operands
    alt Intent acknowledged and authority current
        G-->>H: Single dispatch permission
        H->>P: Dispatch once
        P-->>H: Receipt or outcome evidence
    else Refusal or unresolved acknowledgement
        H->>H: Stop and resolve original evidence
    end
```

| Gate or dispatch evidence                               | Required action                                                                     |
| ------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Required cut not confirmed                              | Stop before requesting permission                                                   |
| Gate refusal or stale fence before send                 | Stop; record `NotDispatched` for the invocation proven to have stopped              |
| Timeout or lost gate reply                              | Withhold dispatch and reconcile the exact intent, including any prior owner         |
| Repeated key with identical operands                    | Return existing evidence, never a second dispatch permit                            |
| Same key with changed scope, method or operands         | Reject as a conflict                                                                |
| Cancellation or revoked authority after acknowledgement | Stop if still possible; establish `NotDispatched` only with positive pre-send proof |
| Crash after acknowledgement, before a dispatch marker   | Preserve `UnknownEffect` until the original owner or provider supplies proof        |

Recheck current authority and cancellation immediately before dispatch. Knowing that the current
worker sent nothing cannot exclude another owner's prior send. Never reuse an old permission
after recovery. A missing dispatch marker is not proof of non-dispatch.

For effects outside a local tool, correlate by the owning operation. The provider owns native
activity and its evidence under the generation and provider correlation. A Host `NativeImageSaver`
owns its save under the generated media identity and save operation. Apply the relevant Host
intent and reconciliation policy without fabricating a model `CallKey`. Unmanaged I/O has only
the guarantees its owner actually supplies.

## Tool execution runtime

The [MCP result projection](13-mcp-codeact-and-connectors.md#observation-and-settlement)
uses the same audience rules in foreground and retained execution. Conflict detection compares
original evidence before filtering; recovered evidence does not acquire broader disclosure.

Without a runtime, the Run owns ordinary foreground calls, waits and cleanup. A call whose
resources cannot transfer also remains foreground. Retention, strict steering and automatic
backgrounding require a bound runtime. Run-control and execution-control calls stay foreground.

| Operation           | Observable contract                                                                                      |
| ------------------- | -------------------------------------------------------------------------------------------------------- |
| `admit`             | Accept one validated invocation under a caller-known admission identity or report refusal or uncertainty |
| `release_or_result` | Deliver a ready result or release an eligible foreground wait with a receipt                             |
| `inspect`           | Read current status, outcome availability and permitted correlation                                      |
| `wait`              | Observe until terminal, deadline or wait release, without consuming the result                           |
| `result`            | Return the retained result, pending status or explicit unavailability; repeated reads are non-consuming  |
| `reconcile`         | Resolve the original identities and evidence without invoking the target again                           |
| `cancel`            | Record one cancellation intent, route it to its owner and return the latest observation                  |
| `close`             | Seal admission and drain or transfer owned resources; repeated close observes the same shutdown          |

`acknowledge_delivery` is an idempotent notification from the trusted carrier after it writes a
retained result. It grants no lookup authority, does not consume the result, and does not change
the original `release_or_result` decision.

Before `admit`, establish the lineage, original call, target occurrence and stable admission
correlation. On acceptance the runtime binds its `ExecutionId` and takes the exact invocation
scope, clients, permitted resources and cleanup obligation. The originating Run releases its
borrow without destroying transferred resources. Later control calls require current authority.

A proven refusal leaves ownership with the Run and creates no receipt. If acknowledgement is
lost, look up the original admission before any replacement or competing cleanup. An identical
request observes the same record; changed operands conflict. Fence affected admissions and
ordering while ownership is unresolved. Neither a store nor a missing reply proves transfer.

An authorized lookup distinguishes pending work, available terminal result, `lost` supervision,
expired retention and unknown identity where disclosure permits. Missing or expired records do
not prove non-dispatch. Cancellation of a settled execution returns its terminal observation.

### Foreground wait and steering

`Tool::with_release_after` marks a typed local tool transferable and sets its foreground wait.
A registration must specify transfer eligibility and its wait together. `tool_execution_result`
returns authorized object references, media types and display names; it marks omitted attachments
without embedding their bytes or private locators.

Automatic wait expiry, provider-specific foreground wait policy, and immediate steering can
release a supported wait. None are execution deadlines. The release transition races with real
result availability: one outcome closes the foreground call, and the other cannot rewrite it. A
fast real result keeps its native value, structured payload, and media. A typed retry stays a
normal tool correction while foreground; after release it is retrieved as result data under the
retrieval call's own identity.

For immediate steering during a tool phase, preserve the native response batch and its admission
policy. The handoff applies to eligible waits already active and to later eligible admissions in
that batch. Calls still awaiting validation or approval complete those gates; a denial remains a
denial and a deferred request remains deferred. The next model boundary sees exactly one
canonical return for each resolved call, including handoff returns for released waits. Public
observation loss does not authorize a second history return.

A receipt identifies the original execution and reports status at release. Once recorded, its
content and correlation are immutable. Subsequent status, cancellation, terminal result, and
delivery facts attach to the execution record without changing the history receipt. Receipt
issuance never proves dispatch or completion.

Inspecting an execution or fetching a retained result is independent of waiting for the
originating call. A bounded wait stops observation when it expires or is released; the execution
continues. Retrieval is non-consuming. While active, a new authorized control obtains the
current state, and after settlement a retained result remains available within the Host's
retention bounds. Incorporating the actual result can acknowledge history delivery; a receipt,
status query, or display event does not.

### Ordering and barriers

| Policy                          | Waits for                                                               | Releases successors when                               |
| ------------------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------ |
| Ordinary independent invocation | Earlier explicit Thread-wide barriers                                   | Its own foreground obligation ends                     |
| Intra-batch sequential tool     | Its predecessors in the same native response batch                      | The ordered foreground call returns or releases        |
| Explicit Thread-wide barrier    | All earlier pending ordered work in the Thread, including retained work | Completion and required predecessor obligations settle |
| Execution and process controls  | No execution-completion barrier                                         | The bounded independent control returns                |
| Ownerless external admission    | No managed execution-completion barrier                                 | The external record is admitted or refused             |

The Host's ordering authority assigns positions atomically with admission in the originating
Thread. Only an explicit Thread-wide barrier creates a completion dependency across Runs.
Foreground-only calls participate. Restore the original ordering positions, predecessor sets
and unresolved barriers before accepting later ordered work.

A receipt satisfies a foreground wait, not a completion dependency. Cancelling a queued barrier
passes unfinished predecessor obligations to waiting successors. New arrivals respect that same
outstanding order. An unknown effect or lost owner blocks dependent work until reconciliation
or a recorded Host decision explicitly releases that dependency under current policy. Release
preserves the uncertainty and grants no permission to replay the predecessor.

## Evidence and settlement

```mermaid
stateDiagram-v2
    [*] --> Admitted
    Admitted --> NotDispatched: Refusal or proven pre-dispatch stop
    Admitted --> IntentAcknowledged: gate authorizes one dispatch
    Admitted --> UnknownEffect: recovery cannot exclude prior dispatch
    IntentAcknowledged --> NotDispatched: proven stop before send
    IntentAcknowledged --> UnknownEffect: crash before dispatch marker
    IntentAcknowledged --> PossibleDispatch: send begins
    PossibleDispatch --> Settled: Authoritative terminal evidence
    PossibleDispatch --> UnknownEffect: Outcome cannot be established
    PossibleDispatch --> NotDispatched: Authoritative rejection before dispatch
    UnknownEffect --> Settled: Matching evidence recovered
    UnknownEffect --> NotDispatched: Matching proof of non-dispatch recovered
```

The diagram describes effect evidence, not runtime task status. `queued`, `running`,
`succeeded`, `failed`, `cancelled`, or `lost` can describe local supervision or result
availability without establishing what happened remotely. For example, lost supervision can be
terminal while the external effect stays unknown. A later reconciliation adds authoritative
evidence to the record; it does not rewrite a previously delivered receipt.

| Evidence                          | Meaning                                                                        |
| --------------------------------- | ------------------------------------------------------------------------------ |
| `NotDispatched`                   | The original operation did not cross its target's effect boundary              |
| Dispatch or provider receipt only | The operation may have started or was admitted; no completion is inferred      |
| Authoritative terminal outcome    | The target verifies a result, failure, or cancellation with its effect scope   |
| `UnknownEffect`                   | Dispatch or completion is unresolved and the operation could have taken effect |

A permitted receipt with an identified owner can satisfy a foreground obligation while work
continues. An unowned unresolved effect instead requires reconciliation or an explicit failure
with `UnknownEffect`. A failed or cancelled operation can have partial effects. If exact evidence
is lost, the Host decides whether to authorize a later distinct action without claiming rollback.

### Cancellation and loss

Cancel determines the scope to which the request applies: a queued invocation, a locally running
owner, an external executor, or a native operation. Revalidate the current control authority
against the original target. Before dispatch, a confirmed cancellation can settle
`NotDispatched`. After possible dispatch, acknowledge the request separately and report the
actual resulting evidence when it becomes available. Repeated cancellation observes the same
intent rather than creating another operation.

Close stops admission, signals live work under Host policy and leaves cleanup with its owner.
An explicit recoverable handoff saves exact identities and cancellation intent before releasing
local observation. Bounded shutdown reports outstanding resources; abrupt loss can leave no
surviving task or native handle.

When a runtime publishes completion, it binds the terminal result and its availability to the
same execution and emits completion only after its owned invocation scopes settle. Failure to
publish is not permission to re-execute. A known uncommitted publication failure can be observed
locally as lost supervision; authoritative durable settlement, if recovered, takes precedence.
The Host may schedule subsequent delivery without treating an inactive Thread as proof of
success.

### Reconciliation

1. Resolve the original call, execution, operation, target incarnation, and current authority
   from trusted state.
2. Check the runtime and durable execution record for a terminal outcome or an original owner
   that is still draining.
3. Query the provider's exact evidence route if available. A Shell supervisor resolves the
   original start correlation and reattaches to the original process, never starts the command
   again. See [Execution providers and EIP client](10-execution-providers-and-eip-client.md).
4. Adopt matching evidence or continue observing known live work. On proven loss with no
   authoritative effect evidence, preserve `UnknownEffect` and report the missing owner or
   unavailable result explicitly.

Remote query transport failure can be transient and leaves recovery unresolved. Missing evidence
after retention expiry is not evidence of absence. Restore of a new Session or new worker with
the same path does not restore the old operation. A read of current business state can establish
that a desired state now holds; unless the target correlates it, it does not prove which
operation caused it.

## Ownerless external executions

An async user question or async client tool can be admitted without retaining a Harness task.
Its durable record binds the original invocation and a validated, bounded request to an external
response owner. Return a receipt only once that record is accepted. A retry of an exact anchored
admission returns the agreed identity; guessed correlation from a name, a turn label, or
ambiguous provider call labels is insufficient.

These records consume no live runtime slot or completion barrier. Runtime shutdown leaves them
available under Host retention. Wait observes the pending or terminal record; cancellation
records intent for the external owner. The Host authorizes the responder, validates answers
against the original request, arbitrates cancellation versus response, and atomically publishes
one terminal outcome and result. Asynchronous admission grants no authority to execute some
other tool.

Blocking deferred calls suspend their Run boundary and belong to the
[deferred tool contract](05-tools-permissions-and-deferred.md). Host-managed async subagents
have their own [operator contract](08-delegation-and-external-acp.md); an async child reference
is not an execution-runtime receipt.

## References and embedded Hosts

| Reference or fact     | Scope and lifetime                                                                      |
| --------------------- | --------------------------------------------------------------------------------------- |
| `exec-*`              | Retained Host execution within the originating Thread, subject to current authorization |
| `process-*`           | Run-local process observation or control, subject to the bound Environment              |
| Native provider ID    | Exact authorized provider scope; resolved through a provider-specific route             |
| Result spill artifact | Execution-owned when retained as bytes; ordinary Run scratch paths expire independently |

Retaining an `exec-*` result need not keep its native process controllable. Copying a
`process-*` string into state does not retain the process or an observer; a Provider may still
retain an independently discoverable process. See
[Environments and operations](09-environments-and-operations.md).

A local Host can reconnect to a surviving process by exact start correlation under current
permission. A persisted row alone cannot reconstruct an in-process task. A leased Host can
persist an outcome and retry publication under the original claim without repeating the effect.
The [Host publication fence](00-architecture-and-crate-boundaries.md#owlspace-hosted-flow)
rejects stale workers.

## Conformance vectors

1. **Repeated provider label.** Two responses in one lineage use the same `tool_call_id`. Each
   call has its own `CallKey`, execution, result, and cancellation route. A copied call in a
   fork cannot retrieve either original execution.
2. **Nested collision.** A proxy calls the same effectful target twice in one retained runner.
   Both effects cross the gate with distinct operation identities. The external response
   contains no independent retained-runner receipts for the inner calls.
3. **Crash window.** Crash after effect intent acknowledgement with no recorded dispatch marker.
   Restore reports unresolved effect and queries the original operation; it does not dispatch a
   new write.
4. **Known refusal.** The gate rejects a stale fence before the only target invocation. No
   native I/O occurs and the call settles with `NotDispatched`.
5. **Steering race.** A fast result competes with foreground release. Canonical history contains
   one native result or one immutable receipt. A later completion remains available
   independently of the original return.
6. **Barrier across Runs.** A retained Shell issues a receipt before exit. A Thread-wide barrier
   still waits for it; an independent control can inspect or cancel it without waiting behind
   the barrier.
7. **Barrier cancellation.** Cancel a queued barrier with an unfinished predecessor and already
   queued successors. The successors cannot bypass the inherited unfinished obligation.
8. **Ownerless restart.** An admitted question survives runtime close; competing authorized
   answer and cancellation settle at most one outcome. Neither a pending status read nor the
   original receipt consumes the result.
9. **Native recovery.** Lose the Shell start response. Resolve and observe the original process
   by its start correlation, or report loss with unknown effect. Do not run the original command
   again.
10. **Leased publication.** A remote mutation succeeds and the worker loses its lease before
    reporting completion. A late report cannot overwrite a successor's record; a saved matching
    outcome can be reconciled without a duplicate mutation.
11. **Lost admission acknowledgement.** Submit the same invocation twice under one admission
    identity. Observe the original owner or unresolved admission; a changed target conflicts.
12. **Required cut.** Withhold the `BeforeEffect` acknowledgement. The gate and provider see no
    request. Losing the gate reply blocks dispatch and requires reconciliation of the intent.
13. **Unresolved predecessor.** Losing supervision leaves the Thread barrier blocked. Restore
    its position before admitting successors. An explicit Host resolution preserves uncertainty.
