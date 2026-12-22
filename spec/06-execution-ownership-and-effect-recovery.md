# Execution ownership and effect recovery

The `RunDriver` owns the tool-call boundary in canonical history. An authorized target owns
actual I/O. A Host-bound `ToolExecutionRuntime` can take over an admitted invocation
independently of the Run that requested it. Each owner reports the evidence it has; foreground
release, native completion, history incorporation, and durable settlement are separate facts.

[Tools, permissions, and deferred calls](05-tools-permissions-and-deferred.md) owns preparation
and approval. [Run driver, steering, and recovery](03-run-driver-steering-and-recovery.md) owns
admission of steering input. This chapter owns execution identity, ownership transfer, and
reconciliation after interrupted or uncertain I/O.

## Ownership

| Concern                                   | Owner                             |
| ----------------------------------------- | --------------------------------- |
| Call identity and position in history     | Harness                           |
| Prepared target and invocation policy     | Harness and current Host bindings |
| Admission and retained live work          | Bound `ToolExecutionRuntime`      |
| Native resources and operation evidence   | Provider or external executor     |
| Effect intent policy and durable records  | Host                              |
| Authentication, receipts, and wakes       | Host                              |
| Canonical return or handoff incorporation | `RunDriver`                       |

A live runtime can use an in-memory store. Persistence of an execution record does not persist a
task, provider connection, or interpreter. A Host that needs continuity across worker loss
supplies a durable intent/record boundary and a provider recovery route for any work it claims
to recover.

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

- `CallKey(response_id, ordinal)` identifies one canonical call occurrence within a lineage. The
  ordinal is assigned by the canonical response, not by task completion order. The scoped key is
  stable across retries of observation, handoff, and restoration of the same response.
- The prepared real target includes the tool's stable identity, authority-relevant arguments,
  and the resolved provider or external surface. The exposed alias and the provider's
  `tool_call_id` are projections, not interchangeable with this binding.
- `ExecutionId` identifies an admitted execution, independent of the canonical call key. An
  `exec-*` handle presents that identity in the originating Thread's authorized retention scope.
  Neither knowing a handle nor copying history grants access.
- `OperationId` correlates one effect attempt with the authority that may dispatch or reconcile
  it. The provider scope is part of its identity; EIP scope includes Device, generation, and
  Session. One execution can produce more than one operation.

Two responses can legally repeat a provider call label or repeat the same arguments. A lookup
for one response must not find the other response's execution, return, or cancellation. A key
copied into a new lineage is historical evidence, not a route to the original live invocation.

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

`EffectGate.before_effect` is the last effect-intent boundary after validation, approval,
readiness, and exact target binding. It registers enough information to reconcile the original
operation before permitting external I/O. Reads that change resources, allocate externally
visible work, or trigger actions cross the same effect boundary as explicit mutations.

An intent ties the Run and call to its execution (where retained), operation identity, exact
target incarnation, action/argument identity, and current Host authority or fence. It needs no
raw credentials. The Host can refuse admission, for example when its worker lease or target
generation no longer matches.

The checkpoint candidate emitted for this boundary describes continuation progress; a candidate
alone is not an intent acknowledgement. Conversely, committing an intent does not publish a new
continuation head. A durably supervised Host defines what acknowledgement of the gate guarantees
and denies effects if it cannot establish that contract. See
[Checkpoints, context, and compaction](07-checkpoints-context-and-compaction.md).

```mermaid
sequenceDiagram
    participant H as Harness invocation
    participant G as EffectGate
    participant P as Authorized target
    H->>G: Register exact operation intent
    alt Gate refuses
        G-->>H: Refusal, no dispatch
    else Intent acknowledged
        G-->>H: Permission to dispatch once
        H->>P: Invoke original operation
        P-->>H: Dispatch, receipt, or outcome evidence
    end
```

A crash between acknowledgement and any later dispatch marker leaves a window in which dispatch
may have occurred. The absence of the marker never proves `NotDispatched`. A timeout,
cancellation, lost carrier, or missing receipt also does not close that window. A refusal that
conclusively preceded dispatch, or authoritative evidence that the target rejected the original
operation before dispatch, establishes `NotDispatched`.

The gate does not make remote I/O atomic with Host storage. The execution owner reconciles
separately with the target. An SDK integration that bypasses managed dispatch cannot claim these
recovery guarantees for that I/O.

## Tool execution runtime

| Operation           | Observable contract                                                                                 |
| ------------------- | --------------------------------------------------------------------------------------------------- |
| `admit`             | Bind the validated invocation and record its identity before effectful dispatch                     |
| `release_or_result` | Deliver the real result if ready or release only the foreground wait and return a receipt           |
| `reconcile`         | Resolve the original identity and available evidence without repeating the invocation               |
| `cancel`            | Record and route a cancellation request, returning acknowledgement and the latest known observation |

The runtime may hold the prepared tool, exact target scope, clients, permissions needed for the
admitted work, and the cleanup obligation until settlement. This ownership is scoped to the
invocation; it confers no general authority from the originating Run on later control calls. The
Run stops borrowing resources it no longer owns but does not destroy resources transferred to
the runtime.

An admission refusal that proves nothing was accepted leaves no retained receipt. If the
external admission is uncertain, return uncertainty and reconcile the identity; do not pretend
admission failed cleanly or accept a replacement to bypass the uncertainty. A runtime whose
record boundary is uncertain must fence affected new admissions until it can uphold ownership
and ordering.

A tool that cannot transfer its necessary scope stays foreground. A store alone does not support
strict steering or automatic backgrounding. Run-control tools and retained-execution controls do
not recursively offload.

### Foreground wait and steering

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

Only an explicit Thread-wide policy creates a completion dependency across Runs. Foreground-only
calls still participate in that policy. Returning a receipt for a retained operation does not
satisfy a completion dependency. Cancelling a queued barrier does not erase unfinished
predecessor obligations from successors that were already waiting behind that barrier. Recovery
restores the original ordering fact and position before allowing later work past a saved
barrier.

## Evidence and settlement

```mermaid
stateDiagram-v2
    [*] --> Admitted
    Admitted --> NotDispatched: Refusal or proven pre-dispatch stop
    Admitted --> PossibleDispatch: Gate opened and send begins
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

An operation may fail after doing work. A cancelled task, final failed Tool result, released
claim, or expired observation does not imply external rollback. A successful tool return means
only what the target's terminal evidence asserts. If exact evidence cannot be regained, preserve
`UnknownEffect` and let current Host policy decide any later, distinct action.

### Cancellation and loss

Cancel determines the scope to which the request applies: a queued invocation, a locally running
owner, an external executor, or a native operation. Revalidate the current control authority
against the original target. Before dispatch, a confirmed cancellation can settle
`NotDispatched`. After possible dispatch, acknowledge the request separately and report the
actual resulting evidence when it becomes available. Repeated cancellation observes the same
intent rather than creating another operation.

Close stops new admissions, signals live work according to Host policy, and preserves
task-affine cleanup until it drains. An explicit recoverable handoff can keep native work alive
while surrendering the local observer; it saves exact identities and cancellation intent before
doing so. A bounded shutdown reports outstanding cleanup; it cannot claim those resources are
closed. An abrupt loss may leave no live task and no recoverable native handle.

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

### Local UI pattern

A local UI can persist admission records, frozen composition references, cancellation intent,
completion delivery, and native start correlation in SQLite alongside immutable payloads. Local
process or application ownership keeps live execution scopes separate from the database. After
restart the Host can reattach an exact surviving native Shell under current authority. An
arbitrary in-process invocation cannot be reconstructed from a row; inspection can still report
its lost result and effect uncertainty.

### Leased service pattern

A service can reserve capacity under a short durable claim, execute outside transactions, and
settle once under the same identity and fence. The Host owns lease renewal, cancellation policy,
credential scope, and delivery retries. It can persist the terminal result before retrying
publication without executing again. Stale workers cannot publish a successor's outcome.

OwlSpace Cloud Hosted Flow illustrates this pattern: Reserve → Execute → Settle preserves credit
accounting independently of tool effects. Host invocation authority comes from the current
delivery claim and run lease/generation; Card revision fences Card writes and Channel or Agent
DM epoch fences conversation scope. An attention enqueue does not settle the attention delivery
until incorporation is verified. A lost stop, uncertain steer, or expired claim requires the
Host's own reconciliation rules. Credit release or expiry does not reverse a committed Card or
Channel action. These product identities stay in Host bindings and policies, not in the Harness
data model.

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
