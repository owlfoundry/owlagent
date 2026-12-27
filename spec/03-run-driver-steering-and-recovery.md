# Run driver, steering, and recovery

One `RunDriver` orders input, primary generation, tool settlement, recovery and termination
for a logical Run. Collection, streaming and checkpoint restoration use the same transitions.

## Units of execution

| Unit            | Begins                                     | Ends                                                 |
| --------------- | ------------------------------------------ | ---------------------------------------------------- |
| Run             | Host admission with fresh `RunId`          | Local terminal settlement after cleanup              |
| Step            | Primary preparation or batch restoration   | Response disposition or abandonment                  |
| `ModelAttempt`  | Entry into cancellable primary model work  | Producer settlement and attempt cleanup              |
| Tool batch      | Acceptance of a response requiring replies | Complete reply group or recorded pending obligations |
| Owned execution | Admission by an execution owner            | Owner's terminal evidence                            |

A Run retains its identity, bound context, usage accumulator, and accepted progress across attempts.
Each new unit of primary model work receives a fresh `ModelAttemptId`. A provider repair or
fallback can start another metered generation inside that attempt.
An attempt covers request hooks, streaming, response classification, and settlement of that model work.
Its cancellation scope excludes tool execution, review, external waits, and child Runs.

A compaction request or inference performed by a tool belongs to its own operation.
It never becomes the primary preemption target merely because it uses the same Model.

## Driver transitions

```mermaid
stateDiagram-v2
    [*] --> Binding
    Binding --> Restoring: selected predecessor
    Binding --> Preparing: fresh input
    Restoring --> Settling: rebind pending batch
    Restoring --> Preparing: ready history or suspended generation
    Restoring --> Closing: incompatible or blocked
    Preparing --> Generating: step ready
    Generating --> Draining: preempt or interruption
    Generating --> Settling: accepted response
    Generating --> Waiting: provider suspension
    Waiting --> Closing: sealed suspension
    note right of Waiting
        A new Run restores a suspended generation
        with a fresh attempt and resumed usage.
    end note
    Draining --> Preparing: preempted
    Draining --> Recovering: eligible failure
    Draining --> Closing: terminal cause
    Recovering --> Preparing: continuation ready
    Settling --> Preparing: replies or more input
    Settling --> Waiting: deferred batch
    Settling --> Closing: output or terminal failure
    Binding --> Closing: binding failure
    Preparing --> Closing: preparation failure
    Recovering --> Closing: cancelled or exhausted
    Closing --> Terminal: ownership classified and cleanup attempted
    Terminal --> [*]
```

Cancellation and unrecoverable failure can enter closing from any active state.
An active producer first drains or is fenced. An entered scope always follows its exit contract.
A rejected Host admission creates no driver. Every admitted Run that settles has one local outcome.

### Start and restore

The Host supplies one authorized binding set and, when continuing, an authoritative predecessor.
The driver validates the lineage, state, active capability data, and pending evidence before dispatch.
It applies each accepted deferred result once and preserves completed siblings.
A restoration failure cannot fall through to a fresh conversation.

Creating a stream acquires bindings but starts no generation or tool work. The first drive
request starts execution. Closing an unstarted stream releases acquired resources. A collecting
caller drains the same stream.

Emit `run_started` once after successful Run preparation, including for a zero-request Run.
Binding or setup failure before that point produces a failed outcome without `run_started`;
[AG-UI](15-ag-ui-stream-protocol-and-display.md) can project it as a first-frame `RUN_ERROR`.

### Provider suspension

An explicit [provider suspension](04-models-providers-and-output.md) closes the attempt with
its original generation correlation, provider origin, continuation requirements, partial usage
and pending inputs. Seal a `Waiting` cut and unwind to a suspended result. No open response
becomes an accepted batch merely by suspending.

A Host resumes by starting a fresh Run and attempt. Validate the exact predecessor, compatible
route, current authority and [continued usage scope](14-usage-pricing-and-observability.md)
with `resume_usage = true`. Continue the original generation without new admission or a second
contribution. If validation fails, stop before dispatch. Keep queued inputs for the next legal
request rather than changing the suspended request.

### Step and acceptance

1. Prepare the current context, pending inputs, Model route, output contract, and immutable tool surface.
2. Establish the request's history boundary and correlate incorporated input identities.
3. Start one primary attempt and attribute observations and usage to its actual requests.
4. Classify the response after required request hooks and stream completion checks.
5. Accept a complete eligible response or drain the unsuccessful attempt.
6. For an accepted response, settle calls and output under the prepared step's contracts.
7. Leave the step and choose another step, recovery, suspension, or a terminal candidate.

At a continuing, settled step boundary the driver consumes `DriverAction` proposals by default,
including under `EmbeddedHost`. A `Nudge` appends an unbound policy correction to the next
request. Coalesce `RequestCompaction` proposals into one [compaction](07-checkpoints-context-and-compaction.md)
before adding nudges. Handoff stays a Host decision. `with_driver_actions(false)` disables built-in
consumption without suppressing sink events. Actions cannot reopen a terminal or suspended step.

The driver serializes response acceptance against preemption.
If preemption wins, no call from that response dispatches.
If acceptance wins, the batch keeps its obligations and subsequent steering follows settlement rules.
A late provider update cannot cross that boundary and create a second disposition.

[Output selection](04-models-providers-and-output.md) identifies eligible candidates.
[Tool settlement](05-tools-permissions-and-deferred.md) determines replies and pending requests.
The driver resolves queued input before sealing an otherwise final candidate.

## Steering admission

`SteeringAdmission` is the submission and its admission result event. The caller supplies a
requested `HandoffMode`. The receipt records that mode, the actual action, submission identity
and committed position. `DeliveryEvidence` tracks subsequent delivery independently.

Before submitting, the authorized source supplies `(source, input_id)` for the semantic input
and a `submission_id` for the offer. Scope both correlations to the lineage and source. The
admission owner serializes duplicates: an identical retry returns the recorded disposition or
joins the in-flight submission. Reusing an identity for different content, or a submission ID for
a different request, conflicts. Another submission cannot enqueue an already pending or consumed
input. The Host retains these correlations through its redelivery and recovery window. After
retention loss, absence alone cannot establish eligibility to submit again.

| Driver state                                                                  | `Queued`                   | `BestEffortPreempt`        | `StrictPreempt`                 |
| ----------------------------------------------------------------------------- | -------------------------- | -------------------------- | ------------------------------- |
| Unstarted, binding or not yet accepting                                       | Wait for admission to open | Wait for admission to open | Wait for a supported action     |
| Between steps, ready to use input now                                         | Queue                      | Queue                      | Queue for immediate preparation |
| Active primary attempt, including request hooks                               | Queue                      | CancelAttempt              | CancelAttempt                   |
| Transferable tool waits                                                       | Queue                      | ReleaseWait                | ReleaseWait                     |
| Interruptible observation only                                                | Queue                      | YieldObservation           | YieldObservation                |
| Active handoff accepting another input                                        | Queue                      | Join                       | Join                            |
| Non-transferable call, pending approval or mixed batch with a blocking member | Queue                      | Queue                      | Wait for eligibility or reject  |
| Recovery delay or preparation without a supported handoff                     | Queue when accepting       | Queue when accepting       | Wait for eligibility or reject  |
| Sealed waiting or deferred cut, closing or terminal                           | Reject                     | Reject                     | Reject                          |

Strict mode requires a Host-bound `ToolExecutionRuntime` even during generation. A known missing
runtime rejects it immediately. Best effort without a runtime queues. While admission is closed
temporarily, wait within the same budget. Invalid input, guard rejection or closure fails every mode.

A mixed batch qualifies for immediate handoff only when every active blocking wait supports the
selected transition. Later admissions in that batch retain the same eligibility checks.

### Readiness budget

An admission has one finite readiness budget, five seconds by default for immediate steering.
It covers initial binding readiness, transitions through recovery, and waiting on unsupported active work.
A wake-up, spurious notification, or change of step never resets the deadline.
A shorter caller deadline or cancellation takes precedence.

While waiting, ownership stays with the caller and active work continues. Waiting reserves no
position. Expiry yields `steering_timeout`; closure yields `run_not_active`. Both leave the
submission unaccepted. An existing handoff can accept another input only while it can join the
same ordered sequence.

### Atomic acceptance

Validation, capacity preparation, and other potentially failing preparation precede the guard.
At the acceptance boundary the driver performs one non-yielding critical section:

1. Recheck liveness, caller cancellation, deadline, capacity, readiness, and active work ownership.
2. Choose the action for the requested `HandoffMode` and reserve the position and signal.
3. Invoke the optional synchronous `before_accept` guard as the **last fallible action**.
4. On guard success, enqueue exactly once and commit the selected handoff signal before yielding.

The guard runs at most once per submission. It reads current Host authority synchronously,
performs no I/O or reentrant driver operation, and returns approval or rejection.
A readiness retry precedes guard invocation. Rejection ends the submission; success leaves
only infallible work before commitment.

```mermaid
sequenceDiagram
    participant H as Host
    participant D as RunDriver
    participant W as Active work
    H->>D: input, admission, guard
    D->>D: validate and wait within budget
    critical Non-yielding acceptance
        D->>D: recheck and choose handoff
        D->>H: synchronous guard
        H-->>D: authorized
        D->>D: enqueue and commit signal
    end
    D-->>H: accepted identity, requested mode and actual action
    D->>W: carry out handoff if selected
    W-->>D: settlement evidence
    D->>D: incorporate input at eligible boundary
```

Cancellation observed before commitment leaves the input with its caller. After commitment,
caller cancellation, a lost reply or observer backpressure cannot retract acceptance. Resolve an
uncertain acknowledgement by the original submission identity.

### Handoff actions

| Receipt action     | Observable result                                                                          |
| ------------------ | ------------------------------------------------------------------------------------------ |
| `Queue`            | Preserve input order for the next eligible boundary; between steps, prepare it immediately |
| `CancelAttempt`    | Signal primary cancellation once and drain the attempt                                     |
| `ReleaseWait`      | Request eligible batch wait release through the execution owner                            |
| `Join`             | Append to the same handoff while its original signal and cleanup continue                  |
| `YieldObservation` | End only the bounded observation, preserving the observed resource or child                |

Strict mode permits `Queue` only at a boundary ready for immediate incorporation. Best effort
selects once. [Child waits](08-delegation-and-external-acp.md) and
[browser handback](11-multi-browser-and-live-desktop.md) can yield observation immediately
without issuing a retained execution receipt.

During primary generation, the driver fences the producer, drains model work, and normalizes eligible history.
It starts replacement generation only after settling the old attempt.
A request hook within the primary attempt follows the same cancellation boundary.

During tool work, the handoff covers the batch, including calls admitted later in it.
The driver preserves review, argument validation, sequencing, execution policy, and reply obligations.
An eligible wait can return a retained receipt or an already available result.
[Execution ownership](06-execution-ownership-and-effect-recovery.md) defines which waits can be released.
The next primary step starts with ordinary foreground policy.

An unsupported invocation keeps its owner even when a caller requests background execution.
An auxiliary request inside a tool follows that tool's ownership.
Repeated steering cannot repeat a mutation, cancel transferred work or restart attempt cleanup.

### Delivery evidence

| `DeliveryEvidence`      | Required evidence and action                                                                                                                               |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Accepted`              | The driver committed the input and its position. Track the original submission.                                                                            |
| `Pending`               | An accepted input is still queued at the observed frontier. Preserve its place.                                                                            |
| `Incorporated`          | The accepted canonical request contains the semantic identity. Keep it consumed across recovery.                                                           |
| `ConfirmedNotDelivered` | The owner proves non-acceptance or final exclusion before incorporation, with no pending delivery left. Only then may policy authorize another submission. |
| `Unknown`               | Acceptance or disposition cannot be established. Reconcile the original identity before considering resubmission.                                          |

`Pending` refines acceptance; it does not reset it. Missing acknowledgement, worker loss or
absence from an older cut cannot overturn known evidence. A caller with no authoritative answer
reports `Unknown`. Durable publication is a separate Host fact. Neither a provider response nor
display delivery is required to establish canonical incorporation.

At the next legal boundary, incorporate queued inputs in acceptance order. Keep their identities
through interruption. A [checkpoint](07-checkpoints-context-and-compaction.md) carries pending
inputs at its own frontier; enqueue alone does not publish a cut.

Terminal selection and admission share a fence.
If acceptance wins, process the input or report it pending for explicit Host disposition.
If closing wins, admission fails. A pending item cannot disappear behind a completed output.
Cancellation stops automatic continuation; the Host decides any subsequent delivery.

## Model recovery policy

`ModelRecoveryPolicy` governs replacement generation after a failed primary attempt.
It is disabled by default. Enabling it supplies a finite consecutive-failure budget,
transient backoff, an output-limit switch, and a continuation input or factory.
An enabled policy defaults to five attempts per failure streak, including the first failed attempt.

### Classification

The driver classifies primary model failures using the specific cause preserved by the adapter.
A more specific permanent cause takes precedence over a generic transient status.

| Cause                                                                        | Disposition                                                |
| ---------------------------------------------------------------------------- | ---------------------------------------------------------- |
| Timeout, connection loss, read/write failure or remote protocol interruption | Eligible transient failure                                 |
| HTTP `408`, `429`, `500`, `502`, `503`, `504`, `529`                         | Eligible unless a more specific permanent cause applies    |
| Recognized empty stream or missing required end marker                       | Eligible transient failure                                 |
| Explicit output-token exhaustion                                             | Eligible continuation when `retry_output_limit` is enabled |
| Explicit context-window exhaustion                                           | Context management path, never output continuation         |
| Authentication, certificate verification, permanent quota or billing failure | Terminal for this policy                                   |
| Content filtering, unsupported request, malformed output or unknown cause    | No automatic model recovery                                |
| Cancellation, preemption, deferred work or provider suspension               | Follow the corresponding control transition                |

A typed provider timeout, rate limit, unavailable service, or overload can establish a transient cause
without an HTTP response. A known HTTP status remains subject to the status list.
A partial response alone supplies no transient classification.

An explicit output limit rejects the response before output validation or ordinary tool dispatch.
A retained raw context-limit cause overrides a generic length marker.
A missing optional finish reason alone is not truncation.
Eligible context failures enter [context management](07-checkpoints-context-and-compaction.md).

Tool, validator, limit, capability and storage errors follow their own failure policies.
A provider-local exact repair belongs to [model projection](04-models-providers-and-output.md).
The driver never classifies a failed tool's network operation as a failed primary model request.

### Budget and delay

A failed eligible attempt increments the current streak once.
When the count reaches `max_attempts`, the driver stops instead of scheduling another attempt.
Transient failures and output-limit continuations share this counter.
`max_attempts = 1` permits the initial attempt and no replacement for failure.

An accepted complete primary response resets the streak and backoff, including a response that requests tools.
Partial streams, rejected responses, auxiliary requests and tool results do not reset it.
A steering preemption neither spends nor replenishes the budget.
A failure already classified before steering keeps its charge.

The streak is local to the Run. Attempt identity, usage, and observation order remain cumulative.
Run-wide usage limits apply independently and can prevent an otherwise eligible retry.
[Usage accounting](14-usage-pricing-and-observability.md) includes actual work from interrupted attempts.

For one-based retry index `n`, the transient delay ceiling is `min(initial × 2^(n-1), maximum)`.
The delay is sampled uniformly from half the ceiling through the ceiling.
The default initial and maximum delays are one and thirty seconds.
Zero disables waiting. Output-limit continuation uses zero delay and the same retry index.
All waits and continuation factories observe cancellation.

### Replacement generation

1. Fence further updates from the failed attempt and settle its known usage.
2. Preserve completed messages. Normalize only the interrupted boundary under
   [history rules](01-messages-content-and-history.md).
3. Retain pending input, completed replies, unresolved effects and current Run bindings.
4. Inspect provider-native activity. Reconcile the original operation or establish that the new
   projection excludes any possible repeat. If neither is possible, stop with unresolved effect
   evidence. A transient error or continuation prompt alone never permits replay.
5. Check budgets and limits, wait when required and obtain the continuation input.
6. Prepare a fresh step and allocate a new attempt identity.

The default continuation asks for unfinished text without repetition, a complete replacement structured value
or call rather than a suffix, and verification before repeating uncertain work.
For truncated undispatched calls it can name the tools and request smaller or split operations.
It excludes raw partial arguments and distinguishes output calls from executable tools.

A configured prompt or factory takes precedence and receives the current retry index and safe cause.
A failed factory ends recovery. Keep the selected route and output limit for replacement.
Apply queued input once in acceptance order at the next legal boundary, after any required tool
replies and before the new request is sealed. Preserve earlier observations, completed tools and
consumed deferred results.

## Cancellation and teardown

Run cancellation closes admission, stops new primary requests and dispatch, and wakes pending waits.
It differs from cancelling one steering submission, preempting an attempt, or dropping a display observer.
Abandoning the owning Run stream initiates shutdown unless another explicit owner has taken responsibility.

The driver settles its resources in causal order:

1. Seal ordinary admission and fence late producers against the chosen closing boundary.
2. Drain model work and settle tool waits by completion, transfer or recorded uncertainty.
3. Preserve known usage, pending input, call dispositions, and evidence needed for reconciliation.
4. Leave entered scopes in [reverse lifecycle order](02-sdk-composition-and-capabilities.md).
5. Finalize the outcome and release it to the terminal consumer.

When a cleanup deadline expires, fence late writes and identify each outstanding owner or
uncertain effect. A transferred execution can outlive its Run. A deadline proves neither
non-dispatch nor rollback.

After cause classification and all required cleanup attempts, a drained `RunStream`
delivers exactly one `RunResultEvent`, including when cleanup failed or work remains
under an identified owner. Preserve the primary cause and structured cleanup issues. A required
cleanup failure turns otherwise clean completion or suspension into `failed`; cancellation stays
`cancelled`. Preserve pending obligations on either path.

The terminal item closes production. A crash, abandoned consumer or broken stream can leave
[delivery](14-usage-pricing-and-observability.md#terminal-delivery) truncated. Never synthesize
a missing outcome. Later Host publication and execution notices have their own boundaries.

## Terminal outcomes and SafeFailure

A Run completes with validated output, suspends with explicit continuation obligations,
ends cancelled, or fails with a `SafeFailure`.
A Host hard stop that prevents settlement leaves the Host to reconcile the last authoritative evidence.
It cannot be reported as an observed clean cancellation.

| Failure category        | Examples                                                     | Recovery owner            |
| ----------------------- | ------------------------------------------------------------ | ------------------------- |
| Input or binding        | Invalid content, missing dependency, incompatible definition | Caller or Host            |
| State or integrity      | Invalid lineage, missing required blob, migration failure    | Checkpoint owner          |
| Model or transport      | Permanent provider error, exhausted recovery                 | Model route owner         |
| Output or limit         | Validation exhausted, spend or request limit reached         | Definition or Host policy |
| Tool or execution       | Required tool failure, unresolved ownership                  | Execution owner           |
| Capability or lifecycle | Admission hook, required resource or cleanup failure         | Bound capability or Host  |
| Internal                | Broken driver invariant                                      | Harness diagnostics       |

`SafeFailure` carries a stable category and code, safe explanatory text, allowed correlation,
and relevant retry or effect evidence. A recovery hint is not authorization to replay.
Private diagnostics retain underlying causes under Host access policy.
Public failures exclude credentials, private reasoning, raw provider bodies and unrestricted arguments.

Unknown safe codes remain failures within their category. Unknown effect dispositions remain
unresolved across versions.

## Conformance vectors

1. **Admission race.** Strict steering wakes twice during unsupported work, then expires.
   The guard never runs, input stays unaccepted, and the invocation continues once.
2. **Guard boundary.** A ready guard rejects a stale generation. No enqueue or handoff occurs.
   On success, later event backpressure cannot turn the accepted input into a timeout.
3. **Best effort.** An unsupported call is active. Best effort enqueues once with queue mode;
   strict admission under the same conditions waits or rejects.
4. **Preemption race.** Preemption wins before response acceptance. The driver drains the old attempt,
   ignores late calls, retains usage, and starts a fresh attempt without spending recovery budget.
5. **Shared streak.** With a budget of three, a timeout, output limit, and timeout exhaust recovery.
   An accepted tool response between failures instead resets the streak.
6. **Tool handoff.** A retained mutation and a completed sibling precede new steering.
   The next request contains both truthful replies before the input and no duplicate dispatch.
7. **Closing race.** Accepted input arrives as an output candidate becomes valid.
   The driver incorporates it or reports it pending; a submission after the fence is rejected.
8. **Exit failure.** Cleanup fails after a valid answer. The terminal item follows all required exits,
   reports failure, and preserves the actual dispositions of previously dispatched work.
9. **Lost acknowledgement.** Lose a successful submission reply. Resolve the original identity;
   an identical retry returns its evidence with one guard call in total. Different input conflicts.
   A missing record after loss stays `Unknown` until the owner proves non-delivery.
10. **Observation yield.** Immediate steering releases a browser handback wait without a retained
    execution. Queued steering leaves that same wait intact.
11. **Suspension.** Resume a confirmed provider suspension with fresh Run and attempt identities
    but the same accounting contribution. Reject a missing usage scope before provider contact.
12. **Uncertain native work.** Lose a stream after a native action. A transient classification
    alone cannot schedule a replacement that repeats the action.
13. **Pre-start failure.** Binding fails on first drive. A drained stream reports a single failed
    terminal without `run_started`. Cancelling during cleanup retains cancellation and cleanup issues.
