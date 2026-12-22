# Run driver, steering, and recovery

One `RunDriver` owns the transitions of a logical Run.
It orders input acceptance, primary generation, tool settlement, recovery, and termination.
Collecting a result, streaming observations, and continuing from a checkpoint all enter this driver.
A Host controls authorization and persistence independently of the driver's local progress.

## Units of execution

| Unit            | Begins                                     | Ends                                                 |
| --------------- | ------------------------------------------ | ---------------------------------------------------- |
| Run             | Host admission with fresh `RunId`          | Local terminal settlement after cleanup              |
| Step            | Preparation of one primary decision        | Response disposition or abandonment                  |
| `ModelAttempt`  | Entry into cancellable primary model work  | Producer settlement and attempt cleanup              |
| Tool batch      | Acceptance of a response requiring replies | Complete reply group or recorded pending obligations |
| Owned execution | Admission by an execution owner            | Owner's terminal evidence                            |

A Run retains its identity, bound context, usage accumulator, and accepted progress across attempts.
Each primary generation receives a fresh `ModelAttemptId`.
An attempt covers request hooks, streaming, response classification, and settlement of that model work.
Its cancellation scope excludes tool execution, review, external waits, and child Runs.

Provider-local repairs can make multiple provider requests inside one attempt.
A compaction request or inference performed by a tool belongs to its own operation.
It never becomes the primary preemption target merely because it uses the same Model.

## Driver transitions

```mermaid
stateDiagram-v2
    [*] --> Binding
    Binding --> Restoring: selected predecessor
    Binding --> Preparing: fresh input
    Restoring --> Settling: pending batch
    Restoring --> Preparing: ready history
    Restoring --> Closing: incompatible or blocked
    Preparing --> Generating: step ready
    Generating --> Draining: preempt or interruption
    Generating --> Settling: accepted response
    Draining --> Preparing: preempted
    Draining --> Recovering: eligible failure
    Draining --> Closing: terminal cause
    Recovering --> Preparing: continuation ready
    Settling --> Preparing: replies or more input
    Settling --> Closing: output or suspension
    Binding --> Closing: binding failure
    Preparing --> Closing: preparation failure
    Recovering --> Closing: cancelled or exhausted
    Closing --> Terminal: ownership settled and cleanup complete
    Terminal --> [*]
```

Cancellation and unrecoverable failure can enter closing from any active state.
An active producer first drains or is fenced. An entered scope always follows its exit contract.
A rejected admission creates no live driver. A Run that has started reports a single local outcome.

### Start and restore

The Host supplies one authorized binding set and, when continuing, an authoritative predecessor.
The driver validates the lineage, state, active capability data, and pending evidence before dispatch.
It applies each accepted deferred result once and preserves completed siblings.
A restoration failure cannot fall through to a fresh conversation.

The streaming entry point separates binding from consumption.
Creating a stream does not start generation or invoke tools. The first drive request starts execution.
Closing an unstarted stream releases any resources it acquired.
A collecting caller drives the same stream to settlement.

### Step and acceptance

1. Prepare the current context, pending inputs, Model route, output contract, and immutable tool surface.
2. Establish the request's history boundary and correlate incorporated input identities.
3. Start one primary attempt and attribute observations and usage to its actual requests.
4. Classify the response after required request hooks and stream completion checks.
5. Accept a complete eligible response or drain the unsuccessful attempt.
6. For an accepted response, settle calls and output under the prepared step's contracts.
7. Leave the step and choose another step, recovery, suspension, or a terminal candidate.

The driver serializes response acceptance against preemption.
If preemption wins, no call from that response dispatches.
If acceptance wins, the batch keeps its obligations and subsequent steering follows settlement rules.
A late provider update cannot cross that boundary and create a second disposition.

[Output selection](04-models-providers-and-output.md) determines whether an accepted response yields a candidate.
[Tool settlement](05-tools-permissions-and-deferred.md) determines which replies or pending requests it creates.
The driver resolves queued input before sealing an otherwise final candidate.

## Steering admission

`SteeringAdmission` specifies the caller's requirement for accepting one semantic input.
`HandoffMode` describes the action selected at acceptance.
`DeliveryEvidence` records what the driver can prove about that input afterward.
These dimensions remain separate in both the API and observations.

| `SteeringAdmission` | Readiness requirement                               | Selection when preemption is unavailable        |
| ------------------- | --------------------------------------------------- | ----------------------------------------------- |
| `Queued`            | Active accepting mailbox                            | Queue for the next eligible boundary            |
| `BestEffortPreempt` | Active accepting mailbox                            | Queue once without waiting for unsupported work |
| `StrictPreempt`     | Active mailbox, bound runtime and supported handoff | Wait within budget or reject                    |

Strict admission requires a Host-supplied `ToolExecutionRuntime`, including during generation.
A missing runtime rejects strict input immediately.
Best effort without a runtime selects ordinary queueing.
An invalid payload, closed Run, guard rejection, or exhausted readiness deadline remains a failure in every mode.

### Readiness budget

An admission has one finite readiness budget, five seconds by default for immediate steering.
It covers initial binding readiness, transitions through recovery, and waiting on unsupported active work.
A wake-up, spurious notification, or change of step never resets the deadline.
A shorter caller deadline or cancellation takes precedence.

Waiting leaves input with the caller. It reserves no queue position and requests no interruption.
An unsupported call keeps its original ownership while strict admission waits.
A timeout returns `steering_timeout`; closure or termination returns `run_not_active`.
Neither outcome cancels the call or schedules a later submission.

Readiness means the driver can select a legal handoff for its current state.
An inactive mailbox, closing scope, or attempt still in a non-admitting transition cannot accept by prediction.
Repeated requests during an existing handoff can share its signal when the input can join the same pending sequence.

### Atomic acceptance

Validation, capacity preparation, and other potentially failing preparation precede the guard.
At the acceptance boundary the driver performs one non-yielding critical section:

1. Recheck liveness, caller cancellation, deadline, capacity, readiness, and active work ownership.
2. Select the allowed `HandoffMode` and prepare the identity, enqueue position, and handoff signal.
3. Invoke the optional synchronous `before_accept` guard as the **last fallible action**.
4. On guard success, enqueue exactly once and commit the selected handoff signal before yielding.

The guard runs at most once per submission. It reads current Host authority synchronously,
performs no I/O or reentrant driver operation, and returns approval or rejection.
A readiness retry happens before guard invocation. Guard rejection ends the submission.
No remaining allocation failure, asynchronous send, policy check, or deadline test can reject a successful guard before enqueue.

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
    D-->>H: accepted identity and selected mode
    D->>W: carry out handoff if selected
    W-->>D: settlement evidence
    D->>D: incorporate input at eligible boundary
```

Caller cancellation observed before acceptance leaves no queued input.
Cancellation after acceptance cannot retract the input, even if the caller misses the acknowledgement.
An uncertain caller consults the accepted identity or Host delivery record before submitting again.
An event sink, observer, or durable journal cannot veto an already committed enqueue.

### Handoff modes

| Selected behavior                 | Driver action                                         | Preserved facts                            |
| --------------------------------- | ----------------------------------------------------- | ------------------------------------------ |
| Queue                             | Keep ordinary work running                            | Ordered pending inputs                     |
| Preempt primary generation        | Signal cancellation once and drain the active attempt | Accepted prefix, usage and earlier batches |
| Release eligible foreground waits | Request supported handoff for the current batch       | Invocation identity, review and ownership  |
| Join an active handoff            | Append pending input to the same handoff              | Original signal and cleanup progress       |

A supported immediate transition between steps can proceed directly to the next preparation with pending input.
Strict admission never converts an unsupported handoff to an ordinary queue acknowledgement.
Best effort makes its selection once; no catch-and-resubmit path creates a second enqueue.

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
Repeated steering never issues another mutation, cancels an already transferred execution, or restarts attempt cleanup.

### Delivery evidence

| Evidence             | Required basis                                                    |
| -------------------- | ----------------------------------------------------------------- |
| Accepted             | Committed input identity and position in the Run                  |
| Pending              | Accepted input without canonical incorporation evidence           |
| Incorporated         | Matching input identity in the accepted canonical request history |

A handoff request proves neither completed interruption nor incorporation.
The admission deadline ends at enqueue. It does not bound event delivery or the next model response.
Durable acknowledgement is a separate Host fact, established only by a fenced commit.
A Host can acknowledge persistence while local delivery evidence still says pending.
Incorporation records canonical input, independent of provider receipt, generation, or display delivery.

The driver consumes pending input in acceptance order at the next legal history boundary.
It preserves the identity when an interrupted request already incorporated the input.
A checkpoint retains accepted but unincorporated input under [continuation rules](07-checkpoints-context-and-compaction.md).
There is no unconditional checkpoint write on enqueue.

Terminal selection and admission share a fence.
If acceptance wins, the driver continues with the input when possible, or reports it pending for explicit Host disposition.
If closing wins, admission fails. A pending item cannot disappear behind a completed output.
Cancellation stops automatic continuation; the Host decides any subsequent delivery.

## Model recovery policy

`ModelRecoveryPolicy` governs replacement generation after a failed primary attempt.
It is disabled by default. Enabling it supplies a finite consecutive-failure budget,
transient backoff, an output-limit switch, and a continuation input or factory.
An enabled policy defaults to five attempts per failure streak, including the first failed attempt.

### Classification

The driver classifies the cause at the primary model boundary, retaining specific causes through adapter wrapping.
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
An explicit context failure enters [context management](07-checkpoints-context-and-compaction.md) only when eligible.

Tool errors, validator retries, usage limits, failed capabilities, and storage failures belong to their own boundaries.
A provider-local exact repair belongs to [model projection](04-models-providers-and-output.md).
The driver never classifies a failed tool's network operation as a failed primary model request.

### Budget and delay

A failed eligible attempt increments the current streak once.
When the count reaches `max_attempts`, the driver stops instead of scheduling another attempt.
Transient failures and output-limit continuations share this counter.
`max_attempts = 1` permits the initial attempt and no replacement for failure.

An accepted complete primary response resets the streak and backoff, including a response that requests tools.
Headers, tokens, closed parts, rejected responses, successful auxiliary calls, and completed tool work do not reset it.
A steering preemption neither spends nor replenishes the budget.
A failure already classified before steering keeps its charge.

The streak is local to the Run. Attempt identity, usage, and observation order remain cumulative.
Run-wide usage limits apply independently and can prevent an otherwise eligible retry.
[Usage accounting](14-usage-pricing-and-observability.md) includes actual work from interrupted attempts.

For one-based retry index `n`, the transient delay ceiling is `min(initial × 2^(n-1), maximum)`.
The delay is sampled uniformly from half the ceiling through the ceiling.
The default initial and maximum delays are one and thirty seconds.
A zero delay setting disables waiting. Output-limit continuation uses zero delay and the same retry index sequence.
All waits and continuation factories observe cancellation.

### Replacement generation

1. Fence further updates from the failed attempt and settle its known usage.
2. Preserve completed messages and normalize only the explicitly interrupted boundary under [history rules](01-messages-content-and-history.md).
3. Retain pending input, completed replies, unresolved effects, and the selected Run bindings.
4. Check budget and Run limits, wait when required, and obtain the continuation input.
5. Prepare a fresh step and allocate a new attempt identity.

The default continuation asks for unfinished text without repetition, a complete replacement structured value
or call rather than a suffix, and verification before repeating uncertain work.
For truncated undispatched function calls it can name the tools and request smaller arguments or split operations.
It excludes raw partial arguments and distinguishes output calls from executable tools.

A configured prompt or factory takes precedence and receives the current retry index and safe cause.
A failed factory ends recovery. Replacement generation keeps the chosen Model and output limit.
It never reinjects consumed deferred results, repeats completed tools, or retracts observations already emitted.

## Cancellation and teardown

Run cancellation closes admission, stops new primary requests and dispatch, and wakes pending waits.
It differs from cancelling one steering submission, preempting an attempt, or dropping a display observer.
Abandoning the owning Run stream initiates shutdown unless another explicit owner has taken responsibility.

The driver settles its resources in causal order:

1. Seal ordinary admission and fence late producers against the chosen closing boundary.
2. Drain active model work and settle tool waits through completion, supported transfer, or recorded uncertainty.
3. Preserve known usage, pending input, call dispositions, and evidence needed for reconciliation.
4. Leave entered scopes in [reverse lifecycle order](02-sdk-composition-and-capabilities.md).
5. Finalize the outcome and release it to the terminal consumer.

An owner applies its cleanup deadline. If work cannot drain, the driver fences late writes and records
what remains outstanding under an identified owner or as an uncertain effect.
A deadline cannot manufacture successful cleanup, verified non-dispatch, or rollback.
A transferred execution can remain active after the Run terminates.

The terminal item follows required cleanup. No producer can append another Run item after it.
An observer disconnect can prevent delivery without changing a settled effect.
Host publication, optional post-run work, and later execution-owner notices use their own boundaries.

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
Credentials, opaque reasoning, raw provider bodies, and unrestricted tool arguments stay out of public failures.

Cleanup failure preserves an earlier primary cause and prevents an otherwise clean success.
A cancellation retains its cancellation disposition and any cleanup issues.
Readers preserve unknown safe codes as failures and use the category when supported.
An unknown effect disposition remains unresolved across versions.

## Conformance Vectors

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
