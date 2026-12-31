# Delegation and external ACP

OwlAgent supports three distinct ownership relationships. An inline child advances inside the
parent Run. A Host-managed async child advances under its own scheduling and continuation
authority. An external ACP peer runs its own agent loop and accepts prompt turns over an
admitted connection. Choosing one relationship never silently switches to another.

| Relationship       | Execution owner         | Continuation owner                    | Parent sees                                  |
| ------------------ | ----------------------- | ------------------------------------- | -------------------------------------------- |
| Inline child       | Parent Harness stack    | Nested state in parent continuation   | Forwarded child events and bounded result    |
| Host-managed child | Host `SubagentOperator` | Host's independent child Thread       | Acceptance, authorized queries, and delivery |
| External ACP peer  | External agent          | Peer session and Host session binding | Separately authorized prompt and observation |

[SDK composition and capabilities](02-sdk-composition-and-capabilities.md) owns the build
boundary. [Checkpoints, context, and compaction](07-checkpoints-context-and-compaction.md) owns
state and reference closure. This chapter owns delegation topology, lifecycle, and the
client-side ACP boundary.

## Authored child graph

An executable definition names its immediate children in an immutable roster. Each child is a
complete reusable definition with its own Model selection, instructions, tools, Capabilities,
output, and declared child edges. Build resolves all declared edges, rejects duplicate immediate
names and cycles before execution, and validates the finite graph even when a branch has not yet
been invoked. Sharing a definition across edges does not share child identity, state, or budget
accounting.

A declared edge sets context projection, identity derivation, and limit ceilings. Parent input
can project selected history, an explicit summary, or only the requested task according to that
edge. Preserve source annotations and instruction authority. A summary-only edge carries the
summary alone. The Host supplies authorized resources separately from projected content.

First creation allocates a fresh child `ThreadId` and `RunId`. Each continuation advances the
same child Thread under a new `RunId`. Restoring a parent restores its references; a child
advances only on a separately admitted invocation. The child retains parent and edge provenance.
Its authority comes from the approved edge and fresh bindings, including explicit resource
grants even when the child shares the parent's actor identity.

Inline children inherit the captured `RunConfiguration` and cost policy. Each applies its own
definition, edge ceilings and any narrower Host limits, and records usage in a separate ledger.
Attributed usage and display rollup follow
[Usage, pricing, and observability](14-usage-pricing-and-observability.md) and
[AG-UI stream protocol and display](15-ag-ui-stream-protocol-and-display.md).

## Inline delegation

```mermaid
sequenceDiagram
    participant P as Parent Run
    participant C as Inline child Run
    participant S as Parent continuation
    P->>C: Resolve edge and run with narrowed bindings
    C-->>P: Forward observations with child provenance
    alt Complete child frontier
        C-->>S: Child state and reference closure
        C-->>P: Bounded result
    else Interrupted or failed advance
        C-->>P: Bounded failure and applicable safe frontier
    end
```

Inline `delegate` runs to a completed child frontier before returning its result. An opaque
inline reference identifies this continuation within the parent state. `resume_subagent`
resolves that exact reference, stable child name, and compatible stored definition identity
before advancing it. Admission claims the expected child frontier exclusively. An unknown or
stale reference, or a competing advance of the same frontier, fails before child dispatch. A
caller retrying after a conflict must first select the current frontier. Separate eligible
children may advance independently.

The nested `HarnessState` stores child identity, canonical history, versioned state, and
references under the parent checkpoint. If externalized, its ref closure includes both its own
blob and every descendant blob required for restoration. A successful inline return follows
capture of the complete child state. Parent publication makes it durable; a completed tool
return by itself does not. A parent fork allocates fresh inline Thread identities recursively
under the checkpoint contract.

An inline child can borrow an authorized Environment view for the parent's active lifetime. That
view is pinned to admitted incarnations and inherits no mount-mutation authority. Closing the
child does not close parent mounts; child state does not export those Environment targets. A
trusted binding factory can narrow shared context and supply explicit child resources without
replacing the inherited Run configuration or expanding the borrowed scope.

Parent browser bindings never flow implicitly to an inline child. An explicitly delegated
browser binding creates an isolated `BrowserScope` and reference owner; tab references and
observation handles from the parent cannot be reused or reconstructed from copied context.
[Multi-browser and live desktop](11-multi-browser-and-live-desktop.md) owns browser activation,
control, and cleanup.

### Inline failure and suspension

Inline children inherit the effective direct-network ceiling and can narrow it. Async plans
carry the effective value for the Host's fresh authorization, including on recovery. Within a
trace, an inline child uses the parent's authorized `session.id`, even for a different Thread.
An asynchronous child receives only a span link and selects its own trace session.

Inline delegation makes `deferred_tools_supported = false` non-overridable. A definition,
inherited parent value, or bindings factory cannot enable deferred HITL suspension inside the
inline stack. Tools requiring unsupported deferred feedback follow the tool preparation and
failure contract; unexpected deferral becomes a bounded child failure. A pending child batch is
never converted into parent deferred input, and `resume_subagent` consumes new child input, not
deferred feedback.

Parent interruption cancels the inline stack and drains owned work under the Run cleanup
budget. Report the child failure or cancellation and the last complete safe child cut available
to the selected parent checkpoint. With no such cut the interrupted advance supplies no
resumable state. An earlier complete cut remains usable only after reconciling later effects.

Correlate each escaped effect with its original child invocation, target and operation under
[effect recovery](06-execution-ownership-and-effect-recovery.md). A parent publication failure
can leave the child cut behind native work. Recover the original result or retained owner first;
keep an unresolved mutation fenced even when the selected cut predates it. A child needing
independent scheduling or deferred human decisions uses `SubagentOperator`.

Forward each child observation with original child Run/Thread provenance. The display adapter
projects `subagentRunId` without treating the child output, tool returns, or `RUN_FINISHED` as
the parent's. A parent-scoped delegation result remains a separate result. Display gaps do not
reconstruct missing child state.

## Host-managed async delegation

The Harness resolves a declared request to a detached plan: exact built child identity, applied
context, allowed authority and usage ceilings, and detached parent/call correlation. A reusable
executable reference is process-local; a durable operator records how to reconstruct the
authorized definition. The plan contains no live parent Environment, credential, mutable
context, or callback.

`SubagentOperator` implements complete use cases. The Host chooses where to run work, fresh
child `RunBindings`, child Environment, persisted records, storage, and retention. A Host can
narrow the plan but cannot silently substitute a different child on initial admission. Async
mode requires an explicit operator; unavailability never falls back to inline delegation.

| Operation  | Contract                                                                         |
| ---------- | -------------------------------------------------------------------------------- |
| `delegate` | Admit an independent child execution and return an acceptance reference          |
| `info`     | Query one execution or a bounded page under current authority                    |
| `wait`     | Observe one execution or bounded fan-in until the wait budget expires            |
| `steer`    | Offer input under current child binding and return its actual admission evidence |
| `cancel`   | Request cancellation and return an acknowledgement or latest known disposition   |
| `resume`   | Admit a linked execution against a compatible retained child checkpoint          |

The standard model projection validates bounded inputs and responses and distinguishes child
execution selectors from inline references, tool execution receipts, and native ACP session IDs.
The query result may include bounded closed child activity, status, error, resumability, and
final answer text. It does not expose raw child state, private storage paths, provider handles,
credentials, or a second unbounded copy of output. A public selector confers no read, steer, or
cancellation authority.

Binding a `SubagentOperator` enables the four async execution controls even on a definition
with no authored child edges. Declared delegation and resume tools still require authored
edges. A Host can submit a task-only `Delegate::for_leaf` built from a resolved leaf and the
current parent's effective limits; the operator still verifies authority and owns admission.
This path carries no parent history or live resources.

`subagent_info` selects one execution or requests a page of up to 50 items, with an optional
Host-issued cursor and execution status. The cursor is opaque and remains subject to current
caller authority. `subagent_wait` takes one to sixteen distinct execution IDs, a budget, and
`any` or `all` mode. The operator observes the selected executions concurrently without acquiring
ownership. `any` can return after any selected execution settles; `all` waits for all to settle
within the budget. Timeout or parent steering releases the observation, not the children.

### Admission and completion

```mermaid
stateDiagram-v2
    [*] --> Offered
    Offered --> Rejected: Known refusal before acceptance
    Offered --> Accepted: Host admission boundary
    Offered --> Uncertain: Acceptance response lost
    Uncertain --> Accepted: Original receipt found
    Uncertain --> Rejected: Non-admission verified
    Accepted --> Running
    Accepted --> Terminal: Settled before start
    Running --> Waiting: Supported child suspension
    Waiting --> Running: New Run in the same execution
    Running --> Terminal: Completion, failure, cancellation, or loss
    Waiting --> Terminal: Cancelled, expired, or lost
```

The operator binds an admission identity to the parent lineage, originating `CallKey`, operation,
child plan and, for linked resume, exact predecessor execution and checkpoint. Repeating that
identity with the same request recovers the original disposition; changed operands conflict.
A durable Host fences competing writers at the selected child head. Only its current owner can
publish an advance. An uncertain admission blocks replacement until the operator establishes
acceptance or non-admission under the original identity.

Rejection before admission creates no child receipt. An accepted execution can fail to start,
lose its worker, or reach a normal terminal outcome. Success follows the Host's child completion
and checkpoint acknowledgement contract.

A Host supporting deferred child tools retains the exact suspended requests and child checkpoint
under the child's authority. It preflights the complete feedback against the pending batch and
continues the waiting execution under a fresh child Run and the same `ExecutionId`. The parent
can proceed independently. A child receipt or suspend event cannot supply the pending batch.

Wait expiry or an immediate-steering handoff of a top-level wait releases observation and leaves
the child running. A queued parent input does not preempt that wait. `steer` distinguishes
accepted input from model incorporation; `cancel` distinguishes a request from terminal stop.
Neither acknowledgement closes the child or confirms rollback.

### Retention, recovery, and wake

Child status, retained activity, pending decisions, wake delivery, and resumability remain with
the Host. Parent `HarnessState` contains no async job mirror, scheduler state, completion
projection, or current status cache. Parent messages can quote an execution reference as content
without acquiring authority over the child. Closing, cancelling, or restarting the parent Run
does not close the operator or terminate accepted child work.

The operator can let a compatible independent worker survive parent loss, or record loss when
the execution owner is gone. A persisted execution record alone cannot restart a lost child.
A linked `resume` starts a distinct execution from a resumable predecessor, preserving child
Thread and stable roster identity. It validates current authority and the fresh definition
against the exact retained checkpoint, and allocates a new `RunId` and `ExecutionId` with a
`resumed_from` link. If the Host offers independent child-definition configuration, only
separately authorized selection can replace it and must remain within current edge ceilings.

A durable Host selects whether to deliver a final result to an active parent or wake an eligible
idle parent through the normal input boundary. Use original execution identity to correlate
notices and avoid duplicate wakes; a notice is not canonical history or completion authority.
Failed or suppressed wake does not change child truth. An explicit status read can reconcile a
missed notice. Expiry or deletion removes retrieval according to Host policy without changing
the past disposition or granting access to a successor. Host shutdown applies the Host
operator's explicit cleanup policy, independently of ordinary Run closure.

## External Agent Client Protocol sessions

`owlagent-harness/acp` supplies a client for [ACP v1](https://agentclientprotocol.com/).
The peer owns its agent loop, authentication, transcript and native session progression. A
prompt turn can span multiple peer model and tool steps. The Host owns placement, authority,
negotiated callbacks, session association, retention and delivery.

| Surface               | Responsibility                                                              |
| --------------------- | --------------------------------------------------------------------------- |
| Session client        | Initialize a connection; manage admitted session and prompt lifetimes       |
| Local stdio           | Own local process pipes, separate stderr, and settle the owned process tree |
| Connected streams     | Use a single admitted Host channel                                          |
| Environment callbacks | Route files and terminals through the current prompt's Environment view     |
| Host tool bridge      | Expose authorized prepared tools over the selected MCP integration          |
| Observation channel   | Carry root and recognized child updates independently of callback authority |

### Connection, session, and prompt

```mermaid
sequenceDiagram
    participant H as Host
    participant R as Session client
    participant A as ACP peer
    H->>R: Open transport and bind Thread/configuration
    R->>A: initialize
    A-->>R: Protocol and capabilities
    R->>A: session/new, session/resume, session/load, or session/fork
    A-->>R: Session selection
    H->>R: Prompt with fresh authority
    R->>A: session/prompt
    A-->>R: Observations and callback requests
    A-->>R: Prompt result and stop reason
    R-->>H: Settled prompt outcome
```

Initialize each connection with numeric `protocolVersion: 1`. Verify the peer's selected
version, capabilities, required authentication and negotiated extension profile before session
use. The client validates advertised authentication offers and exposes them to the Host even
when authentication or session setup subsequently fails. Only an advertised in-band Agent
method can be selected for `authenticate`.

With a saved association, prefer `session/resume` when supported and use `session/load` when
load is the advertised recovery path. Missing support or a failed recovery ends setup. Updates
replayed by `session/load` remain historical and are excluded from the new prompt's live
observations. The Host records a peer session association independently of `HarnessState` and
checks Thread, peer, and configuration compatibility when restoring it.

A fresh admission uses `session/new` unless the Host requests a fork. A negotiated `session/fork`
requires a valid source ID and returns a distinct valid session ID. The client exposes a confirmed
fork or an explicit peer refusal. A requested fork falls back to `session/new` only when the
`fork` capability is absent (omitted or `null`) and the Host permits fallback. A refusal or
malformed capability never triggers fallback. A fallback session ID must differ from the source.

The Host can supply absolute additional directories and an appended system prompt for setup.
The peer must advertise the corresponding session capabilities for requested values. The same
options apply when creating, loading, resuming, or forking a session. Directory declarations do
not grant callback authority; the Host still maps and authorizes each callback.

A resident connection serves one Thread and configuration association at a time. Bind each
prompt to its connection incarnation, native session, outstanding `session/prompt` request and
fresh callback scope. Admit one prompt at a time. A competing prompt fails without disturbing
the active one. Check callback session and capture the current turn on receipt; check that same
turn again at dispatch. Reject stale callbacks and quarantine late updates. If turn attribution
is ambiguous, retire the connection before another prompt. To reuse a connection after
cancellation, the Host and peer must negotiate `_meta.owlagent.orderedPromptBoundary` and the
peer must acknowledge it in the cancelled turn's response. That acknowledgment promises that
no untagged messages for the old prompt follow its response on the ordered carrier. Reuse also
requires settling the old prompt's callback and steering owners.

Negotiated session close requires an idle session and can leave the carrier open. Connection
close revokes all admissions. A resident peer's own Environment scope can outlive its callbacks.

A local transport uses actual ACP stdin/stdout pipes, isolated from bounded Environment command
output; stderr is diagnostic. The trusted Host selects executable and inherited environment. It
closes the child input and settles owned descendants on transport close. For remote placement
the Host supplies a connected channel and its lifetime contract.

### Session configuration

On `session/new`, `session/resume`, `session/load`, and `session/fork`, the client adopts the
peer's `configOptions`; a null current select value is represented as an empty string. If the standard
field is absent, advertised legacy models and modes become select options. Root session updates
replace the option list, update the corresponding legacy selection, or signal completed
compaction. Updates for a different session or stale prompt do not change the association.

An idle client can query the captured options or request `session/set_config_option`. Legacy
mode and model options use `session/set_mode` and `session/set_model`. Requests have one response
owner. An uncertain outcome retires the connection and does not authorize a replay.

### Steering and cancellation

During an active prompt, negotiated `_session/steering` can send supported multimodal input. A
Host that explicitly supports a compatible negotiated profile can use its text steering only
where the primary extension is absent. Unavailable steering reports unsupported. A possibly
delivered operation cannot be sent again through a different extension, requeued as a new
prompt, or treated as a rejection. Verify delivery evidence at the level the peer exposes.

Follow the [ACP prompt turn](https://agentclientprotocol.com/protocol/v1/prompt-turn):

1. Fence new callbacks when cancellation wins. Send `session/cancel` for the active session and
   answer every pending `session/request_permission` with outcome `cancelled`, distinct from
   selecting a denial option. Discard later decisions for those prompts.
2. Drain correlated updates through the original prompt response. Already admitted actions
   settle with their original scope and evidence. Dispatch of cancellation alone proves neither
   peer stop nor rollback.
3. Preserve the peer's stop reason. `end_turn` completes the turn; `cancelled` confirms a stop.
   Report `max_tokens`, `max_turn_requests` and `refusal` as distinct non-completion outcomes.
   A racing completed turn keeps its actual disposition.
4. On timeout, broken transport, abandonment without a safe drain or missing terminal evidence,
   revoke the binding and prohibit connection reuse. Preserve uncertain delivery and effects;
   resume only through a newly negotiated association.

### Callback authority and Host tools

The client matches the peer's paths against an authorized aggregate view using
[Environments and operations](09-environments-and-operations.md). The Host validates the peer's absolute path in the peer style and maps the callback scope and
read, write or terminal action to an authorized Environment `{alias, path}` reference. Mount
selection belongs to the Host. The Environment validates the mapped path in the selected target
style and fences the exact mount through dispatch. Terminal control authorization receives the
resolved Run-local `process-*` reference alongside the selected alias and native `cwd`. The
provider-native handle stays inside the pinned execution. The local executable and ACP session
`cwd` remain Host-local paths.

Collect operator toolset guidance from the prepared Host surface, including grouped routes.
Deduplicate shared instructions and include ToolSearch guidance once when controls are present.
External MCP server instructions do not contribute. Browser guidance names operations, not a
particular direct or grouped spelling.

A Host tool dispatch can attach a one-shot delivery acknowledgment to its projected result.
The carrier runs it only after writing that exact response successfully, never on cancellation,
write failure or replacement by a projection-limit error.

The Host tool bridge snapshots discovery metadata for setup and idle use. During a prompt,
`tools/list` reflects its prepared catalog. `tools/call` requires an admitted root prompt,
resolves the exact prepared target and applies current argument, policy, permission and effect
checks. A previously advertised tool now withheld returns `isError: true` and guidance to skip
it. An unknown name returns a JSON-RPC parameter error. Grouped members remain behind proxy
controls.

The bridge resolves approvals through the Host's inline callback. If authorized feedback is
unavailable, refuse execution without suspending the ACP turn. Explicit async external work
follows its normal retained execution contract.

| Bridge transport | Admission rule                                                                      |
| ---------------- | ----------------------------------------------------------------------------------- |
| HTTP MCP         | Host-determined trusted network and connection-scoped authentication                |
| Stdio MCP        | Host-selected local forwarding endpoint with the same dispatcher and tool authority |
| MCP-over-ACP     | Negotiated peer profile binds each call to the admitted root session                |

The bridge reserves space for peer namespacing by limiting each exported name to 45 characters.
The [ordinary MCP client](13-mcp-codeact-and-connectors.md) instead budgets 64 characters for
the whole projected name. Valid bridge names within budget retain their spelling. Longer or
invalid names receive stable compact aliases; an alias collision fails preparation. A call
resolves the alias to its exact underlying authority identity, not to a best-effort name match.
A peer-supplied anchored tool ID can correlate an execution; an ambiguous tool label or fallback
display correlation cannot deduplicate dispatch.

### Observation and compatibility

The observation path carries session updates and recognized child-session updates without
authorizing callbacks. A child update cannot contribute root tool authority, root output, or
root usage. Preserve the peer's measured usage and currency as attributed observations. Emit the
Host's authored input separately from peer echoes containing projected context. Unknown
extension updates can be ignored or delivered through an explicitly negotiated adapter; they
cannot silently change prompt bindings or canonical Host history.

The [AG-UI adapter](15-ag-ui-stream-protocol-and-display.md) consumes authorized observations.
Rebuilding a display leaves the peer session and its prompt position unchanged.

## Conformance vectors

1. **Cycle before execution.** An A → B → A definition fails construction. Two distinct edges to
   an acyclic leaf do not share child Thread identity.
2. **Inline HITL.** A bindings factory tries to enable deferred support. The inline child cannot
   suspend the parent or publish an outstanding deferred batch.
3. **Borrowed surfaces.** An inline child receives a pinned Environment view and an explicitly
   delegated browser scope. It cannot use parent browser references or mutate parent mounts.
   Child cleanup leaves parent scopes intact.
4. **Nested checkpoint.** An externalized inline child references a grandchild blob. The root
   closure retains all required values, and fork assigns new child Thread identities.
5. **Parent closure.** Async admission returns while the child is still queued. Parent closure
   leaves the child owned by its operator, which publishes completion without mutating saved
   parent state.
6. **Uncertain admission.** Lose an async admission response. Reconcile the original request
   before considering resume or replacement, with no inline fallback.
7. **Linked resume.** Resume a retained compatible child. The child Thread stays stable but the
   Run and execution IDs are new. An unauthorized definition substitution fails.
8. **ACP recovery.** A load-only peer replays saved updates before returning. No replay frame
   appears as live prompt output; a peer advertising neither recovery method fails without
   creating a new session.
9. **ACP cancelled callback.** Revoke an active prompt while an approval is pending. A late
   approval cannot dispatch the tool, and an admitted operation retains its actual outcome
   evidence.
10. **Bridge collision.** Two projected tool aliases would collide. Preparation fails rather
    than granting one transport a different dispatch target.
11. **Uncertain steer.** The negotiated steering send fails after possible delivery. The runtime
    reports unknown and does not send again as text, as a new prompt, or through another
    extension.
12. **Inline conflict.** Race two advances from one child cut. One enters; the loser dispatches
    nothing. Interrupt the winner after dispatch but before capture. Restoration reconciles the
    original effect before using the prior cut; without a complete cut the child is not resumable.
13. **Deferred child.** Continue a waiting execution once with fresh bindings. A stale writer
    cannot publish. A later linked resume has a new execution ID; duplicate admission returns it.
14. **ACP drain.** Cancel with two pending permission requests. Both receive `cancelled`.
    A final tool update belongs to the old turn. A missing prompt response retires the channel.
15. **Bridge authority.** Invoke a previously listed but now withheld tool, then an unknown
    tool. The first reports a tool error, the second a parameter error. Neither dispatches.
