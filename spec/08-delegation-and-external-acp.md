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
edge. Source annotations and instruction authority survive the projection. A requested summary
is not access to raw parent history; selecting parent task context is not a grant to copy
credentials, provider clients, or unrelated state.

Each child receives a fresh `RunId` on invocation. A new child continuation starts with a fresh
`ThreadId`; linked resume preserves the exact child Thread. A child instance can carry
parent/edge provenance without sharing identity with the parent. Derive child authority from the
approved edge and the fresh bindings. Inheriting a stable actor claim, when selected, is not
inheriting its Environment or browser capabilities.

Captured `RunConfiguration` and the cost policy propagate to inline children. The child uses its
own effective definition and edge ceilings and its own usage ledger; a Host's effective
constraints can narrow admitted work. Shared policy does not mean the parent's counters absorb
the child's requests. Attributed usage and display rollup follow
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
before advancing it. A misleading or unknown reference fails before child dispatch. Competing
advances of the same inline child cannot both modify its continuation; separate eligible
children may run independently.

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

Inline delegation makes `deferred_tools_supported = false` non-overridable. A definition,
inherited parent value, or bindings factory cannot enable deferred HITL suspension inside the
inline stack. Tools requiring unsupported deferred feedback follow the tool preparation and
failure contract; unexpected deferral becomes a bounded child failure. A pending child batch is
never converted into parent deferred input, and `resume_subagent` consumes new child input, not
deferred feedback.

Parent interruption cancels the inline stack and awaits its owned cleanup under the normal Run
contract. It preserves the latest complete safe child frontier, subject to parent checkpoint
selection. An effect that escaped the stack remains governed by the admitted execution/effect
owner and evidence; child cancellation is not rollback. A child that needs durable waiting,
independent scheduling, or deferred human decisions uses `SubagentOperator`.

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
    Waiting --> Running: Authorized continuation
    Running --> Terminal: Completion, failure, cancellation, or loss
    Waiting --> Terminal: Cancelled, expired, or lost
```

If admission is uncertain, the Host reconciles the original request using durable identity or
its backend's idempotency evidence before allowing a replacement. The originating `CallKey`
assists correlation; a provider's bare tool label does not deduplicate work. A confirmed
rejection before admission creates no child receipt. Acceptance may be followed by failure to
start, loss of the worker, or a normal terminal outcome. A successful result follows the Host's
child completion and checkpoint acknowledgement contract.

A Host supporting deferred child tools retains the exact suspended requests and child checkpoint
under the child's authority. It validates feedback and resumes the child directly. A suspend
event, parent tool result, or child execution receipt is not the canonical pending batch. Parent
history never invents a child's approval, and child suspension does not suspend the parent
stack.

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
Restore uses current authorization, exact retained checkpoint, and a new Run identity. Linked
async `resume` names a resumable execution, retains child Thread and stable roster identity,
validates the fresh definition against the checkpoint, and produces a new execution ID with a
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

The `acp` feature supplies a client for [ACP v1](https://agentclientprotocol.com/). The peer
owns its agent loop, authentication, transcript, and native session progression. It is never
adapted to `Model`: a peer prompt can run multiple of its own model and tool steps. The Host
owns placement, current authority, negotiated callbacks, session association, retention, and
delivery. The native model/tool loop is not run for the peer's own turns.

| Surface                | Responsibility                                                                  |
| ---------------------- | ------------------------------------------------------------------------------- |
| `AcpSessionRuntime`    | Initialize a connection; manage admitted session and prompt lifetimes           |
| `LocalStdioTransport`  | Own local process pipes, separate stderr, and settle the owned process tree     |
| `StreamChannel`        | Use Host-provided connected streams under a single admitted channel             |
| `AcpEnvironmentClient` | Route file and terminal callbacks through the current prompt's Environment view |
| `AcpHostToolBridge`    | Expose authorized prepared tools over the selected MCP integration              |
| Observation channel    | Carry root and recognized child updates independently of callback authority     |

### Connection, session, and prompt

```mermaid
sequenceDiagram
    participant H as Host
    participant R as AcpSessionRuntime
    participant A as ACP peer
    H->>R: Open transport and bind Thread/configuration
    R->>A: initialize
    A-->>R: Protocol and capabilities
    R->>A: session/new, session/resume, or session/load
    A-->>R: Session selection
    H->>R: Prompt with fresh authority
    R->>A: session/prompt
    A-->>R: Observations and callback requests
    A-->>R: Prompt result and stop reason
    R-->>H: Settled prompt outcome
```

Use advertised peer capabilities and profile features. With a saved session, prefer
`session/resume` when supported and use `session/load` when load is the advertised recovery
path. Neither absent support nor a failed negotiated recovery quietly creates a new session.
Updates replayed by `session/load` remain historical and are excluded from the new prompt's live
observations. The Host records a peer session association independently of `HarnessState` and
checks Thread, peer, and configuration compatibility when restoring it.

A resident connection can serve successive prompts for one admitted association. Each prompt
carries one fresh binding and callback authority. Concurrent prompts that would violate the
admitted turn boundary fail without replacing the active correlation. Session close, when
negotiated, requires an idle session and releases session scope without necessarily closing the
carrier. Closing the connection revokes its admissions. A connected resident process may have an
Environment scope independent of any prompt's callbacks.

A local transport uses actual ACP stdin/stdout pipes, isolated from bounded Environment command
output; stderr is diagnostic. The trusted Host selects executable and inherited environment. It
closes the child input and settles owned descendants on transport close. `StreamChannel`
consumes an already connected channel rather than provisioning a host, searching processes, or
treating replayed output as a live transport.

### Steering and cancellation

During an active prompt, negotiated `_session/steering` can send supported multimodal input. A
Host that explicitly supports a compatible negotiated profile can use its text steering only
where the primary extension is absent. Unavailable steering reports unsupported. A possibly
delivered operation cannot be sent again through a different extension, requeued as a new
prompt, or treated as a rejection. Verify delivery evidence at the level the peer exposes.

`session/cancel` dispatch reports a local request; the peer's prompt stop reason and settlement
distinguish completion from cancellation. Locally abandoning the prompt awaiter revokes the
binding and invalidates reuse when the turn cannot safely drain. Late permissions are denied,
and already admitted effects settle under their original scope. Cancellation never rolls back
provider effects by implication.

### Callback authority and Host tools

`AcpEnvironmentClient` matches the peer's paths against an authorized aggregate view using
[Environments and operations](09-environments-and-operations.md). The Host configures the path
correspondence. Terminal selectors are prompt-scoped; bounded output and truncation are reported
independently of completion. Missing filesystem, terminal, approval, or elicitation authority
does not escalate to the resident peer's own placement authority.

`AcpHostToolBridge` snapshots discovery metadata for setup and idle use. Discovery is not
invocation authority. `tools/call` requires a current admitted root prompt, resolves the exact
prepared target, and applies current argument, policy, permission, and effect checks. A tool
withheld from the prompt remains unavailable even if previously advertised. Tools requiring
approval use the Host's inline callback; if it cannot resolve authorized feedback, the bridge
refuses execution instead of suspending an ACP turn into Harness deferred state. Explicit async
external work is governed by its normal retained execution contract.

| Bridge transport | Admission rule                                                                      |
| ---------------- | ----------------------------------------------------------------------------------- |
| HTTP MCP         | Host-determined trusted network and connection-scoped authentication                |
| Stdio MCP        | Host-selected local forwarding endpoint with the same dispatcher and tool authority |
| MCP-over-ACP     | Negotiated peer profile binds each call to the admitted root session                |

Discovery names in the bridge fit a 45-character wire budget, leaving space for peer namespacing
within a 64-character model name. Valid names within budget retain their spelling. Longer or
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

Use standard ACP v1 message envelopes with ACP's numeric `protocolVersion: 1` during
initialization. Additional feature state lives in negotiated metadata or extension messages. The protocol's session transcript and ACP callbacks are separate
from [AG-UI display](15-ag-ui-stream-protocol-and-display.md). Replaying protocol events or
reconstructing display does not reopen an ACP session or issue another prompt.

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
