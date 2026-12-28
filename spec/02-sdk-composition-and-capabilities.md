# SDK composition and capabilities

`Agent<D, O>` accepts dependencies of type `D` and returns validated output of type `O`.
Typed and erased callers share one `AgentDefinition` and execution loop. Registration,
invocation and result extraction provide the type boundary.

## SDK surface

Define an Agent once, supply dependencies and input per Run, then choose streaming or collection.
`Agent::builder` and `AgentBuilder::new` start with `()` dependencies and text output.
Select a dependency type with `deps::<D>()` and provide its value on the typed `RunBuilder`.
Erased callers bind dependency values through `RunBindings`.

| Surface                   | Caller supplies                                                 | Observable contract                                                       |
| ------------------------- | --------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `Agent<D, O>`             | Dependency type and output contract                             | Typed invocation and output access                                        |
| Typed tool registration   | Tool identity, argument schema, callable and result conversion  | Validated arguments and scoped access to `D`                              |
| Typed output registration | Schema, conversion and validators                               | An accepted result has type `O`                                           |
| `AgentBuilder`            | Definitions and ordered contributions                           | A validated reusable composition                                          |
| `AgentDefinition`         | Frozen behavior and requirements                                | Erased execution contract for a Host                                      |
| `RunBuilder`              | Input, typed dependencies, optional overrides and selected Host | One fresh invocation; resume requires explicitly authorized Host bindings |
| `RunBindings`             | Current authorities and live resources                          | One binding scope per Run                                                 |
| `RunStream`               | One admitted invocation                                         | Ordered observations and one terminal outcome when drained                |

A collecting call drains the same execution that a streaming call exposes incrementally.
The caller chooses one consumption path for an invocation.
Reading a terminal result or converting it to the typed view never starts another Run.

Completion exposes correlation, public history, usage, and any validated output. Business output
can appear only on completion; a live session can complete without a business value. Suspension
preserves deferred work or provider continuation evidence; failure carries a safe cause.
`into_output` returns the validated business value or preserves the full result as `IntoOutputError`.

### Typed registration

A registered callable declares one argument contract, a result projection, and its execution requirements.
The SDK derives or accepts a model-facing schema consistent with that contract.
Run dependencies and execution context are injected by the binding boundary;
they never appear as model-supplied parameters.

1. Registration verifies the tool identity, schema compatibility, and required dependency type.
2. Preparation projects the registered schema into the selected Model's supported surface.
3. The [pipeline](05-tools-permissions-and-deferred.md) validates the input and invokes the callable.
4. The result projection produces canonical return content under the same output policy as an erased tool.

Type erasure preserves tool identity, policy metadata, scheduling constraints, and validation semantics.
A conversion failure before dispatch has no tool effect.
After dispatch, a conversion failure preserves execution evidence and cannot justify a retry.

The [output contract](04-models-providers-and-output.md) binds the registered decoder and validators.
The driver accepts the typed value inside the loop. A mismatched view fails extraction and
leaves the result intact. An erased Host can inspect any available public representation.
For valid non-JSON output, the [display adapter](15-ag-ui-stream-protocol-and-display.md)
marks `owlagent.result_omitted` without changing the typed outcome.

## Immutable definitions

`AgentDefinition` identifies reusable behavior independently of a Run, Model route, principal
or display label. Concurrent Runs can share a definition.
A Host that changes behavior creates a new definition and selects it at a new admission boundary.
`RunBindings::with_capability_input` writes typed input to the slot identified by
`Capability::id`. Admission still checks that the input is authorized for this Run.
`with_object_store_export` binds the store and export catalog for `ObjectStoreCapability`.
A capability declares access to the Agent dependency value with `CapabilityRequirements::agent_deps`.
`Capability::requires()` declares required peers. `ordering()` independently constrains wrapping order.

| Definition owns                                      | Run binding supplies                                 |
| ---------------------------------------------------- | ---------------------------------------------------- |
| Agent identity, instructions and dependency contract | Thread, Run, principal scope and dependency value    |
| Model requirements, defaults and allowed overrides   | Resolver, permitted route and credential sources     |
| Tool declarations and output contract                | Execution owners, review services and current grants |
| Capability identities, order and configuration       | Fresh instances, scratch and validated state         |
| Resource requirements and behavior limits            | Authorized handles, deadlines and stricter limits    |
| Child definitions or allowed selection rules         | Child operator and scoped delegation authority       |

Definitions can hold executable code and immutable registration data.
A captured resource shared across Runs must explicitly support that sharing and isolate per-Run authority.
Conversation state, live contexts, approval decisions and active sessions stay outside the definition.
A checkpoint references behavior identity where required; it never serializes executable definitions.

`AgentBuilder` validates the complete contribution set before exposing a definition.
Validation rejects duplicate identities, incompatible dependency contracts, ambiguous registrations,
missing required collaborators, and conflicting ownership of a reserved role.
A failed build leaves earlier definitions usable and publishes no partially composed Agent.

### Host configuration

The Host selects compiled, registered constructors and typed options. All extensions use one
`Capability` contract. Configuration, model output and checkpoints cannot load arbitrary code.
Resolve named resources against the current Host bindings before use.

Override rules are field-specific:

- An explicit permitted Run choice takes precedence over a definition default.
- A required constraint remains effective when a caller omits the corresponding option.
- Independent limits intersect; the least permissive applicable limit wins.
- An unsupported explicit choice fails binding instead of silently selecting another resource.
- Credentials enter through scoped sources, independently of ordinary request settings.

## Capability composition

A `Capability` contributes behavior to declared lifecycle points.
Examples include dynamic instructions, a Toolset, context preparation, execution policy, and observation.
The Harness owns the order of lifecycle boundaries. A capability owns only its declared contributions.

Each capability has a stable `id` unique in the effective composition.
An explicit instance identity distinguishes repeated configurations of the same compiled code.
An ID identifies its owner across binding and continuation; changing a description leaves it intact.
Reusing an ID for an unrelated meaning requires explicit state compatibility handling.

The builder checks each required identity for existence, uniqueness and self-reference. A required
peer grants access to its exported services, even when that peer is an inner wrapper. It adds no
ordering edge. `Position` orders `Outer`, `Normal` and `Inner` bands. `wraps` and `wrapped_by`
add edges between present owners. A stable topological sort breaks ties by declaration order;
contradictions and cycles fail construction.

`Capability` supplies static identity, binding requirements, state codec, settings and cost policy.
`bind` receives the staged `BindContext` and returns one `Binding` per Run. Its `BoundCapability`
owns the hooks, `Services` holds typed exports and `post_run` supplies an independent participant.
The definition may reuse immutable code or construct a new bound implementation. `Hooks` adapts
individual wrapper functions. `BoundCapability::wraps` selects the phases an owner wraps;
observation-only owners can opt out of every wrapper. All bindings finish before entry or peer lookup.

A capability can provide several Toolsets or share a declared collaborator with another capability.
Wrapping a Toolset for discovery retains its owning capability and Run binding.
Wrapping a policy preserves its protected position and identity.
A replacement cannot impersonate an absent owner by copying a public name.

Passive metadata uses owner-defined keys and value contracts.
A recipient obtains a declared dependency from the current binding or receives an explicit absence.
The Harness does not expose another capability's private mutable state through a metadata lookup.

## Binding a Run

`RunConfiguration` captures the effective limits and options at admission. Permitted overrides
replace defaults; independent restrictions intersect, including limits inherited by a child.
`RunBindings` supplies the live authority and services for that invocation. Reload affects later
admissions. Revocation and tighter resource policy take effect at the owner before further use.

`EmbeddedHost` admits static local tools and the in-memory working-state and handoff tools.
A workspace provides a read-only context root, not permission to execute Environment tools.
`read_skill` uses explicitly configured sources or a trusted workspace digest inventory. A file's
presence alone grants no Skill trust. An application-defined capability needs its own local grants.

| Input or service                                | Owner and requirement                                        | Absence or restriction                                                     |
| ----------------------------------------------- | ------------------------------------------------------------ | -------------------------------------------------------------------------- |
| `ModelCostCapability`                           | Builder can select one immutable valuation policy            | Omitted policy disables valuation; conflicting selections fail build       |
| `allowed_hosts`                                 | Host egress ceiling in the captured configuration            | Inherit policy; reject adapters unable to enforce it                       |
| `private_network_access`                        | Frozen direct connection address ceiling                     | `Deny` unless the root Host allows local access; inherit or narrow         |
| `deferred_tools_supported`                      | Host and mode must support suspension                        | Disable when absent and in every inline child                              |
| Admission scope                                 | Host binds Thread, Run, principal, limits and cancellation   | Reject missing required identity or authority                              |
| Dependencies and metadata                       | Host binds the declared `D` and authorized inputs            | Use a declared default or fail binding                                     |
| Model routes and credentials                    | Host binds a Model, resolver or catalog route                | Reject unsupported choices before generation                               |
| `GenerationAdmission`                           | Host selects a per-generation admission check                | Local limits still apply; missing mandatory check fails binding            |
| `UsageDeltaReporter` or `UsageSnapshotReporter` | Host may require direct durable accounting                   | Local accounting only, or binding failure if both are absent when required |
| `ToolExecutionRuntime`                          | Host binds retained work and strict steering                 | Foreground only; reject required transfer                                  |
| Reviewers and interaction handlers              | Host binds collaborators required by tool policy             | Apply declared failure policy; no implicit approval                        |
| Resource access                                 | Host scopes Environments, browsers, memory and objects       | Reject missing required resources; omit optional capabilities              |
| Continuation                                    | Host selects predecessor, blobs and resume evidence          | Missing required evidence blocks restore                                   |
| `BoundarySink`                                  | Host selects required publication cuts                       | Local progress only; block transitions requiring publication               |
| `EffectGate`                                    | Host supplies the required intent policy for managed effects | A missing required gate blocks dispatch                                    |
| Public observation and diagnostics              | Host chooses optional audiences and sinks                    | Local execution remains available without observers                        |

`allowed_hosts` limits destination names; it is not evidence about resolved addresses.
`PrivateNetworkAccess::Deny` permits only public unicast; `AllowLocal` permits local addresses.
Both deny known metadata endpoints and their embedded address forms. A sparse permission may
narrow inherited access; only the root Host may opt into local addresses. `EgressPolicy::LocalOnly`
does not grant that opt-in. For direct SDK connections verify every address in each DNS answer,
then dial those numeric addresses under the original hostname. Verify literals as well. DNS
refusal is non-retryable and does not select another transport or credential. Operator-owned
proxies enforce destination policy at their own dial boundary.

[Accounting](14-usage-pricing-and-observability.md) defines generation and reporting obligations.
[Execution ownership](06-execution-ownership-and-effect-recovery.md) and
[checkpoint publication](07-checkpoints-context-and-compaction.md) define the two acknowledgement
boundaries. A convenience call can provide local defaults only with application permission.

The Harness exposes an `AgentContext` over the active bindings.
Tools and capabilities see the current identities, cancellation, allowed services, and relevant state.
A caller can pass application data without granting access to unrelated Host resources.
A callback cannot replace the context's Thread, Run, execution owner, or authorization source.

A fresh Run binding isolates mutable capability state, tool preparation, and scratch from sibling Runs.
A recovery attempt reuses the same Run binding.
A continuation Run binds again, even when the Host selects the same Agent and Model.
[Delegation](08-delegation-and-external-acp.md) governs which resources cross a child boundary.

A semantic input factory can require an entered Environment or another live resource.
It runs once after those resources are available and before the first primary model request.
Its result follows [message validation](01-messages-content-and-history.md).
Recovery reuses accepted input; it never calls the factory to reconstruct completed work.

## Lifecycle points

```mermaid
flowchart TD
    Build[Build and validate] --> Definition[Immutable definition]
    Definition --> Bind[Validate bindings and stage state]
    Bind --> Enter[Enter Run scope]
    Enter -->|fresh decision| Step[Prepare step and surface]
    Enter -->|restored batch| Resume[Rebind pending targets]
    Resume --> Batch[Settle output and tools]
    Step --> Attempt[Enter model attempt]
    Attempt --> Leave[Settle and leave attempt]
    Leave -->|accepted response| Batch
    Leave -->|exit failure or suspension| CloseStep
    Leave -->|recover or preempt| CloseStep[Leave step]
    Batch --> CloseStep
    CloseStep -->|continue| Step
    CloseStep -->|candidate or failure| Exit[Unwind Run scope]
    Enter -->|entry failure| Exit
    Exit --> Terminal[Deliver terminal outcome]
    Terminal -. Host settlement .-> Post[Optional post-run session]
```

| Point            | Permitted contribution                                       | Completion boundary                         |
| ---------------- | ------------------------------------------------------------ | ------------------------------------------- |
| Build            | Declarations, requirements, defaults and validators          | Validated definition                        |
| Run entry        | Bind fresh collaborators and enter scoped resources          | Ready context and semantic input            |
| Step preparation | Instructions, context view and tool contributions            | Immutable prepared step                     |
| Attempt entry    | Request-specific projection and observation                  | One model work unit                         |
| Attempt exit     | Observe accepted, rejected, interrupted or failed generation | No further producer updates for the attempt |
| Step exit        | Observe batch disposition or abandoned generation            | No further dispatch from this step          |
| Run exit         | Finalize candidate data and release owned resources          | Cleanup complete or failure recorded        |
| Post-run         | Optional Host-invoked work on settled facts                  | Independent session outcome                 |

A fresh step prepares one primary decision. Provider-local repair stays in the attempt. Response
acceptance commits the canonical response and opens its slots before attempt exit; tool work,
review and output validation follow successful exit. If a required exit fails after acceptance,
stop dispatch, settle identifiable failures and retain exact outstanding obligations. Driver recovery
enters a fresh step only after both attempt and step exit.

A restored pending batch enters fresh Run scope and a settlement-only step. Prepare and validate
its target bindings under current authority, then apply the [feedback](05-tools-permissions-and-deferred.md).
Skip the original semantic input factory, request hooks and attempt lifecycle. Preserve completed
siblings, run step exit once and either close or prepare a new primary decision. A restored
provider generation instead enters a new attempt against its saved continuation.

Entries run in composition order. Exits run in reverse order for successfully entered scopes.
For contributions A then B, the observable sequence within a scope is A enter, B enter, B exit, A exit.
If B fails during entry, B settles resources acquired by its incomplete entry and the Harness exits A.
Outer cleanup still runs when an inner exit fails.

An asynchronous hook observes cancellation and the remaining scope deadline.
A cancellation during setup prevents later ordinary entries and starts unwinding.
An exit receives the actual disposition, including cancellation and preemption.
It cannot change a known dispatch into non-execution or reopen a settled scope.

### Transformations and observations

The six wrappers nest in resolved order at Run, step, model request, argument validation,
approved execution and output validation. `Call` carries the scoped `RunView`, a phase-specific
input and a consuming `Next`. Polling the innermost continuation hands the proposal to the
driver. Reject before handoff with `Err`. Returning `Ok` without handing off fails with
`capability_interrupted`. To skip an ordinary tool with guidance, set `ArgumentsDraft::checkpoint`
and pass the draft onward; the driver settles the skip without dispatch. Dropping the waiter after handoff
stops observation; the driver still settles the operation and unwinds entered owners. A completion
reports success or failure without transferring a permit, receipt or mutable driver reference.
`wrap_execute` covers admission. `Completion::admitted` reports the handoff; it does not mean
that a handler ran or succeeded. `RunFact::ExecutionSettled` reports the target, occurrence,
effect and reply disposition for each admitted invocation, including nested CodeAct callbacks.
`ToolResult` describes the canonical reply to the outer call. A retained disposition closes the
foreground wait without claiming that the work finished.

An explicit error after `proceed` rejects argument or output validation. For scopes that already
handed off dispatch or settlement, retain the evidence and report the error as a cleanup issue.

`RunView` shares a read-only history snapshot across wrappers, toolsets, layers, context,
projection, observations and checkpoints. `StepSummary` records the step ordinal, latest input
source, last reported input tokens and model context window. `peer` exposes the current owner and
its declared dependencies. Resource access follows binding requirements. `RunFact` covers step
boundaries, history replacement, the frozen surface, and correlated tool calls and replies with
argument and content digests. A correction has no return disposition.

`observe` receives `RunFact::AttemptStarted`, `ModelRequest`, `ModelResponse` and
`AttemptFinished` for the attempt lifecycle. Only successfully entered owners receive the final
fact, in reverse order with an independent cleanup deadline.

`BoundToolset::prepare` supplies registrations. `AgentBuilder::tool_layer` and `Hooks::tool_layer`
attach inventory transformations; `Inventory::set_description` changes presentation without
changing target identity or authority. `BoundCapability::context` supplies instructions
and ordered `ContextBlock` data, including file and record memory. Delivery evidence follows
selection and response acceptance. `wrap_step` surrounds the ordinary step; observations report
its boundaries. `emit` and `propose` deliver owner-attributed messages to the configured sink.
The [driver](03-run-driver-steering-and-recovery.md) processes enabled actions independently.

`stage` and `checkpoint` contribute owner namespaces to a detached snapshot. Validate ownership,
version, codec and references at every step boundary and before Run exit, including recovery,
failure and cancellation. Draining messages leaves staged state intact. A failed exit snapshot
records a cleanup issue for its owner and preserves the last valid published cut.

On a fresh decision, `process_history` sees edits staged by earlier owners. `HistoryPatch` checks
the expected user text at each message, part and content index. One `PrefixFold` may replace a
settled prefix through [atomic compaction](07-checkpoints-context-and-compaction.md). Validate the
complete candidate before publishing it. Request and attempt projections remain ephemeral.

Validate a transformed input before use. `wrap_output` can edit raw JSON text before parsing.
Every replacement candidate passes the output decoder, validators, correlation, state and
pending-work checks before acceptance.
An unchanged accepted candidate keeps its validation evidence through collection and extraction.
All entered scopes unwind on either path.

A wrapper may invoke its continuation at most once. [Run recovery](03-run-driver-steering-and-recovery.md)
controls replacement generation. Observation hooks receive immutable facts and emit validated,
attributed extensions. Only the driver can close the stream or record execution ownership.
The Host selects public observations for persistence and [display](15-ag-ui-stream-protocol-and-display.md).

A required hook failure enters the owning scope's failure path.
Cleanup errors preserve the primary cause and any effect evidence.
A required cleanup failure prevents clean success even when the Model supplied a valid output.
Best-effort diagnostics remain distinct from required lifecycle work.

### Built-in capability catalog

The Host opts into each policy independently. The same hooks, authorization checks and state
publication rules apply to application-defined and built-in capabilities.

- `DetectLoopsCapability` counts consecutive matching call fingerprints and repeated errors in
  the current Run. The configured threshold proposes a nudge or fails the scope. Recovery,
  replacement history and fresh user input reset the streaks.
- `ToolDiscoveryCapability` groups or defers registrations through a Toolset layer. A binding can
  request `SurfaceView` target details after filtering, permission checks and supersession.
  Grouped definitions use the directory's redacted presentation. The working set records dispatched
  targets, never search hits. When an invocation leaves history, the next projection uses current
  authorized definitions matching the saved owner, source, identity and version. Defaults are 32
  entries, 128 KiB of state and 64 KiB of projected data.
- `RuntimeContextCapability` projects clock, elapsed time, window usage and explicitly selected
  metadata under a byte ceiling. `FileContextCapability` freezes bounded `AGENTS.md` and configured
  guidance for one Run, omitting content already present in input or tool replies.
  `WorkspaceOutlineCapability` caches bounded, metadata-only listings by
  mount incarnation and revision. Cached projections still require current read authority.
- `WorkingStateCapability` owns tasks, dependencies and notes. Its tools commit valid updates
  together; context omits reminders already covered by the latest replies. `HandoffCapability`
  advertises window pressure and queues a structured summary for the next settled prefix fold.
  The driver protects the complete call and reply group around a correction. Only the owner
  of an installed fold receives `history_fold_applied`, before history observers run.
  This operation changes history, independently of steering or a change of execution owner.
- `SkillsCapability` requests the authorized skill catalog before tool preparation. `read_skill`
  selects an exact catalog reference, verifies the revision and limits, and checks read authority
  again before returning content. Shell, path, identity and group triggers can request review.
  `ArgumentsDraft::checkpoint` returns a skipped ordinary call with guidance, without dispatch or
  a malformed-argument retry. Retrying still requires ordinary authorization and approval.
- `WebCapability` selects authorized native search and URL tools for the current profile, with
  independent local `WebProvider` fallbacks under the [Web policy](13-mcp-codeact-and-connectors.md#web-access).
  `NativeImageGenerationCapability` declares native generation and leaves publication and recovery
  to the [media pipeline](12-memory-objects-and-media.md). `FileUnderstanding` bounds attempted
  files per request and output characters per file.
- `DocumentsCapability` supplies authorized file or object bytes to a Host `DocumentConverter` and
  bounds the Markdown result. `StructuredOutputAutoToolChoiceCapability` defaults an unforced
  output-tool projection to `Auto` only when supported and no effective choice is present.

## Capability state

A capability can retain portable data in its own namespace.
A state entry has a stable capability `id`, an owner-defined schema `version`, and a portable payload.
The state envelope and each namespace evolve independently.
A capability that needs only scratch allocates no checkpoint entry.

| State class              | Owner                | Restoration                               |
| ------------------------ | -------------------- | ----------------------------------------- |
| Definition data          | Application          | Rebuild or select compatible code         |
| Run scratch              | Bound capability     | Start fresh                               |
| Attempt or step scratch  | Active scope         | Discard on exit                           |
| Portable capability data | Namespace owner      | Validate or migrate by `id` and `version` |
| Inactive namespace       | Checkpoint custodian | Preserve opaquely                         |
| Live authority           | Host                 | Rebind under current policy               |

One owner reads and writes its namespace through the bound context.
A write validates against the owner's declared version before becoming visible.
A failed write preserves the previous value.
A missing entry and a present entry with an empty payload have distinct meanings.

### Atomic activation

The Harness stages the complete set of namespaces before making restored state available to execution.

1. Validate envelope structure, unique IDs, versions, and required reference declarations.
2. For each active owner, validate a compatible entry or run its declared migration from the recorded version.
3. Initialize absent entries only where the owner defines a valid initial state.
4. Preserve inactive entries, including their version and opaque payload, without loading their code.
5. Validate the full staged result and install it as one consistent view.

Migration transforms data only. Tool dispatch, approval consumption and provider sessions are
forbidden. An unsupported active version, invalid payload or cancellation rejects activation.
The original checkpoint and all previously installed namespaces remain unchanged.

An inactive entry round-trips even when the current definition lacks its decoder.
Its declared blob dependencies remain in the checkpoint closure.
An inactive capability cannot service a required pending operation; unresolved dependencies block execution
until a compatible owner or explicit reconciliation satisfies them.

An owner can migrate its schema without changing another namespace's version.
A renamed owner requires an explicit transfer that avoids collisions and preserves referenced content.
The Host publishes the resulting candidate under [checkpoint rules](07-checkpoints-context-and-compaction.md).
An in-process state write alone carries no durable acknowledgement.

## Post-run work

A delivered completion, suspension, or failure can expose a process-local post-run session
when bound capabilities declare post-run work. Cancellation or missing terminal delivery exposes no session.
The Host invokes it explicitly after its own settlement boundary or discards it.
A session is single-use and absent from continuation state.

The session receives settled identities, authorized results, captured facts and Host settlement metadata.
It invokes the participating bound capabilities in reverse order without reopening Run resources.
Ordinary hook failures are collected after the remaining hooks run. Cancellation stops the session.
Neither outcome changes the delivered Run result, its usage ledger, or its continuation.

A follow-up may reuse the last settled primary request prefix only when the captured parts are
complete, the origin and disclosure rules still hold, and the Host permits that exact replay.
If it fails those checks, omit replay entirely. Follow-up inference requires its own model
binding, generation admission and usage scope. It cannot invoke the main Agent's tools or append
to the settled history.

## Conformance vectors

1. **Typed parity.** A typed and an erased invocation use the same tool schema and validator.
   Both reject invalid arguments before dispatch; collecting a result invokes no second validator.
2. **Concurrent binding.** Two Runs share one definition with different dependencies.
   Their Toolsets see their respective values, and a recovery attempt keeps its own Run's binding.
3. **Composition failure.** Two capabilities claim the same state ID.
   Build fails before either acquires a Run resource.
4. **Partial entry.** B fails after A enters. B releases its partial acquisitions, A exits once,
   and no step starts. A cleanup error preserves B's original failure.
5. **Atomic migration.** An active migration succeeds and a second fails.
   Neither replacement becomes visible; an inactive third namespace keeps its original payload and version.
6. **Configuration change.** A Host reload changes the preferred Model while a Run waits for review.
   The active definition stays fixed and the resource owner still enforces a revoked grant.
7. **Post-run separation.** A delivered result exposes a session. The last registered hook fails.
   Earlier hooks still run, another invocation is rejected, and the delivered result stays unchanged.
8. **Pending restore.** Resume two approved calls with one completed sibling. Enter the fresh Run
   once, settle the saved batch without an input factory or synthetic attempt and preserve the sibling.
9. **Committed response.** An attempt exit fails after acceptance. Keep the call identities and
   failure dispositions, stop new dispatch and unwind the step before emitting the failed result.
10. **Replacement.** Replace a validated candidate with an invalid value. Validation blocks it;
    extracting the unchanged original typed view alone performs no additional validation.
