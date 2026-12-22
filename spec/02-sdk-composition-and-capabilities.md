# SDK composition and capabilities

`Agent<D, O>` gives an application a typed dependency input `D` and a validated output `O`.
It uses the same process-local `AgentDefinition`, Run bindings, and driver as a Host that selects Agents by name.
The type boundary sits at registration, invocation, and result extraction.
The execution loop handles a heterogeneous collection of Models, tools, and capabilities through their public contracts.

## SDK surface

A caller defines the Agent once, supplies dependencies and input for each Run, and chooses how to consume it.
A text Agent with no custom dependencies can use the default dependency and text output contracts.
A typed Agent can accept the same message forms and participate in the same steering and continuation protocols.

| Surface                   | Caller supplies                                                | Observable contract                                        |
| ------------------------- | -------------------------------------------------------------- | ---------------------------------------------------------- |
| `Agent<D, O>`             | Dependency type and output contract                            | Typed invocation and output access                         |
| Typed tool registration   | Tool identity, argument schema, callable and result conversion | Validated arguments and scoped access to `D`               |
| Typed output registration | Schema, conversion and validators                              | An accepted result has type `O`                            |
| `HarnessBuilder`          | Definitions and ordered contributions                          | A validated reusable composition                           |
| `AgentDefinition`         | Frozen behavior and requirements                               | Erased execution contract for a Host                       |
| `RunBindings`             | Current authorities and live resources                         | One binding scope per Run                                  |
| `HarnessRunStream`        | One admitted invocation                                        | Ordered observations and one terminal outcome when drained |

A collecting call drains the same execution that a streaming call exposes incrementally.
The caller chooses one consumption path for an invocation.
Reading a terminal result or converting it to the typed view never starts another Run.

A completed result exposes the validated output, its correlation, and the public history and usage views.
Suspension exposes continuation obligations. Failure exposes a safe cause. Cancellation preserves its own disposition.
None of those alternatives requires a fabricated `O`, including when `O` itself accepts a null value.

### Typed registration

A registered callable declares one argument contract, a result projection, and its execution requirements.
The SDK derives or accepts a model-facing schema consistent with that contract.
Run dependencies and execution context are injected by the binding boundary;
they never appear as model-supplied parameters.

1. Registration verifies the tool identity, schema compatibility, and required dependency type.
2. Preparation projects the registered schema into the selected Model's supported surface.
3. The [tool pipeline](05-tools-permissions-and-deferred.md) validates the effective input and invokes the registered callable.
4. The result projection produces canonical return content under the same output policy as an erased tool.

Type erasure preserves tool identity, policy metadata, scheduling constraints, and validation semantics.
A conversion failure before dispatch has no tool effect.
A conversion failure after dispatch preserves the original execution evidence and cannot justify calling the tool again.

The output registration binds the decoder and validators to the [output contract](04-models-providers-and-output.md).
A typed value becomes available only after the driver accepts it inside the loop.
An erased Host can inspect the accepted public representation without repeating validation or executing user code again.
A mismatched typed view fails extraction and leaves the original outcome intact.

## Immutable definitions

`AgentDefinition` describes one process-local behavior. Its identity distinguishes the Agent from a particular Run,
Model route, user principal, and display label. It can be shared by concurrent Runs.
A Host that changes behavior creates a new definition and selects it at a new admission boundary.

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
Definitions exclude mutable conversation state, live Run contexts, approval decisions, and active transport sessions.
A checkpoint references behavior identity where required; it never serializes executable definitions.

`HarnessBuilder` validates the complete contribution set before exposing a definition.
Validation rejects duplicate identities, incompatible dependency contracts, ambiguous registrations,
missing required collaborators, and conflicting ownership of a reserved role.
A failed build leaves earlier definitions usable and publishes no partially composed Agent.

### Host configuration

A Host maps its configuration to registered constructors, named resources, and typed options.
Configuration selects from code the application compiled and registered.
OwlAgent has one `Capability` contract, with no separate dynamic `Plugin` layer or runtime code loader.
An identifier in a file, model response, or checkpoint cannot resolve an arbitrary executable.

The Host validates resource names and resolves its selection before binding.
A configuration reload affects subsequent admissions. A running invocation keeps its captured definition,
subject to current authorization and resource revocation at the owning boundary.
A display label, alias, or catalog entry never substitutes for a missing required binding.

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

The builder expands composite contributions in their declared order.
Ordering is deterministic across builds with the same inputs and independent of lookup iteration.
A required dependency must resolve in the effective composition.
Cycles, duplicate expansion, and order constraints that cannot be satisfied fail the build.

A capability can provide several Toolsets or share a declared collaborator with another capability.
Wrapping a Toolset for discovery retains its owning capability and Run binding.
Wrapping a policy preserves its protected position and identity.
A replacement cannot impersonate an absent owner by copying a public name.

Passive metadata uses owner-defined keys and value contracts.
A recipient obtains a declared dependency from the current binding or receives an explicit absence.
The Harness does not expose another capability's private mutable state through a metadata lookup.

## Binding a Run

`RunBindings` captures the inputs and live services that turn a definition into one authorized execution.
The Host supplies the binding scope. The Harness validates required contracts before invoking dependent behavior.
A convenience call supplies local defaults only for resources the application explicitly permits it to provide.

| Binding group            | Examples                                                       | Lifetime                   |
| ------------------------ | -------------------------------------------------------------- | -------------------------- |
| Identity and authority   | `ThreadId`, `RunId`, principal, cancellation and limits        | Admitted Run               |
| Application dependencies | Typed `D`, authorized metadata and policy inputs               | Bound invocation           |
| Model access             | `RunModelResolver`, credential sources and profile constraints | Authorized requests        |
| Work ownership           | `ToolExecutionRuntime`, reviewers and interaction services     | Run or explicit transfer   |
| Resources                | Environment, browser, memory and object access                 | Granted scope              |
| Continuation             | Selected predecessor, state blob access and resume evidence    | Validated lineage          |
| Observation              | Event sink, usage reporter and diagnostics                     | Declared observation scope |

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
    Enter --> Step[Prepare step and surface]
    Step --> Attempt[Enter model attempt]
    Attempt --> Leave[Settle and leave attempt]
    Leave -->|accepted response| Batch[Settle output and tools]
    Leave -->|recover or preempt| CloseStep[Leave step]
    Batch --> CloseStep
    CloseStep -->|continue| Step
    CloseStep -->|candidate| Exit[Unwind Run scope]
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

A step covers preparation, model work, and the disposition of that response.
A replacement generation prepares a fresh step after the previous attempt and step exit.
A provider-local repair operates within one attempt.
Tool execution, approval waits, and output validation lie outside the model attempt.

Entries run in composition order. Exits run in reverse order for successfully entered scopes.
For contributions A then B, the observable sequence within a scope is A enter, B enter, B exit, A exit.
If B fails during entry, B settles resources acquired by its incomplete entry and the Harness exits A.
Outer cleanup still runs when an inner exit fails.

An asynchronous hook observes cancellation and the remaining scope deadline.
A cancellation during setup prevents later ordinary entries and starts unwinding.
An exit receives the actual disposition, including cancellation and preemption.
It cannot change a known dispatch into non-execution or reopen a settled scope.

### Transformations and observations

A hook that transforms semantic input returns a replacement for validation before use.
A hook that transforms a candidate result returns a complete candidate under the same output,
correlation, state, and pending-work constraints as the original.
A short circuit still passes these checks and unwinds all entered scopes.

A wrapping contribution can invoke its continuation at most once.
It cannot start the inner driver again after a failure or replay an invocation to obtain a different output.
[Run recovery](03-run-driver-steering-and-recovery.md) owns the decision to generate again.

Observation hooks receive immutable facts and can emit validated, attributed extensions.
They cannot rewrite prior items, manufacture a terminal event, or suppress a required ownership record.
Presentation-only changes belong to [display projection](15-ag-ui-stream-protocol-and-display.md).
The Host decides which public observations it persists and delivers.

A required hook failure enters the owning scope's failure path.
Cleanup errors preserve the primary cause and any effect evidence.
A required cleanup failure prevents clean success even when the Model supplied a valid output.
Best-effort diagnostics remain distinct from required lifecycle work.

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

Migration is a data transformation. It cannot dispatch a tool, consume an approval, or acquire a provider session.
An unknown active version without a migration, a malformed active payload, or cancellation rejects the whole activation.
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

The session receives settled identities, authorized result views, captured facts, and Host settlement metadata.
It invokes the participating bound capabilities in reverse order without reopening Run resources.
Ordinary hook failures are collected after the remaining hooks run. Cancellation stops the session.
Neither outcome changes the delivered Run result, its usage ledger, or its continuation.

Optional follow-up inference requires a separately permitted model binding and usage scope.
A replayable prefix preserves the original origin and disclosure constraints.
Follow-up work cannot dispatch the main Agent's tools or append to its canonical history.
An ineligible prefix yields no replay, even if an older request happened to be eligible.

## Conformance Vectors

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
