# Architecture and crate boundaries

OwlAgent embeds a Rust agent execution loop in a Host process.
The Host decides who may run, which resources they may use, and which results become durable.
The Harness executes one admitted Run against those bindings and reports what happened.
An application can consume the result directly, observe intermediate work, or project observations into a display protocol.
All three routes use the same execution semantics.

## Platform boundary

A **Host** is the embedding application and the authorities it binds to the library.
A **Harness** is the process-local coordinator of model work, tool invocations, and continuation state.
An **Agent** is a reusable definition of behavior.
A **Thread** is a Host-owned conversation lineage; a **Run** is one admitted execution in it.

The Host supplies an executor and owns process lifetime.
The library installs no global runtime, tracing subscriber, credential store, or application service.
A Host can run independent Agents and Threads concurrently in one process.
Sharing a process, definition, client pool, or provider account gives Runs no access to one another's state.

```mermaid
flowchart LR
    Principal --> Host
    Host -->|definition and scoped bindings| Harness
    Harness -->|request| Model
    Harness -->|authorized invocation| Runtime[Execution owner]
    Harness -->|scoped access| Storage[Storage interfaces]
    Harness -->|outcomes and checkpoint candidates| Host
    Harness -->|public items| Observer
    Observer -->|display observations| Host
    Host -->|commit and deliver| Product[Product records and clients]
```

The Host can implement a boundary in process or delegate it to a service.
The contract follows the authority even when both sides share a function call.
Returning a checkpoint candidate, for example, leaves publication with the Host.

The library ships SDK and protocol clients.
Product scheduling, application servers, deployment, database services, user interfaces, and the envd daemon live outside the workspace.
Provider traffic, remote execution, and client display each have a separate transport owner.

## Crate graph

An arrow means “depends on”. Dashed arrows require a feature.
The graph includes the union of all features; enabling features preserves acyclicity.

```mermaid
flowchart TD
    F[owlagent] --> H[owlagent-harness]
    F --> M[owlagent-model]
    F --> S[owlagent-storage]
    F --> C[owlagent-core]
    F -. stream-protocol .-> P[owlagent-stream-protocol]
    F -. envd-client .-> E[owlagent-envd-client]
    P --> H
    P --> C
    H --> M
    H --> S
    H --> C
    H -. envd .-> E
    M --> C
    S --> C
    E --> C
```

| Crate                      | Owns                                                                      | Receives from outside                     |
| -------------------------- | ------------------------------------------------------------------------- | ----------------------------------------- |
| `owlagent-core`            | Identifiers, message values, usage, valuation and common errors           | Opaque domain values                      |
| `owlagent-model`           | Models, profiles, providers, request projection and provider transports   | Scoped credentials and requests           |
| `owlagent-storage`         | State blob, object and memory interfaces; portable reference stores       | Host-selected backends and scope          |
| `owlagent-envd-client`     | EIP client sessions and transport evidence                                | Endpoint, session authority and deadlines |
| `owlagent-harness`         | Composition, Run driver, tools, capabilities, state and execution facades | Definition, input and Run bindings        |
| `owlagent-stream-protocol` | Public observation, AG-UI projection and display folding                  | Ordered public Harness items              |
| `owlagent`                 | SDK entry point and feature forwarding                                    | Embedding application's feature selection |

Core values support validation without an async executor.
A shared value belongs in core when independent boundaries exchange its meaning.
Provider options, storage credentials, and product policy stay with their owners.

The model crate consumes resolved request content.
It never queries Harness history or opens a Host object catalog to interpret a string.
The storage crate can preserve bytes without understanding a Run driver or provider session.
The envd client exposes protocol capabilities without importing Harness tools.

The Harness owns the behavior behind the typed SDK.
The facade reexports the same types and implementations that direct crate users consume.
A direct dependency and a facade path can exchange a value without conversion or a second registry.

The stream crate observes the Harness downstream.
Execution, admission, usage accounting, and checkpoint construction all work without an observer.
The Harness has no dependency on AG-UI types or display state.

## Cargo features

The matrix describes the public build boundaries. A feature makes a binding available;
Run configuration selects the binding and the Host authorizes access.

| Selection                                    | Adds                                                 | Leaves independent              |
| -------------------------------------------- | ---------------------------------------------------- | ------------------------------- |
| `owlagent` default                           | Core, model, storage and Harness SDK                 | Display, EIP, browser and OAuth |
| `owlagent/stream-protocol`                   | Stream crate and public projections                  | Execution and Host delivery     |
| `owlagent/envd-client`                       | Client reexport and `owlagent-harness/envd`          | Browser automation              |
| `owlagent-harness/envd`                      | EIP Environment connector                            | Browser and display             |
| Harness `env-local`, `env-docker`, `env-e2b` | Independent native Environment adapters              | EIP Session and Device support  |
| `owlagent-harness/acp`                       | External ACP v1 session client                       | Native model loop and display   |
| `owlagent-harness/browser`                   | Browser scope, CDP and page operations               | EIP transport                   |
| `owlagent/browser`                           | Forwards Harness browser support                     | Remote execution                |
| Harness `browser` and `envd`                 | Browser bridge to an authorized EIP tunnel           | Target selection and grants     |
| `owlagent-model/oauth`                       | OAuth credential sources and rotation                | Ordinary credential injection   |
| `owlagent/full`                              | Stream, envd client, browser and model OAuth support | Host services and grants        |

The minimal build supports an OwlSpace Hosted Flow with a Host-provided model,
tool bindings, and persistence interfaces. It needs no browser engine, remote Environment client,
AG-UI observer, or interactive login.
Disabling default features preserves the public execution core.

Feature unification is additive. A transitive dependency that enables a connector cannot
activate it for a Run or change the meaning of an existing checkpoint.
A required but unavailable capability fails binding before dependent work starts.
An optional capability can be absent when the definition permits that absence.

### Browser isolation

`owlagent-harness[browser]` contains a browser subsystem with a narrow dependency boundary.
It owns browser scope, target and page identity, CDP operations, and lifecycle evidence.
It consumes an authorized transport and scoped browser inputs.
It has no dependency on Agent composition, Model selection, or Store access.

```mermaid
flowchart LR
    A[Harness capability] -->|scoped request| B[Browser scope and pages]
    B --> C[CDP transport boundary]
    C --> L[Host browser connection]
    C -. browser and envd .-> T[EIP tunnel bridge]
    T --> E[owlagent-envd-client]
    A -->|publish authorized output| O[Object interface]
```

The composing capability translates tool arguments and publishes authorized output.
The browser subsystem can return image bytes and target evidence without knowing about an Agent object catalog.
The bridge adapts an authorized tunnel to the browser transport when both features are present.
Neither feature alone introduces that route.

A tunnel proves a transport path. Browser selection, page authority, human control,
and reference validity follow [browser scope](11-multi-browser-and-live-desktop.md).
An Environment alias alone cannot select a browser or grant desktop access.

## Identity domains

An identifier names an entity in the issuing authority's scope.
Its exact opaque value survives conversion between public boundaries.
Case folding, trimming, numerical interpretation, and Unicode normalization change identity.
The Host validates incoming identifiers against the intended namespace before admission.

| Identity         | Issuer or owner                 | Lifetime and meaning                                          |
| ---------------- | ------------------------------- | ------------------------------------------------------------- |
| `ThreadId`       | Host                            | Conversation lineage across Runs                              |
| `RunId`          | Host or its delegated allocator | One logical execution, including in-Run recovery              |
| `ModelAttemptId` | Harness                         | One cancellable unit of primary model work in a Run           |
| `ResponseId`     | Canonical history owner         | One response occurrence, unique across the lineage            |
| `CallKey`        | Canonical history owner         | One response and its call ordinal in emission order           |
| `ExecutionId`    | Execution owner                 | One owned execution and its retained evidence                 |
| `OperationId`    | Operation boundary              | One scoped provider operation and its reconciliation evidence |

A Host can delegate allocation while retaining responsibility for uniqueness and scope.
A new continuation Run uses a fresh `RunId`. An observer reconnect keeps the existing one.
A recovered model attempt changes `ModelAttemptId` without changing `RunId`.
A provider request identifier belongs to the provider and can change within one attempt.

[Canonical history](01-messages-content-and-history.md) defines response and call allocation.
A provider call string can recur in another response.
A `CallKey` survives continuation, even when a new Run supplies its result.
A delegated execution can make several operations; a policy denial can settle a call with none.

An execution owner preserves the association between the originating call, the actual target,
and each known operation. A retained execution can outlive its originating foreground wait.
A subsequent Run presents current authority to inspect or control it.
A matching string across two owners does not transfer ownership.

Product delivery IDs, lease generations, provider session IDs, and display wire IDs remain separate.
The Host keeps the correlations it needs for audit and reconnect.
A wire encoding that requires narrower identifiers projects them at the boundary and preserves the inverse association where needed.

## Authority matrix

| Decision  | Host authority                                   | Harness responsibility                                   |
| --------- | ------------------------------------------------ | -------------------------------------------------------- |
| Start     | Principal, Thread, generation, lease and limits  | Validate definition, bindings and continuation           |
| Configure | Available code, resources, secrets and grants    | Compose an immutable definition and bind a Run           |
| Generate  | Allowed model routes and spend                   | Prepare steps, execute attempts and account for usage    |
| Steer     | Source permission and lifecycle validity         | Admit atomically, hand off and track incorporation       |
| Invoke    | Resource grants, approvals and execution owner   | Apply tool policy and preserve dispatch evidence         |
| Delegate  | Child eligibility, isolation and operator rights | Link scoped child work to its parent                     |
| Continue  | Checkpoint selection, fencing and publication    | Validate state and emit complete candidate data          |
| Cancel    | Revoke authority and request shutdown            | Stop new work, settle owned waits and report uncertainty |
| Display   | Journal, cursor, audience and delivery           | Emit ordered public observations                         |

The Host can impose stricter limits than a definition.
A model, capability, registered tool, or caller-supplied configuration cannot widen an effective grant.
A positive Harness decision remains subject to fresh checks at the resource owner.
Revocation can therefore stop dispatch after review.

### OwlSpace Hosted Flow

OwlSpace owns the Flow record, scheduling, principal resolution, lease and generation fences.
It selects the admitted Thread, Run, Agent definition, and scoped bindings.
OwlAgent owns process-local execution under that selection.

1. OwlSpace establishes current execution authority and chooses a committed predecessor.
2. The Harness validates the selected inputs and starts one driver.
3. OwlSpace can guard live steering against a change of authority at admission.
4. The Harness reports outcomes and supplies eligible continuation data.
5. OwlSpace checks its durable fences when publishing progress or terminal records.

A stale worker can finish local cleanup after losing its lease.
Its late result cannot supersede a newer generation's record.
A Flow lease grants neither file access nor browser control; each binding carries its own scope.
The library needs no OwlSpace database schema, scheduler, or Gateway connection.

## Evidence across boundaries

Each receipt answers one question. The recipient uses evidence from the owner of the next transition.

| Evidence             | Established fact                    | Next authority                                 |
| -------------------- | ----------------------------------- | ---------------------------------------------- |
| Input accepted       | The live Run owns pending input     | Driver records incorporation                   |
| Review approved      | A specific invocation passed review | Execution boundary checks current authority    |
| Execution retained   | An identified owner holds work      | Owner reports settlement                       |
| Operation dispatched | Work reached a dispatch boundary    | Provider or reconciliation establishes effects |
| Run terminal         | The driver settled local ownership  | Host decides publication                       |
| Checkpoint committed | A fenced version is authoritative   | Host selects a continuation                    |
| Event observed       | A consumer saw a public item        | Host records delivery acknowledgements         |

A lost reply can leave effects unknown. Cancellation stops what the owner can still stop.
Neither event proves rollback. [Execution ownership](06-execution-ownership-and-effect-recovery.md)
governs retained work, reconciliation, and replay eligibility.
[Run control](03-run-driver-steering-and-recovery.md) governs admission, recovery, and local terminal order.

## Trust and persistence

Executable capabilities and adapters are trusted application code in the Host process.
The Host selects that code. Tool descriptions, retrieved files, model output, external servers,
and restored payloads are data subject to validation at their receiving boundary.
A string in any of these sources cannot install code or mint a binding.

The Host keeps credentials and live handles outside portable values.
A scoped credential source can authorize a provider request without exposing its token to model input,
public observations, checkpoint state, or another connector.
The Host applies its own retention and access controls to sensitive conversation data.

Storage interfaces separate three kinds of lifetime:

- `StateBlobStore` holds bytes needed to reconstruct a checkpoint under its publication scope.
- `ObjectStore` admits immutable Agent objects and controls their retrieval.
- `FileMemoryStore` and `RecordMemoryStore` expose authorized memory across executions.

The Host can back all three with one service while keeping their reference domains distinct.
Portable reference stores require no embedded database.
[Checkpoint publication](07-checkpoints-context-and-compaction.md) and
[object and memory access](12-memory-objects-and-media.md) define the separate consistency rules.

## Protocol and compatibility boundaries

The owner of each format controls negotiation, decoding, and incompatible changes.
A crate release number cannot substitute for a format version or an upstream protocol handshake.

| Boundary                                | Compatibility authority                                                          |
| --------------------------------------- | -------------------------------------------------------------------------------- |
| Rust SDK and feature surface            | Public crate contracts and [composition](02-sdk-composition-and-capabilities.md) |
| Provider requests and artifacts         | [Model adapters and profiles](04-models-providers-and-output.md)                 |
| Tool names, schemas and pending calls   | [Tool preparation and deferred work](05-tools-permissions-and-deferred.md)       |
| Checkpoint envelope and capability data | Envelope version and independent capability namespaces                           |
| External agents                         | [Delegation and ACP](08-delegation-and-external-acp.md)                          |
| Mounts and operations                   | [Environment contract](09-environments-and-operations.md)                        |
| EIP v1                                  | [Execution providers and EIP client](10-execution-providers-and-eip-client.md)   |
| MCP and connector sessions              | [Connector contract](13-mcp-codeact-and-connectors.md)                           |
| Accounting dimensions                   | [Usage and valuation](14-usage-pricing-and-observability.md)                     |
| AG-UI 1.0 and `owlagent.*` extensions   | [Stream projection](15-ag-ui-stream-protocol-and-display.md)                     |

Readers accept additive metadata when ignoring it preserves meaning and authority.
A required semantic change needs explicit reader support or migration before execution.
Opaque extension data travels only through the preservation paths its owner defines.
An unknown required permission, effect disposition, or reference kind cannot be treated as an ordinary success.

Transport adapters preserve the upstream distinction between acceptance and completion.
The Host owns reconnect policy and durable cursors.
Rebuilding a display projection consumes observations; it cannot cause a model request, tool invocation, or continuation Run.

## Conformance Vectors

1. **Minimal embedding.** A Hosted Flow binds a model and a local tool with optional features off.
   The Run returns a result without a display adapter, EIP client, browser, or OAuth session.
2. **Feature union.** Browser alone accepts a Host browser transport. EIP alone exposes Environment execution.
   Both expose the tunnel bridge; neither activates a target without a grant.
3. **Dependency direction.** Removing the stream crate leaves Harness execution and checkpoint semantics intact.
   A direct model value and its facade reexport interoperate.
4. **Identity preservation.** `run-01` and `run-1` remain distinct. Recovery changes only the attempt identity;
   a subsequent continuation gets a new Run while retaining the original pending call identity.
5. **Lease loss.** A worker returns a local result after its generation expires.
   The Host rejects stale publication and reconciles any previously dispatched work.
6. **Observation loss.** A display consumer disconnects after a retained receipt.
   Reconnect replays observations without dispatching work or asserting execution success.
7. **Scope separation.** A valid Thread identifier and a checkpoint blob locator reach an object reader.
   Neither supplies authority to retrieve an Agent object.
