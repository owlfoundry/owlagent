# Architecture and crate boundaries

OwlAgent embeds a Rust agent execution loop in a Host process.
The Host decides who may run, which resources they may use, and which results become durable.
The Harness executes one admitted Run against those bindings and reports what happened.
Direct results, intermediate observations and display projections share the same execution semantics.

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

The authority boundary applies both in process and across services. The workspace ships the SDK
and protocol clients. Hosts supply application services, deployment, databases and user interfaces;
the remote execution service supplies the envd daemon.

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
    F -. prices .-> R[owlagent-prices]
    R --> C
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
| `owlagent-prices`          | Optional model estimates, exact Host overlays, and snapshot refresh       | Pricing feeds and Host overrides          |
| `owlagent-model`           | Models, profiles, providers, request projection and provider transports   | Scoped credentials and requests           |
| `owlagent-storage`         | State blob, object and memory interfaces; portable reference stores       | Host-selected backends and scope          |
| `owlagent-envd-client`     | EIP client sessions and transport evidence                                | Endpoint, session authority and deadlines |
| `owlagent-harness`         | Composition, Run driver, tools, capabilities, state and execution facades | Definition, input and Run bindings        |
| `owlagent-stream-protocol` | Public observation, AG-UI projection and display folding                  | Ordered public Harness items              |
| `owlagent`                 | SDK entry point and feature forwarding                                    | Embedding application's feature selection |

Core values support validation without an async executor.
A shared value belongs in core when independent boundaries exchange its meaning.
Provider options, storage credentials, and product policy stay with their owners.

The Harness owns the business `OutputContract`, its decoder and validation inside the loop.
The model crate projects resolved content, schemas and output requirements into the provider
request. It never opens a Host object catalog or queries Harness history to interpret a string.
Storage preserves scoped bytes; the EIP client exposes protocol capabilities independently of tools.

The facade reexports the owning crate types directly. Its root includes the Capability 2.0 composition, tool inventory and local execution contracts. Its optional Envd, realtime and display types follow the feature table below. Specialized APIs remain available under the owning crate namespaces.

The stream crate observes public Harness items downstream. Harness execution, accounting and checkpoints
work without an observer or a dependency on AG-UI.

## Cargo features

The default graph includes the execution core. Optional features add code; the Host selects
bindings and authorizes each use. The crate graph above shows direct library dependencies.
The following tables describe the additions and forwarding edges. All optional features start off.

| Crate                      | Base surface                                                                           | Optional features                                                        |
| -------------------------- | -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `owlagent-core`            | Pure identities, schemas, messages, usage and pricing values                           | None                                                                     |
| `owlagent-prices`          | Bundled genai-prices estimates and exact overlays, with no HTTP or executor dependency | `refresh` for a Host-driven HTTP cache                                   |
| `owlagent-model`           | Incremental Models, profiles and provider adapters                                     | `oauth` for credentials; `realtime` for `RealtimeSession` and transports |
| `owlagent-storage`         | State, object and memory contracts and reference stores, zero HTTP                     | `mem0` for REST adapters                                                 |
| `owlagent-envd-client`     | EIP v1 codecs, carriers and `a13n.cdp.v1` tunnel, independent of Chromium              | None required                                                            |
| `owlagent-harness`         | SDK, execution, Environments, LocalEnvironmentSource and Web/Connector interfaces      | See Harness table                                                        |
| `owlagent-stream-protocol` | AG-UI projection and display folding                                                   | `acp` → `owlagent-harness/acp`; `realtime` → `owlagent-harness/realtime` |
| `owlagent`                 | Core, model, storage and Harness reexports (`default = []`)                            | See facade table                                                         |

The Harness includes the Environment boundary and network-free Web and Connector interfaces in
its base build. HTTP adapters come from an explicitly enabled integration or a Host binding.

| Harness feature | Adds or forwards                                                                                  |
| --------------- | ------------------------------------------------------------------------------------------------- |
| `envd`          | Optional dependency on `owlagent-envd-client` for EIP execution                                   |
| `docker`, `e2b` | Independently selectable native adapters for existing targets                                     |
| `browser`       | Isolated CDP operations; the `a13n.cdp.v1` bridge requires both `browser` and `envd`              |
| `realtime`      | `owlagent-model/realtime` and live orchestration, independent of `browser`                        |
| `mcp`           | MCP client and local tool bindings                                                                |
| `codeact`       | `CodeActRuntime` interface and dispatch bridge; the Host supplies the runtime, with no bundled VM |
| `acp`           | External ACP client, independently selectable from the MCP client                                 |
| `otel`          | Inert observation hooks activated by Host bindings                                                |

| Facade feature                                       | Selection                                                                               |
| ---------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `prices`, `prices-refresh`                           | Optional price crate reexport; `prices-refresh` also forwards `owlagent-prices/refresh` |
| `stream-protocol`                                    | Optional `owlagent-stream-protocol` dependency and reexport                             |
| `envd-client`                                        | Optional `owlagent-envd-client` dependency and reexport plus `owlagent-harness/envd`    |
| `oauth`, `mem0`                                      | `owlagent-model/oauth` and `owlagent-storage/mem0`, respectively                        |
| `docker`, `e2b`, `browser`, `mcp`, `codeact`, `otel` | Each forwards the same-named Harness feature                                            |
| `acp`                                                | `owlagent-harness/acp` and `owlagent-stream-protocol?/acp`                              |
| `realtime`                                           | `owlagent-harness/realtime` and `owlagent-stream-protocol?/realtime`                    |

Weak forwarding adds ACP and realtime projections only when the stream crate is selected.
`owlagent/full` is the stable union of `stream-protocol`, `envd-client`, `oauth`, `mem0`,
`docker`, `e2b`, `browser`, `realtime`, `mcp`, `codeact`, `acp` and `otel`. Cargo's
`--all-features` selects every feature of the selected packages, including future additions.
The Host opts into `prices` or `prices-refresh` separately from `full`. See [pricing catalogs](14-usage-pricing-and-observability.md#imported-pricing-catalogs).

A minimal Hosted Flow uses Host model, tool and persistence bindings with defaults disabled.
Enable `testing` on the model, Harness, or facade for deterministic fixtures. The facade forwards
it to both owning crates. The default and `full` feature sets exclude test fixtures.

Feature unification cannot activate a binding or reinterpret a checkpoint. A missing required
capability fails binding before dependent work; optional absence follows the definition.

### Browser isolation

`owlagent-harness/browser` owns scope, target and page identity, CDP operations and lifecycle
evidence. Its subsystem consumes a scoped transport independently of Agent composition, Model
selection and Store access.

```mermaid
flowchart LR
    A[Harness capability] -->|scoped request| B[Browser scope and pages]
    B --> C[CDP transport boundary]
    C --> L[Host browser connection]
    C -. browser and envd .-> T[EIP tunnel bridge]
    T --> E[owlagent-envd-client]
    A -->|publish authorized output| O[Object interface]
```

The composing capability translates arguments and publishes authorized output. The subsystem
returns bytes and target evidence. [Browser scope](11-multi-browser-and-live-desktop.md) governs
selection, page authority, human control and reference validity. A tunnel or Environment alias
alone grants no browser access. Optional native [Computer tools](09-environments-and-operations.md#computer-clipboard-and-accessibility)
use Environment operations independently of CDP or duplex models. `realtime` adds the Live share,
frame and control lifecycle; it reuses the Computer tools and their dispatch authority.

## Identity domains

An identifier names an entity in the issuing authority's scope.
Its exact opaque value survives conversion between public boundaries.
Case folding, trimming, numerical interpretation, and Unicode normalization change identity.
The Host validates incoming identifiers against the intended namespace before admission.

| Identity                        | Issuer                        | Uniqueness and continuity                                                                                 |
| ------------------------------- | ----------------------------- | --------------------------------------------------------------------------------------------------------- |
| `ThreadId`                      | Host                          | Conversation in the Host namespace; fresh on fork                                                         |
| `lineage_id`                    | Host                          | Independently advancing continuation history; retained across Runs, fresh on fork                         |
| `RunId`                         | Host or delegated allocator   | One admission within the Thread, including all recovery attempts                                          |
| `(source, input_id)`            | Authorized input source       | Semantic input within a lineage; stable through retry, incorporation and compaction                       |
| `submission_id`                 | Submitter                     | One steering submission in the source scope, known before acceptance and reusable for lookup              |
| `ModelAttemptId`                | Harness                       | One cancellable primary attempt within a Run; fresh on replacement or restored execution                  |
| Model `call_id`                 | Generation admission boundary | One generation in the accounting scope, shared by continuation segments                                   |
| `(record_id, response_ordinal)` | Usage owner                   | One contribution within `usage_id`; retained for cumulative updates and resumed accounting                |
| `ResponseId`                    | History owner                 | One response occurrence, unique across the lineage even after compaction                                  |
| `CallKey`                       | History owner                 | Response and ordinal in emission order; retained until the original slot settles and in history           |
| Nested target occurrence        | Dispatching wrapper           | One child invocation under its enclosing occurrence; stable through recovery, distinct for repeated calls |
| `ExecutionId`                   | Execution owner               | One admitted execution in its retention scope, addressable across authorized Runs                         |
| `OperationId`                   | Operation boundary            | One operation in the exact provider scope, stable through reconciliation                                  |

Delegated allocation preserves the issuer's uniqueness obligations. A continuation gets a new
`RunId`; a display reconnect keeps the existing one. [Steering](03-run-driver-steering-and-recovery.md)
correlates submissions with semantic inputs. [Accounting](14-usage-pricing-and-observability.md)
correlates generations with contributions. Several provider requests can share an attempt.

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
Adapters project narrower wire identifiers at the boundary and retain the inverse mapping when needed.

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

OwlSpace selects a committed predecessor and binds the authorized principal, delivery claim,
Run generation and resource grants. The Harness validates the selection, executes the Agent and
returns candidate progress. OwlSpace can guard steering at acceptance and checks its lease and
generation again when publishing. A stale worker may finish cleanup but cannot replace a newer
record. Resource owners enforce their own file, browser and operation grants.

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

The Host authorizes routes; SDK-owned direct network clients enforce the
[connection address ceiling](02-sdk-composition-and-capabilities.md#binding-a-run).
The core owns pure address classification. Each transport binds that classification to its actual
DNS answers and dial, without introducing network dependencies into the core.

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

| Boundary                                | Compatibility authority                                                            |
| --------------------------------------- | ---------------------------------------------------------------------------------- |
| Rust SDK and feature surface            | Public crate contracts and [composition](02-sdk-composition-and-capabilities.md)   |
| Provider requests and artifacts         | [Model adapters and profiles](04-models-providers-and-output.md)                   |
| Tool names, schemas and pending calls   | [Tool preparation and deferred work](05-tools-permissions-and-deferred.md)         |
| Checkpoint envelope and capability data | [Checkpoint format](07-checkpoints-context-and-compaction.md) and namespace owners |
| External agents                         | [Delegation and ACP](08-delegation-and-external-acp.md)                            |
| Mounts and operations                   | [Environment contract](09-environments-and-operations.md)                          |
| EIP v1                                  | [Execution providers and EIP client](10-execution-providers-and-eip-client.md)     |
| MCP and connector sessions              | [Connector contract](13-mcp-codeact-and-connectors.md)                             |
| Accounting dimensions                   | [Usage and valuation](14-usage-pricing-and-observability.md)                       |
| AG-UI 1.0 and `owlagent.*` extensions   | [Stream projection](15-ag-ui-stream-protocol-and-display.md)                       |

Readers accept additive metadata when ignoring it preserves meaning and authority.
A required semantic change needs explicit reader support or migration before execution.
Opaque extension data travels only through the preservation paths its owner defines.
Reject unknown required permissions, effect dispositions and reference kinds before execution.

Transport adapters preserve the upstream distinction between acceptance and completion.
The Host owns reconnect policy and durable cursors.
Display reconstruction consumes observations only. It cannot trigger execution or continuation.

## Conformance vectors

1. **Minimal embedding.** A Hosted Flow binds a model and a local tool with optional features off.
   The Run returns a result without a display adapter, EIP client, browser, or OAuth session.
2. **Feature isolation.** Build each crate alone, then each feature alone with defaults off.
   Browser alone uses a Host transport. Envd alone runs Environment operations. Only the pair
   exposes the bridge. Compare facade `full` with its explicit expansion and separately build
   `--all-features`. Verify weak forwarding with and without `stream-protocol`.
3. **Dependency direction.** Removing the observer preserves execution and checkpoint semantics.
   A direct model value and its facade reexport interoperate.
4. **Identity preservation.** `run-01` and `run-1` remain distinct. Recovery keeps `RunId` and
   changes `ModelAttemptId`. A continuation gets a new Run and preserves the pending `CallKey`.
5. **Lease loss.** A worker returns a local result after its generation expires.
   The Host rejects stale publication and reconciles any previously dispatched work.
6. **Observation loss.** A display consumer disconnects after a retained receipt.
   Reconnect replays observations without dispatching work or asserting execution success.
7. **Scope separation.** A valid Thread identifier and a checkpoint blob locator reach an object reader.
   Neither supplies authority to retrieve an Agent object.
