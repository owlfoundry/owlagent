# Architecture and crate boundaries

## Design position

OwlAgent is a Rust library for embedding an agent execution loop into a host. The harness owns process-local execution, model attempts, observation, and continuation. The host owns admission, identity allocation, deployment, credentials, durable storage, and external authorization. This specification defines the accepted boundaries; the initial workspace implements shared primitives and compiling boundary modules.

The seven crates form the [workspace DAG](../README.md#crates). Core owns canonical IDs, message content, usage, valuation, and errors. Model, storage, and the envd client depend only on core. Harness composes core, model, and storage; its `envd` feature enables the envd client. Stream protocol depends on core and harness. The facade exposes core, model, storage, and harness by default, and enables stream protocol and envd client through `stream-protocol`, `envd-client`, or `full`. The harness never depends on stream protocol.

## Models and agent execution

`owlagent-model` owns `Model` and `Provider`, model profiles, and provider-neutral requests, responses, and streams. HTTP and SSE provider adapters, `SelfHealingModel`, and optional `oauth` support belong to this crate. Provider-specific request repair is distinct from the harness's logical run recovery.

`owlagent-harness` owns agent composition (`AgentDefinition`, `Capability`, `Toolset`, and `HarnessBuilder`), structured output, deferred tools and approvals, and outer `Plugin` middleware. The host supplies per-run `RunBindings`; the harness exposes `AgentContext` and `HarnessRunStream`. A run retains its identity across bounded `ModelAttempt` recovery. Recovery preserves accepted progress, usage, and completed tool results and does not replay side effects as a substitute for reconciliation.

The harness owns `HarnessState` snapshot and resume, compaction, and subagent lifecycle. A continuation snapshot carries portable execution state; the host decides how to store, locate, and authorize it. Embedders select their own durable store and policies. The workspace contains no embedded database engine, CLI, desktop app, Python bindings, RPC server, or envd daemon.

## Strict Immediate Steering

Strict Immediate Steering requires a host-supplied `ToolExecutionRuntime`. Readiness waiting has a finite admission budget and leaves input unaccepted. At acceptance, the runtime rechecks readiness, invokes the synchronous `before_accept` guard, and enqueues under one mailbox transition. A rejected guard, expired budget, or cancellation before acceptance leaves no queued input. Strict admission does not silently fall back to ordinary queueing.

During primary model generation, the harness can drain the active model attempt and continue with accepted input. During tool work, it preserves admitted invocations, tool policy, and the native tool batch; it can release supported foreground waits while the host retains the work. A retained execution receipt is acceptance evidence, not a terminal result. An enqueue acknowledgement likewise says nothing about incorporation into model history. Pending accepted input survives snapshot and resume until canonical history proves incorporation.

OwlSpace Hosted Flow is a first-class host integration. OwlSpace owns scheduling, host authorization, and durable Flow records. OwlAgent owns the scoped live run and its execution transitions. OwlSpace can use `before_accept` to check current host authority at the admission boundary without putting OwlSpace policy or schemas into the library.

## State, objects, and memory

`StateStore` is the host-selected persistence boundary for continuation data that `HarnessState` references. It can externalize eligible binary content and retained inline subagent snapshots. A continuation reference has resume semantics and stays scoped to state reconstruction.

`ObjectStore` owns a separate immutable binary catalog. It admits objects as `owlagent-object://obj_*` references. Object Reference Transport represents an authorized object reference at an integration boundary; display or state references do not grant object access. The host chooses lookup, authorization, and delivery policy for object bytes.

`FileMemoryStore` and `RecordMemoryStore` own file-oriented and record-oriented memory contracts. The storage crate supplies database-free interfaces and is the home for portable in-memory and local reference backends. Host-specific database adapters remain outside the workspace.

## Environment execution

The harness exposes a database-free, multi-mount facade through `EnvironmentConnector` and `EnvironmentExecution`. It binds environments to a run and leaves provider acquisition and host access policy with the owning connector and host.

`owlagent-envd-client` implements the client side of [EIP v1](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) for HTTP, reverse WebSocket, and stdio. Upstream EIP owns methods, session semantics, framing, and operation outcome evidence. The client preserves the distinction between possible dispatch and verified completion and does not replay uncertain mutations after transport loss. The harness chooses whether to use the EIP connector through its `envd` feature.

## AG-UI observation

`owlagent-stream-protocol` is a downstream, process-local observer of public harness items. `HarnessAguiObserver` projects a single run; `HarnessAguiStreamObserver` projects the root stream with forwarded observations from inline children. Emit standard [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) events where semantics match, and use namespaced `owlagent.*` `CUSTOM` events for the remaining public observations. `DisplayFold` projects incremental display item patches from the observation stream.

`resume()` reconstructs a finite, ordered prefix on a fresh observer. It stages the new observer state and installs it only after successful exhaustion. Invalid, cancelled, or incomplete replay publishes no partial state, and historical observations are not republished as live events. The host owns event journals, replay cursors, HTTP/SSE transport, and user delivery; the observer opens no storage or network connection.
