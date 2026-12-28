---
title: Core concepts for Rust agent developers
description: Learn how Agent, Toolset and Capability fit together and when to use EmbeddedHost or RunBindings.
---

# Core concepts

An agent defines instructions, callable tools and a rule for accepting an answer. Build the definition once and supply a model when you run it. Each question starts a **run** with its own inputs, permissions and result.

## Follow one question

Consider “How many open issues are assigned to me?” Your service knows who signed in. Give that identity to the lookup tool through `D`, let the model choose a filter, and ask for an `O` containing the count.

```mermaid A definition can serve many requests. The host binds resources for each one.
flowchart TD
    A[Agent] --> R[Run]
    H[Host] -->|D + model + grants| R
    R --> M[Model]
    M -->|lookup| T[Tool]
    T -->|count| M
    M -->|validated O| F[RunResult]
```

1. **Build.** `Agent::builder("issues")` starts a definition. `build()` checks the composition and returns a reusable `Agent<D, O>`. The defaults are `()` and `String`.
2. **Bind.** `agent.run(question)` creates a `RunBuilder`. Pass the signed-in user's dependencies to `.deps(value)` and select `.embedded(host)` or `.host(bindings)`.
3. **Drive.** The harness sends a request, checks any tool calls and feeds replies back until the run settles. Consume the result or stream as shown below.

## Decide what to share

| Object                   | Lifetime                     | Example                                                                                           |
| ------------------------ | ---------------------------- | ------------------------------------------------------------------------------------------------- |
| `Agent<D, O>`            | Across requests              | A reusable issue reporter with a typed answer                                                     |
| `Toolset<D>`             | Definition                   | Related Rust functions such as search and count, grouped for reuse                                |
| `Capability`             | Registered on the definition | An integration that contributes behavior, tools or context and can consume run-specific resources |
| `D` (often named `Deps`) | Per run                      | A scoped database client and user ID received by tools as `Arc<D>`                                |
| `O`                      | Completed answer             | A `String` or a struct such as `IssueCount`                                                       |

`Deps` is a struct you define. Put credentials and service clients there. Put model-supplied fields in a separate argument struct. In the issue example, the tool gets the user ID from the authenticated context and the status filter from its arguments.

## Choose a tool or capability

Start with the narrowest interface that fits your application:

| Interface    | Choose it when                                                              | What to bind                                                                                 |
| ------------ | --------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| `Tool<D>`    | One Rust function performs a task, such as looking up an issue              | Register `.tool(...)` once and inject `D` on the run                                         |
| `Toolset<D>` | Several functions share a dependency type                                   | Group the functions and register `.toolset(...)` on each agent that uses them                |
| `Capability` | An integration prepares a catalog dynamically or needs controlled resources | Register `.capability(...)` on the definition and supply the resources through `RunBindings` |

`EmbeddedHost` exposes statically registered local tools and the built-in working-state and handoff tools by default. For example, the [coding CLI](./app-cli-agent) uses two such functions to read a project. To authorize a local handler supplied by a capability, call `EmbeddedHost::new(model).allow_local(owner, "lookup")` with its `CapabilityId` and original tool name, before any prefix or rename.

For a catalog backed by host resources, select the resources for each request:

- `EnvironmentCapability` uses [mounts](./environments) from `with_mounts`.
- `McpCapability` uses a server-specific [MCP host](./tools-and-connectors) via `with_capability_input`.
- `BrowserCapability` uses the [browser catalog](./browser-and-realtime) from `with_browsers`.

## Choose a host

The **host** is the application running OwlAgent. `EmbeddedHost` creates a fresh identity and grants access to statically registered local functions. Use it for the [first CLI](./getting-started). For a service, supply `RunBindings` built from the authenticated request:

```rust
use owlagent::{Agent, CancellationToken, ModelBinding, RunBindings, RunResult};
use owlagent::harness::run::{RunAuthority, RunIdentity, StreamTruncated};
use std::sync::Arc;

async fn ask(agent: &Agent, question: &str, identity: RunIdentity,
             model: ModelBinding<'_>, grants: Arc<RunAuthority>)
    -> Result<RunResult<String>, StreamTruncated>
{
    let host = RunBindings::new(identity, model, grants, CancellationToken::new());
    agent.run(question).host(host).await
}
```

`ask` uses `RunBindings::new` for a model-only request. To execute tools in the service, add [execution guards](./host-runs) with `.with_execution_guards(ordering, gate)`. The ordering coordinator sequences work on the thread; the gate authorizes the exact operation and records its outcome.

For durable recovery, add `.with_checkpoint(...)`. The harness offers checkpoints to `BoundarySink`, the storage adapter implemented by your service. The host chooses which version to commit in a [database transaction](./app-hosted-service).

## Consume one execution

| Need                    | Consumer    | What you get                                                    |
| ----------------------- | ----------- | --------------------------------------------------------------- |
| Wait for the answer     | `.await?`   | `RunResult<O>` with status, usage and public history            |
| Update a terminal or UI | `.stream()` | `RunStream<O>` with observations and a final `RunEvent::Result` |

## Route the result

Choose one consumer per invocation. `result.view()` borrows a `RunResultView` so you can decide what to do next. `result.into_output()` consumes the result and extracts the business value on `Completed(Some(_))`. Other cases return `IntoOutputError`; call `into_result()` to recover the full result.

| View                | Next step                                                                                                  |
| ------------------- | ---------------------------------------------------------------------------------------------------------- |
| `Completed`         | Use the value, or finish a live session that has no business output                                        |
| `Deferred`          | Collect [human decisions or external tool results](./human-in-the-loop-and-steering) for the pending batch |
| `ProviderSuspended` | Reattach the provider generation with its original [usage scope](./usage-and-pricing)                      |
| `Cancelled`         | Record cancellation and reconcile outstanding operations                                                   |
| `Failed`            | Inspect the safe cause and outstanding obligations before retrying                                         |

Both suspension variants end the current run. The host can start a successor when the decision or provider continuation is available.

## Save the right state

| Goal               | Data                    | How to use it                                                                                        |
| ------------------ | ----------------------- | ---------------------------------------------------------------------------------------------------- |
| Show a transcript  | `result.public_history` | Apply audience redaction before rendering or logging                                                 |
| Continue execution | `CheckpointCandidate`   | Select the version committed through `BoundarySink` and call `agent.resume(...)` with fresh bindings |
| Restore the screen | `DisplayFold`           | Load an authorized snapshot and replay the [remaining display events](./stream-and-display)          |

A transcript leaves out private continuation data. Keep the committed checkpoint for the next worker and the display snapshot for the next connection. See the [architecture](./architecture) for how both fit together.
