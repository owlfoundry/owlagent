---
title: Rust tools, MCP, CodeAct and connectors
description: Register typed Rust functions, inspect cancellation, adapt raw JSON tools and bind external integrations per run.
---

# Tools and connectors

A tool is a function the model can request by name. The harness validates its arguments, checks permission and returns its reply to the model. Start with a small toolset and add run-specific context where needed.

## Register a local function

Add Serde with `derive`, Schemars 1 and `serde_json` to the [quickstart project](./getting-started). This module exposes four tools for a single repository. Each function asks for just the inputs it uses.

```rust
use owlagent::{Agent, BuildError, Json, SafeFailure, Tool, ToolCallContext, Toolset};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

struct Deps { repo: String }
#[derive(Deserialize, Serialize, JsonSchema)]
struct Issue { id: u32 }

fn tools() -> Toolset<Deps> {
    Toolset::new()
        .tool(Tool::no_args("ping", "Check availability", || async { "ready" }))
        .tool(Tool::from_fn("label", "Format a number", |i: Issue| async move {
            format!("#{}", i.id)
        }))
        .tool(Tool::with_deps("issue", "Format an issue ID",
            |d: Arc<Deps>, i: Issue| async move { format!("{}#{}", d.repo, i.id) }))
        .tool(Tool::with_context("inspect", "Inspect an issue",
            |d: Arc<Deps>, i: Issue, ctx: ToolCallContext| async move {
                eprintln!("inspect {:?}, due {:?}", ctx.operation_id(), ctx.deadline());
                if ctx.is_cancelled() {
                    return Err(SafeFailure::new(owlagent::core::ErrorKind::ToolOrExecution,
                        "inspection_stopped", "Inspection stopped."));
                }
                Ok(Json(serde_json::json!({"repo": d.repo, "id": i.id})))
            }))
}

fn reporter() -> Result<Agent<Deps, String>, BuildError> {
    Agent::builder("issues").deps::<Deps>().toolset(tools()).build()
}
```

Call `reporter()?.run("Inspect issue 42").deps(Deps { repo: "owl".into() }).embedded(model).await?` with the binding from the quickstart. Reuse `tools()` in another builder with the same `D`.

| Constructor    | Callback receives            | Use it for                              |
| -------------- | ---------------------------- | --------------------------------------- |
| `no_args`      | `()` (no parameters)         | A status check                          |
| `from_fn`      | `A`                          | A pure calculation                      |
| `with_deps`    | `Arc<D>, A`                  | A scoped client or configuration        |
| `with_context` | `Arc<D>, A, ToolCallContext` | A cancellable operation with a deadline |

Use an object argument type with `Deserialize`, `Serialize` and `JsonSchema`. The schema describes the call to the model. `ToolCallContext` exposes the cancellation token through read-only `is_cancelled()` and `cancelled().await`. For a long read, race that future against the read with `tokio::select!`. Correlate retries using `operation_id()` and log `occurrence()` to distinguish calls with identical inputs.

## Return useful content

`IntoToolOutput` converts a return value to canonical content. Return `String` or `&str` for text, `Json<T>` for a serializable object, `Vec<Content>` for multiple parts, or `()` for an empty reply. `Result<T, E>` requires `T: IntoToolOutput` and `E: Into<SafeFailure>`. Map provider diagnostics to a safe code and message before returning them.

The tool reply feeds the next model request. Use [structured output](./agents-and-outputs) to validate the final answer your application receives.

## Customize decoding and discovery

`Tool::raw` separates declaration, decoding, invocation and output projection. Adapt an existing JSON API by mapping its wire value at these boundaries:

```rust
use owlagent::{Content, Tool, harness::tools::ToolDeclaration};
use serde_json::{Value, json};

fn echo() -> Tool<()> {
    Tool::raw(
        ToolDeclaration::new("echo", json!({
            "type":"object", "properties":{"text":{"type":"string"}}, "required":["text"]
        })),
        Ok::<Value, _>,
        |_, args, _| Box::pin(async move { Ok(args["text"].clone()) }),
        |value| Ok(vec![Content::Text(value.to_string())]),
    )
}
```

With tool discovery enabled, the model calls `describe_tool` to expand a large schema on demand. It supplies `group`, `name` and an RFC 6901 `pointer`, for example `/schema/properties/text`. Discovery works on a redacted copy. Follow child pointers for large containers; for long strings, return the previous `scope` and `next_offset` as `scope` and `offset`. Execution checks the grant for the original target.

A [Capability](./capabilities) can also supply a `BoundToolset` with `prepare(RunView)` and apply `ToolsetLayer` policies to its inventory before the driver publishes the surface. `ToolDefinition` is the model-facing declaration; `Tool` and `ToolAdapter` register local execution and validation.

## Own long-running tool work

Register `ToolExecutionCapability` on the Agent when the model should be able to inspect work owned by `LocalToolExecutionRuntime`. Attach the same runtime to Host bindings. Reuse it for Runs that need to observe retained work; bind the current effect gate, Thread ordering and the appropriate checkpoint policy separately.

Call `Tool::with_release_after(wait)` to let the runtime take over a typed tool after its foreground wait, or `EnvironmentCapability::with_shell_release_after(wait)` to tune the foreground wait for runtime-owned Shell calls (default two seconds). A receipt confirms retained ownership rather than completion. `tool_execution_result` returns object references and marks omitted attachments. For MCP media, set `McpLimits.max_result_bytes` independently of the transport limits; it defaults to 256 KiB.

```rust
use owlagent::{
    ExecutionAuthorizer, LocalExecutionLimits, LocalToolExecutionRuntime, RunBindings,
    SafeFailure, ToolExecutionCapability,
};
use std::sync::Arc;

async fn attach_runtime<'a>(
    host: RunBindings<'a>,
    controls: &ToolExecutionCapability,
    authorize: Arc<ExecutionAuthorizer>,
) -> Result<(RunBindings<'a>, LocalToolExecutionRuntime), SafeFailure> {
    let runtime = LocalToolExecutionRuntime::in_memory(LocalExecutionLimits::default(), authorize)
        .await?;
    Ok((controls.attach(host, runtime.clone()), runtime))
}
```

Use `BlobBackedExecutionRecordStore` with a private state blob store and a Host-owned record head to retain records across restarts. Results have a capacity and TTL. A record and a foreground release receipt establish ownership; they do not settle a still-running operation.

## Bind MCP and CodeAct independently

Enable `mcp` for a remote tool server and `codeact` for a host-managed code runner. The combined example takes an MCP host and runtime that your application has already scoped. Register the same capability whose ID you bind:

```rust
use owlagent::{Agent, RunBindings, RunStream};
use owlagent::harness::{
    capability::codeact::{CodeActCapability, CodeActRunner, CodeActRuntime},
    mcp::{McpCapability, McpHost, McpRunInput},
};
use std::sync::Arc;

fn connected(host: RunBindings<'_>, server: Arc<dyn McpHost>, runtime: Arc<dyn CodeActRuntime>,
             grants: std::collections::BTreeSet<String>)
    -> Result<RunStream<String>, Box<dyn std::error::Error>>
{
    let mcp = McpCapability::new("tickets", "desk")?.with_grants(grants);
    let host = host.with_capability_input(&mcp, McpRunInput(server))
        .with_codeact_runtime(runtime);
    let agent = Agent::builder("desk")
        .capability(mcp)
        .capability(CodeActCapability::new([CodeActRunner::Inline]))
        .build()?;
    Ok(agent.run("Count open tickets by priority").host(host).stream())
}
```

- **MCP:** Supply the transport, tool grants and schema compiler through the host. Use a distinct lowercase prefix per server. Route assistant-visible content to the model and retain protocol metadata in the application.
- **CodeAct:** `Inline` enables `run_code`. Add `Program` for `run_program` and select a UTF-8 source file by alias and path. Grant each nested tool its target mount and explicitly allow inline callbacks with `CodeActToolPolicy::Inline`. Graph responses require a CodeAct runner to be the sole tool call in its batch.

::: warning Authorizing a local MCP endpoint
For approved loopback MCP, dedicate a run to that endpoint, intersect `RunLimits.allowed_hosts` with the approved hosts and apply `PrivateNetworkAccess::AllowLocal` at run scope. Preserve stricter tenant restrictions. Check redirects and resolved addresses on each hop.
:::

Configure `McpOnError::Fail` for required sources or `Skip` for optional connection and discovery failures. `McpHost::protocol` defaults to `McpProtocol::Current`; use `LegacyInitialize` only for an approved server that needs an older handshake. The Host's `DefinitionAuthority` governs which discovered definitions reach the model. Calling the target still requires the current tool grant.

## Route Web requests and connector calls

1. For public lookups, use `owlagent::harness::web`. Construct `WebAccess::new(provider, limits)` from a `WebProvider` and the effective run limits. Choose `search` for discovery and `scrape` for a specific page.
2. For account-backed actions, use `owlagent::harness::connector`. Pair a `ConnectorProvider` with a `ConnectorHost`. Complete `start_setup` and `complete_setup` for the user's scope. Pin the account and the version returned by `tool_catalog` before `dispatch`.
3. For inbound events, call `verify_event` and deduplicate the verified envelope before delivery. For write operations, add [human review](./human-in-the-loop-and-steering).
