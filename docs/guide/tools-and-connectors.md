---
title: Tools, MCP, CodeAct, Web, and connectors
description: Expose local functions and external capabilities under separate Host authority and execution policies.
---

# Tools and connectors

Use an async Rust closure to add a local tool. Static local tools can run directly through `EmbeddedHost`.

## Register a local function

In the [provider CLI](./getting-started), replace `src/main.rs` with the example below. Add `serde` with `derive` and `schemars` 1. Tool arguments and final output have separate types:

```bash
cargo add serde --features derive
cargo add schemars@1
```

```rust
use owlagent::{Agent, EmbeddedHost, OpenAiResponses, Tool, Toolset};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize, JsonSchema)]
struct Pair { left: i32, right: i32 }

#[derive(Deserialize, JsonSchema)]
struct Answer { sum: i64 }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let tools = Toolset::new()
        .tool(Tool::no_args("ping", "Check service status", || async { "pong" }))
        .tool(Tool::from_fn("add", "Add two integers", |p: Pair| async move {
            (i64::from(p.left) + i64::from(p.right)).to_string()
        }));
    let agent = Agent::builder("calculator")
        .toolset(tools)
        .output_json::<Answer>()
        .build()?;
    let model = OpenAiResponses::from_env("gpt-5.4")?;
    let host = EmbeddedHost::new(model.into_binding());
    let answer = agent.run("Use add to sum 19 and 23.")
        .embedded(host).await?.into_output()?;
    println!("{}", answer.sum);
    Ok(())
}
```

`Tool::from_fn` validates arguments against the schema before decoding them. `output_json` validates the final result and omits a public view by default. Use `output_json_with_view` to select public fields or `output_json_public` to publish the entire serializable value.

For cancellation and deadlines, use `Tool::with_context`. Its callback receives `Arc<D>`, the arguments, and a `ToolCallContext` with `operation_id()` for log correlation.

To correlate calls in your host logs, register this `add` in place of the previous one:

```rust
use owlagent::ToolCallContext;

let add = Tool::with_context(
    "add", "Add two integers",
    |_, p: Pair, ctx: ToolCallContext| async move {
        eprintln!("add: {:?}", ctx.operation_id());
        (i64::from(p.left) + i64::from(p.right)).to_string()
    },
);
let tools = Toolset::new().tool(add);
```

## Bind MCP and CodeAct independently

Enable `mcp` for `McpCapability` and a host-supplied `McpRunInput` with transport, grants, and a schema compiler. Enable `codeact` for `CodeActCapability` and an `Arc<dyn CodeActRuntime>`.

Use a dedicated local run for this example. The host has approved the MCP loopback endpoint `127.0.0.1` and prepared `local_run_policy` for this run. Intersect its allowed hosts with the loopback address and bind the configuration once:

```rust
use owlagent::{
    core::PrivateNetworkAccess,
    harness::run::HostConfiguration,
};

let mut host: HostConfiguration = local_run_policy;
let loopback = "127.0.0.1";
match &mut host.limits.allowed_hosts {
    Some(hosts) => hosts.retain(|name| name == loopback),
    None => host.limits.allowed_hosts = Some([loopback.to_owned()].into()),
}
host.limits.private_network_access.get_or_insert(PrivateNetworkAccess::AllowLocal);
let bindings = bindings
    .with_capability_input(&mcp, mcp_input)
    .with_codeact_runtime(runtime)
    .replace_host_configuration(host);
```

- **MCP:** Only blocks without `audience` or with a valid audience including `assistant` reach the model. User-only, empty, and malformed audiences are dropped. Protocol `_meta` stays out of model content; `structuredContent` remains application data.
- **CodeAct:** `run_code` executes supplied source. For `run_program`, use `{"alias":"review","path":"report.py"}`. The alias selects only the UTF-8 program source. Nested calls select their own mounts and require their own grants. Permit inline callbacks explicitly with `CodeActToolPolicy::Inline`.
- **Web and connectors:** Bind `WebProvider` for search or retrieval. Bind `ConnectorProvider` and `ConnectorHost` to a pinned account and catalog. Verify webhook envelopes and deduplicate events before delivery.

::: warning Direct network access
`replace_host_configuration` replaces the entire host configuration. Do not overwrite existing host restrictions, budgets, grants, or required checks with `HostConfiguration::default()`.

Direct connections default to `PrivateNetworkAccess::Deny`. `AllowLocal` applies to the entire run, not just one MCP server. The example preserves an explicit `Deny` and keeps loopback blocked if the original allowlist excluded it. Cloud metadata addresses remain blocked. Recheck redirects and resolved addresses before connecting.
:::

## Customize decoding and discovery

For custom decoding or result conversion, pass a declaration, decoder, invocation function, and result projection to `Tool::raw`.

```mermaid Discovery shows a redacted definition. Execution still requires a grant for the original target.
flowchart TD
    D[Discovery] --> T[Resolved tool]
    T --> A[Host grant]
    A --> R[Tool result]
```

For a large definition, call `describe_tool` with `group`, `name`, and an RFC 6901 `pointer` such as `/schema/properties/key`. Selection runs on a redacted copy and does not follow `$ref`. Oversized objects and arrays return child pointers; long strings page by Unicode scalar offset. Pass the returned `scope` and `next_offset` as the next request's `scope` and `offset`.

Next: [delegate a scoped task](./subagents).
