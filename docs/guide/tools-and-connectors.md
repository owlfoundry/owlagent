---
title: Tools, MCP, CodeAct, Web, and connectors
description: Expose local functions and external capabilities under separate Host authority and execution policies.
---

# Tools and connectors

Use an async Rust closure to add a local tool. Static local tools can run directly through `LocalHost`.

## Register a local function

```rust
use owlagent::Agent;

let agent = Agent::builder("status")
    .tool_text0("ping", "Return service status", || async { "pong" })
    .build()?;
let text = agent.run("Call ping").embedded(model.binding()).await?.into_output()?;
```

For arguments, derive `Deserialize`, `Serialize`, and `JsonSchema` on the argument type and use `tool_fn`. Use `tool_with_context` to receive the operation ID, target occurrence, cancellation, and deadline. Group related tools with `Toolset`.

```mermaid Discovery shows a redacted definition. Execution still requires a grant for the original target.
flowchart TD
    D[Discovery] --> T[Resolved tool]
    T --> A[Host grant]
    A --> R[Tool result]
```

For a large definition, call `describe_tool` with `group`, `name`, and an RFC 6901 `pointer` such as `/schema/properties/key`. Selection runs on a redacted copy and does not follow `$ref`. Oversized objects and arrays return child pointers; long strings page by Unicode scalar offset. Pass the returned `scope` and `next_offset` as the next request's `scope` and `offset`.

## Bind MCP and CodeAct independently

Enable `mcp` for `ContextualMcp` and a host-supplied `McpRunInput` with transport, grants, and a schema compiler. Enable `codeact` for `CodeActCapability` and an `Arc<dyn CodeActRuntime>`.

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
    .bind(&mcp, mcp_input)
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

Next: [delegate a scoped task](./subagents).
