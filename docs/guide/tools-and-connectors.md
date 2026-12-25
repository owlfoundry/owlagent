---
title: Tools, MCP, CodeAct, Web, and connectors
description: Expose local functions and external capabilities under separate Host authority and execution policies.
---

# Tools and connectors

Expose a Rust function to an agent, then decide which remote tools and callbacks may join it. The base build supports local tools, Web and Connector interfaces. The host supplies authorization, execution ordering, and an effect gate. The example uses `serde_json` and a `HarnessBuilder<(), String>` with a cost policy.

## Register a local function

```rust
use owlagent::{core::Content, harness::tools::{Tool, ToolDeclaration}};
use serde_json::{Value, json};

let ping = Tool::standalone(
    ToolDeclaration::new("ping", json!({"type":"object", "properties":{}})),
    Ok::<Value, _>,
    None,
    |_, _| Box::pin(async { Ok(()) }),
    |()| Ok(vec![Content::Text("pong".into())]),
);
let agent = builder.tool(ping).build()?;
```

Ask the model to call `ping` with `{}`. The projected tool reply contains `pong`. Inspect the tool result separately from the final model answer.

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
    harness::{capability::Capability, run::HostConfiguration},
};

let mut host: HostConfiguration = local_run_policy;
let loopback = "127.0.0.1";
match &mut host.limits.allowed_hosts {
    Some(hosts) => hosts.retain(|name| name == loopback),
    None => host.limits.allowed_hosts = Some([loopback.to_owned()].into()),
}
host.limits.private_network_access.get_or_insert(PrivateNetworkAccess::AllowLocal);
let bindings = bindings
    .with_input(mcp.id().clone(), mcp_input)
    .with_codeact_runtime(runtime)
    .with_host_configuration(host);
```

- **MCP:** Only blocks without `audience` or with a valid audience including `assistant` reach the model. User-only, empty, and malformed audiences are dropped. Protocol `_meta` stays out of model content; `structuredContent` remains application data.
- **CodeAct:** `run_code` executes supplied source. For `run_program`, use `{"alias":"review","path":"report.py"}`. The alias selects only the UTF-8 program source. Nested calls select their own mounts and require their own grants. Permit inline callbacks explicitly with `CodeActToolPolicy::Inline`.
- **Web and connectors:** Bind `WebProvider` for search or retrieval. Bind `ConnectorProvider` and `ConnectorHost` to a pinned account and catalog. Verify webhook envelopes and deduplicate events before delivery.

::: warning Direct network access
`with_host_configuration` replaces the entire host configuration. Do not overwrite existing host restrictions, budgets, grants, or required checks with `HostConfiguration::default()`.

Direct connections default to `PrivateNetworkAccess::Deny`. `AllowLocal` applies to the entire run, not just one MCP server. The example preserves an explicit `Deny` and keeps loopback blocked if the original allowlist excluded it. Cloud metadata addresses remain blocked. Recheck redirects and resolved addresses before connecting.
:::

Next: [delegate a scoped task](./subagents).
