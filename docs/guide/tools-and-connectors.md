---
title: Tools, MCP, CodeAct, Web, and connectors
description: Expose local functions and external capabilities under separate Host authority and execution policies.
---

# Tools and connectors

Register `Tool::standalone` with a schema, decoder, async handler and result projection. The Harness authorizes the resolved target and drives the call; a Host can review, approve, deny or defer it. See [Host runs](./host-runs) for ownership and settlement.

## MCP and CodeAct

| Integration    | Feature and minimal binding                                                                                                                                                                                       | Verify                                                                                                                                                                   |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| MCP 2026-07-28 | Enable `mcp`, register `ContextualMcp`, and bind `McpRunInput` with a `McpHost`. Resolve an HTTP binding or supported stdio process, supply a `SchemaCompiler`, and grant each server tool by its bound identity. | Follow server discovery, catalog and tool-call evidence. Elicitation answers or a task cancellation acknowledgement do not settle the tool; observe its terminal result. |
| CodeAct        | Enable `codeact`, register `CodeActCapability`, and bind `CodeActRuntime` with `with_codeact_runtime`. Mark a specific local tool `CodeActToolPolicy::Inline` to permit the inline callback path.                 | Check the chosen runner, callback admissions, bounded outputs and session close. The Host's runtime enforces limits and supplies the interpreter if one is needed.       |

The `full_host` test sends MCP over an exact loopback route with proxies disabled and invokes `run_code` separately with a single authorized callback. An MCP Tool and a CodeAct callback have different admission paths.

## Bind Web and Connector providers

These are base interfaces. Implement `WebProvider` and use `WebAccess` for declared search and scrape operations. Check outbound hops and redirects under the Run's allowed-hosts, proxy and TLS policy. Project source-attributed results as untrusted data.

Use `Connector::new` with a `ConnectorProvider`, `ConnectorHost` and offline schema compiler. Pin the setup identity, account and approved catalog version across lookups. Before a tool dispatch recheck its grant; when ingesting a webhook, verify the original envelope and deduplicate its scoped event identity before delivery. The Host provides the actual transport and persistence.
