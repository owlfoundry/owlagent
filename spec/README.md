# OwlAgent specification

OwlAgent embeds one process-local `RunDriver` in a Rust Host that authorizes work and publishes continuations. The `owlagent` facade exposes the composition and integration types defined by the owning crates.

## Chapter catalog

| Chapter                                                                                      | Owning contract                                                                         |
| -------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| [00. Architecture and crate boundaries](00-architecture-and-crate-boundaries.md)             | Crate graph, features, identities and authority                                         |
| [01. Messages, content, and history](01-messages-content-and-history.md)                     | Provenance, content, call identity and valid frontiers                                  |
| [02. SDK composition and capabilities](02-sdk-composition-and-capabilities.md)               | Typed SDK, definitions, capabilities and Run bindings                                   |
| [03. Run driver, steering, and recovery](03-run-driver-steering-and-recovery.md)             | Admission, attempts, interruption and termination                                       |
| [04. Models, providers, and output](04-models-providers-and-output.md)                       | Projection, provider dispatch, realtime and output validation                           |
| [05. Tools, permissions, and deferred work](05-tools-permissions-and-deferred.md)            | Prepared tools, review, approval and deferred results                                   |
| [06. Execution ownership and effect recovery](06-execution-ownership-and-effect-recovery.md) | Effect intent, retained work, barriers and reconciliation                               |
| [07. Checkpoints, context, and compaction](07-checkpoints-context-and-compaction.md)         | Producer cuts, publication, private blobs and history replacement                       |
| [08. Delegation and external ACP](08-delegation-and-external-acp.md)                         | Inline children, async operators and ACP v1 sessions                                    |
| [09. Environments and operations](09-environments-and-operations.md)                         | Mount routing, readiness, target approval and operations                                |
| [10. Execution providers and EIP client](10-execution-providers-and-eip-client.md)           | Fixed targets, EIP v1, Session recovery and Device tunnels                              |
| [11. Multi-browser and live desktop](11-multi-browser-and-live-desktop.md)                   | Browser bindings, references, human control and live desktop                            |
| [12. Memory, objects, and media](12-memory-objects-and-media.md)                             | File and record memory, Agent objects and media projection                              |
| [13. MCP, CodeAct, and connectors](13-mcp-codeact-and-connectors.md)                         | MCP trust, bounded programs and external services                                       |
| [14. Usage, pricing, and observability](14-usage-pricing-and-observability.md)               | Public stream, model admission, `RequestBudget`, usage reporting, pricing and telemetry |
| [15. AG-UI stream protocol and display](15-ag-ui-stream-protocol-and-display.md)             | AG-UI 1.0 projection, extension registry and display continuation                       |

## Reading paths

- **Build an Agent.** Start with [composition](02-sdk-composition-and-capabilities.md),
  [messages](01-messages-content-and-history.md) and [tools](05-tools-permissions-and-deferred.md).
  Add [delegation](08-delegation-and-external-acp.md) for child Agents.
- **Embed a Host.** Follow [authority](00-architecture-and-crate-boundaries.md),
  [steering](03-run-driver-steering-and-recovery.md),
  [effect recovery](06-execution-ownership-and-effect-recovery.md),
  [publication](07-checkpoints-context-and-compaction.md) and the
  [public stream and usage reporter](14-usage-pricing-and-observability.md).
- **Implement a Model.** Read [providers and output](04-models-providers-and-output.md) with
  [generation admission and accounting](14-usage-pricing-and-observability.md).
- **Integrate tools and data.** Connect [prepared targets](05-tools-permissions-and-deferred.md) to
  [memory, objects and media](12-memory-objects-and-media.md) or
  [MCP, CodeAct and connectors](13-mcp-codeact-and-connectors.md).
  Compare object lifetime with [private state retention](07-checkpoints-context-and-compaction.md).
- **Bind execution resources.** Read [mounts](09-environments-and-operations.md),
  [providers and EIP](10-execution-providers-and-eip-client.md) and
  [browsers and live desktop](11-multi-browser-and-live-desktop.md).
- **Restore a display.** Use [display continuation](15-ag-ui-stream-protocol-and-display.md)
  for observations and [checkpoint cuts](07-checkpoints-context-and-compaction.md) for execution.

## Specification conventions

Upstream protocols own their wire contracts. Each chapter closes with conformance vectors for
observable behavior.
