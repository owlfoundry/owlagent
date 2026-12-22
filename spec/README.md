# OwlAgent specification

OwlAgent is an embeddable Rust SDK and process-local agent harness. One `RunDriver` advances the
model and tool loop; trusted `Capability` composition supplies extensions. The Host selects what
may run, binds current authority, and publishes durable continuation. The Harness produces
portable state and observations without owning a database, application server, or envd daemon.

The [seven-crate graph](00-architecture-and-crate-boundaries.md) separates canonical types, model
integration, storage contracts, and the EIP client from Harness orchestration. The AG-UI adapter
observes the Harness downstream, and the facade exposes the selected components to embedders.

## Chapter catalog

| Chapter                                                                                      | Owning contract                                                                                          |
| -------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| [00. Architecture and crate boundaries](00-architecture-and-crate-boundaries.md)             | Crate dependencies, feature boundaries, identity domains, and Host/Harness authority                     |
| [01. Messages, content, and history](01-messages-content-and-history.md)                     | Canonical messages, provider provenance, call identity, and valid history frontiers                      |
| [02. SDK composition and capabilities](02-sdk-composition-and-capabilities.md)               | Agent definitions, the typed SDK, trusted Capability composition, and fresh Run bindings                 |
| [03. Run driver, steering, and recovery](03-run-driver-steering-and-recovery.md)             | Logical Run transitions, ModelAttempts, strict steering admission, and interruption                      |
| [04. Models, providers, and output](04-models-providers-and-output.md)                       | Model dispatch and streaming, provider adaptation, realtime sessions, and output validation              |
| [05. Tools, permissions, and deferred calls](05-tools-permissions-and-deferred.md)           | Prepared tool surfaces, policy and review, approval, deferred requests, and result admission             |
| [06. Execution ownership and effect recovery](06-execution-ownership-and-effect-recovery.md) | Effect intent, retained execution, barriers, cancellation, and reconciliation                            |
| [07. Checkpoints, context, and compaction](07-checkpoints-context-and-compaction.md)         | Producer cuts, Host publication, private continuation blobs, context projection, and history replacement |
| [08. Delegation and external ACP](08-delegation-and-external-acp.md)                         | Inline children, the Host async operator, and external ACP v1 sessions                                   |
| [09. Environments and operations](09-environments-and-operations.md)                         | Mount routing and readiness, target-bound approvals, and portable operation surfaces                     |
| [10. Execution providers and EIP client](10-execution-providers-and-eip-client.md)           | Fixed-target providers, EIP v1 compatibility and Session recovery, and the Device CDP tunnel             |
| [11. Multi-browser and live desktop](11-multi-browser-and-live-desktop.md)                   | Browser bindings, scoped references, human takeover, uploads, and native desktop collaboration           |
| [12. Memory, objects, and media](12-memory-objects-and-media.md)                             | File and record memory, Agent-facing object retention, and media acquisition and projection              |
| [13. MCP, CodeAct, and connectors](13-mcp-codeact-and-connectors.md)                         | MCP trust modes, bounded program execution, and external service integration                             |
| [14. Usage, pricing, and observability](14-usage-pricing-and-observability.md)               | Attributed usage, rate valuation, and bounded diagnostic telemetry                                       |
| [15. AG-UI stream protocol and display](15-ag-ui-stream-protocol-and-display.md)             | AG-UI 1.0 wire projection, event processing, `DisplayFold`, and `DisplayContinuation`                    |

## Reading paths

- **Build an Agent.** Start with [SDK composition](02-sdk-composition-and-capabilities.md), then
  read [messages](01-messages-content-and-history.md), [tool policies](05-tools-permissions-and-deferred.md),
  and [delegation](08-delegation-and-external-acp.md) for Agents that delegate.
- **Embed a Host or Hosted Flow.** Start with [authority and crate boundaries](00-architecture-and-crate-boundaries.md),
  then follow [steering](03-run-driver-steering-and-recovery.md), [effect recovery](06-execution-ownership-and-effect-recovery.md),
  [checkpoint selection](07-checkpoints-context-and-compaction.md), and [usage](14-usage-pricing-and-observability.md).
  Hosted Flow binds its own claim, business authorization, and settlement; those values remain
  outside the SDK's canonical state.
- **Implement Models, tools, or execution.** Read [models and output](04-models-providers-and-output.md),
  [prepared tools](05-tools-permissions-and-deferred.md), and [execution ownership](06-execution-ownership-and-effect-recovery.md).
  Add [MCP, CodeAct, and connectors](13-mcp-codeact-and-connectors.md) for mediated dispatch.
- **Integrate Environments, browsers, or EIP v1.** Read [mounts and operations](09-environments-and-operations.md),
  [execution providers](10-execution-providers-and-eip-client.md), and [browsers and live desktop](11-multi-browser-and-live-desktop.md).
- **Consume AG-UI 1.0 or restore display.** Start with [stream protocol and display](15-ag-ui-stream-protocol-and-display.md).
  Use [canonical history](01-messages-content-and-history.md) and [checkpoint cuts](07-checkpoints-context-and-compaction.md)
  to distinguish display continuation from execution continuation.

## Authority rules

- The Host owns identity and authorization policy, current bindings, durable publication,
  external credentials, and product delivery. Portable state and references do not restore authority.
- The Harness owns process-local preparation, execution, canonical history, and checkpoint
  candidates. A candidate is not a committed continuation; acceptance is not incorporation or completion.
- The execution provider owns native dispatch and outcome evidence. A lost response or local
  wait release is not evidence that a mutation failed or did not dispatch.
- `StateBlobStore` retains private continuation data. `ObjectStore` authorizes and retains
  Agent-facing objects independently. Display observations do not grant access to either store.

## Specification conventions

Write direct present-tense English without emoji. State observable contracts rather than private
Rust layouts or synchronization mechanisms. Give each invariant one owning chapter and link to it
from related chapters. Use Mermaid for topology and transitions, and conformance vectors for
observable behavior. Upstream protocols own their wire contracts. Keep proposals and progress
tracking in issues or pull requests.
