# OwlAgent

OwlAgent is an embeddable Rust agent SDK and harness. It gives a Rust host a process-local home for model calls, tools, agent runs, and continuation state. The host owns application policy, durable storage, and any network surface it exposes.

The workspace implements core types, state and object storage, model adapters for OpenAI, Anthropic and Google, and a process-local harness for composition, runs, checkpoints, compaction, tools, deferred work and Immediate Steering. Multi-mount execution supports Direct Local and optional Envd, Docker and E2B sources.

Enable `browser` for Host-scoped CDP tools; combine it with `envd-client` to use an authorized Envd CDP tunnel. The `realtime` feature adds duplex model sessions and Live Desktop. With `stream-protocol` enabled as well, Hosts can project desktop overlays as AG-UI `CUSTOM` events. The general AG-UI 1.0 observer and display projection, Agent memory stores and subagent orchestration remain reserved. See the [architecture specification](spec/00-architecture-and-crate-boundaries.md) for the full contracts.

Enable `mcp` for Host-bound MCP 2026-07-28 tools, elicitation, tasks, and Skills. The `full` feature includes it. HTTP is available on all supported targets; the built-in stdio transport uses Unix process groups. Web and connector provider interfaces are available without extra features. See [MCP, CodeAct, and connectors](spec/13-mcp-codeact-and-connectors.md).

Enable `prices` for a bundled pricing catalog, or `prices-refresh` for Host-scheduled updates. Both are separate from `full`.

Read the [English guide](https://owlagent-docs.owlfoundry.org/) or the [Simplified Chinese guide](https://owlagent-docs.owlfoundry.org/zh/).

## Crates

An arrow points from a crate to a dependency. Dashed arrows represent optional dependencies.

```mermaid
flowchart TD
    facade[owlagent] --> core[owlagent-core]
    facade --> model[owlagent-model]
    facade --> storage[owlagent-storage]
    facade --> harness[owlagent-harness]
    facade -.-> stream[owlagent-stream-protocol]
    facade -.-> envd[owlagent-envd-client]
    facade -.-> prices[owlagent-prices]
    prices --> core
    model --> core
    storage --> core
    envd --> core
    harness --> core
    harness --> model
    harness --> storage
    harness -.-> envd
    stream --> core
    stream --> harness
```

| Crate                                                          | Owns                                                                                                                                                          |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`owlagent-core`](crates/owlagent-core/)                       | Shared identifiers, messages, usage, valuation, and error categories                                                                                          |
| [`owlagent-prices`](crates/owlagent-prices/)                   | Bundled model pricing catalog and optional live refresh                                                                                                       |
| [`owlagent-model`](crates/owlagent-model/)                     | Model interfaces, profiles, provider adapters, and provider recovery                                                                                          |
| [`owlagent-storage`](crates/owlagent-storage/)                 | State, immutable objects, and memory boundaries                                                                                                               |
| [`owlagent-envd-client`](crates/owlagent-envd-client/)         | Client boundary for the Environment Interface Protocol (EIP) v1                                                                                               |
| [`owlagent-harness`](crates/owlagent-harness/)                 | Agent composition, run lifecycle, tools, steering, and multi-mount environments                                                                               |
| [`owlagent-stream-protocol`](crates/owlagent-stream-protocol/) | Desktop overlay projection and reserved AG-UI 1.0 observer and display boundaries                                                                             |
| [`owlagent`](crates/owlagent/)                                 | SDK facade with optional `oauth`, `realtime`, `testing`, `envd-client`, `stream-protocol`, `browser`, `docker`, `e2b`, `prices`, `prices-refresh`, and `full` |

## Design references

- [Pydantic AI 2](https://ai.pydantic.dev/) informs agent composition, capabilities, toolsets, structured output, and deferred tools. OwlAgent exposes Rust interfaces and has no Python runtime dependency.
- [`a13n-harness`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-harness) informs host bindings, middleware, run lifecycle, snapshots, and strict Immediate Steering.
- [`a13n-stream-protocol`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-stream-protocol) informs downstream [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) observation and display projection.
- [`a13n-envd`](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) defines EIP v1. OwlAgent is a client of the existing daemon.
- [OwlSpace](https://github.com/owlfoundry/owlspace) coordinates work across hosts; OwlAgent runs agents inside a host. OwlSpace Hosted Flow is a first-class embedding use case.

## Development

```bash
make install
make rust-check rust-test
make docs-dev
make check
```

See [Contributing](CONTRIBUTING.md) for prerequisites and local validation, and [Development](DEVELOPMENT.md) for engineering rules. OwlAgent is licensed under the [BSD 3-Clause License](LICENSE).
