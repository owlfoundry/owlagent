# OwlAgent

OwlAgent is an embeddable Rust agent SDK and harness. It gives a Rust host a process-local home for model calls, tools, agent runs, and continuation state. The host owns application policy, durable storage, and any network surface it exposes.

The workspace implements the core types, state and object storage boundaries, model adapters (OpenAI, Anthropic, Google, optional OAuth and duplex realtime), the EIP v1 remote environment client, multi-mount environments (Direct Local and optional fixed-target Docker/E2B providers), and the process-local harness spine (composition, runs, checkpoints, compaction, tools, deferred approval/external execution, and Immediate Steering). Agent memory stores, subagents, and AG-UI 1.0 stream projection remain reserved module boundaries. See the [architecture specification](spec/00-architecture-and-crate-boundaries.md) for the complete runtime and interoperability contracts.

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

| Crate                                                          | Owns                                                                                                                   |
| -------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| [`owlagent-core`](crates/owlagent-core/)                       | Shared identifiers, messages, usage, valuation, and error categories                                                   |
| [`owlagent-model`](crates/owlagent-model/)                     | Model interfaces, profiles, provider adapters, and provider recovery                                                   |
| [`owlagent-storage`](crates/owlagent-storage/)                 | State, immutable objects, and memory boundaries                                                                        |
| [`owlagent-envd-client`](crates/owlagent-envd-client/)         | Client boundary for the Environment Interface Protocol (EIP) v1                                                        |
| [`owlagent-harness`](crates/owlagent-harness/)                 | Agent composition, run lifecycle, tools, steering, and multi-mount environments                                        |
| [`owlagent-stream-protocol`](crates/owlagent-stream-protocol/) | Process-local AG-UI 1.0 observation and display projection                                                             |
| [`owlagent`](crates/owlagent/)                                 | SDK facade with optional `oauth`, `realtime`, `testing`, `envd-client`, `stream-protocol`, `docker`, `e2b`, and `full` |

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
