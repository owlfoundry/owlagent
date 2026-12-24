# owlagent

The ergonomic facade for the OwlAgent SDK and process-local harness.

By default, `owlagent` re-exports the core workspace crates:

- `core` (`owlagent-core`): identifiers, canonical messages, history validation, usage, and pricing
- `storage` (`owlagent-storage`): continuation state blobs, immutable objects, and reference stores
- `model` (`owlagent-model`): provider-neutral model streaming, OpenAI, Anthropic, and Google adapters
- `harness` (`owlagent-harness`): agent composition, run driver, checkpoints, compaction, tools, and Immediate Steering

## Optional features

| Feature           | Enables                                                                                     |
| ----------------- | ------------------------------------------------------------------------------------------- |
| `oauth`           | `owlagent-model/oauth` for scoped Bearer refresh and token rotation                         |
| `realtime`        | Duplex model sessions and Live Desktop through `harness::realtime`                          |
| `testing`         | `owlagent-model/testing` and `owlagent-harness/testing` deterministic models and test hosts |
| `envd-client`     | `envd_client` and the EIP v1 execution source `harness::environment::envd::Envd`            |
| `stream-protocol` | `stream_protocol`, with desktop overlay projection when combined with `realtime`            |
| `browser`         | Host-scoped CDP tools; combine with `envd-client` for the Envd CDP tunnel bridge            |
| `docker`          | Fixed-target Docker execution through `harness::environment::docker`                        |
| `e2b`             | Fixed-target E2B execution through `harness::environment::e2b`                              |
| `full`            | All of the above except `testing`                                                           |

The environment module provides multi-mount routing, built-in Direct Local execution, and optional fixed-target Docker and E2B providers. Subagents, memory stores, and the general AG-UI 1.0 observer and display projection remain reserved. See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
