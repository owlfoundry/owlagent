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
| `realtime`        | `owlagent-model/realtime` for duplex WebSocket realtime sessions                            |
| `testing`         | `owlagent-model/testing` and `owlagent-harness/testing` deterministic models and test hosts |
| `envd-client`     | `envd_client` (`owlagent-envd-client`) and `owlagent-harness/envd` for EIP v1 environments  |
| `stream-protocol` | `stream_protocol` (`owlagent-stream-protocol`) reserved AG-UI 1.0 projection boundary       |
| `docker`          | Fixed-target Docker execution through `harness::environment::docker`                        |
| `e2b`             | Fixed-target E2B execution through `harness::environment::e2b`                              |
| `full`            | All of the above except `testing`                                                           |

The environment module provides multi-mount routing, built-in Direct Local execution, and optional fixed-target Docker and E2B providers. Subagents, memory stores, and AG-UI 1.0 display projection remain reserved boundaries. See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
