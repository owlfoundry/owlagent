---
title: Getting started with OwlAgent
description: Build and test the OwlAgent Rust workspace and see which runtime capabilities and facade features are implemented today.
---

# Getting started

OwlAgent is a Rust library workspace for embedding process-local agent execution into a host application.

## Build and test the workspace

From the root of the [source repository](https://github.com/owlfoundry/owlagent), run:

```sh
cargo check --workspace --all-features --locked
cargo test --workspace --no-default-features --locked
cargo test --workspace --all-features --locked
```

The checked-in Rust toolchain selects Rust with edition 2024 support. The `owlagent` facade exposes optional features for `oauth`, `realtime`, `testing`, `envd-client`, `stream-protocol`, `browser`, `docker`, and `e2b`. The `full` feature enables them all except `testing`.

## Run tools in an existing container or sandbox

Enable the `docker` or `e2b` feature and bind `DockerEnvironmentSource` or `E2bEnvironmentSource` from `owlagent::harness::environment` to a mount. The host supplies the full target ID, namespace, and expected generation. E2B targets must be running with `lifecycle.autoResume: false`. Target lifecycle stays with the host.

Supply an absolute POSIX shell executable and argument prefix for foreground Shell. For Files and Copy, supply the path to a trusted Python 3 executable inside the target. Keep the target stable throughout the authorization window: neither upstream command-start API can take an atomic generation check.

For EIP v1 execution, enable `envd-client` and bind `owlagent::harness::environment::envd::Envd` to a mount with Host-authorized Device access.

Enable `browser`, register `BrowserUseCapability`, and pass a Host-built `BrowserCatalog` through `RunBindings::with_browsers`. Add `envd-client` to bridge an authorized CDP tunnel with `EnvdSource`. The independent `realtime` feature enables Live Desktop; add `stream-protocol` to project overlays with `overlay_custom_event`.

## Enable OpenTelemetry

Enable the `otel` feature and register one `owlagent::harness::otel::OtelConfig` with `HarnessBuilder::otel`. Supply a Host tracer provider with `with_tracer_provider` and set `trace_level` to `Some(TraceLevel::Verbose)`, or supply a meter provider with `with_meter_provider` and set `metrics` to `Some(MetricsLevel::Standard)`. Both signals start off. Opt in to build-time environment settings with `read_env`; explicit selections take precedence.

Use non-blocking telemetry callbacks and a bounded batch span processor in production. The Host owns exporter configuration, flushing, and shutdown. Start with structural trace data; use `CapturePolicy` to allow specific safe sources and `RunBindings::with_otel_content_limit` to narrow capture for a Run. Pass the operator request's `otel_link` to `RunBindings::with_otel_link` to correlate an independently scheduled child run.

## What is implemented

- **`owlagent-core`**: typed thread, lineage, run, and call identifiers; canonical multimodal messages and history/frontier validation; usage accounting, context measurement, and catalog pricing.
- **`owlagent-storage`**: `StateBlobStore` for private continuation blobs, `ObjectStore` (`owlagent-object://obj_*`) for immutable object references, and in-memory/local-directory reference stores.
- **`owlagent-model`**: route-bound `ModelProfile` and `ProviderCatalog`, canonical `prepare` projection, pull-based `ModelStream`, OpenAI Responses (HTTP/WebSocket) and Chat Completions, Anthropic Messages, Google GenerateContent (GLA and Vertex), fallback and self-healing wrappers, optional `oauth` refresh/rotation, optional `realtime` duplex sessions, and `testing` fixtures.
- **`owlagent-envd-client`**: EIP v1 client over HTTP, WebSocket, and stdio with embedded schema validation and bounded transfer streams.
- **`owlagent-harness`**: `HarnessBuilder`, `Agent`, capability lifecycles, `RunDriver` and `HarnessRunStream`, usage recovery and reporting, `BoundarySink` checkpoints/restore/fork/withdrawal/compaction, tool registration/permissions/review/object references/deferred approvals and external execution/`ThreadOrdering`, strict Immediate Steering, and `testing` fixtures.
- **`owlagent-stream-protocol`**: AG-UI 1.0 types, public Harness observation, stream validation, and custom event fragmentation.

## Reserved boundaries

The following module boundaries compile and reserve their public placement for the next milestone:

- `owlagent-storage::memory` (`FileMemoryStore` and `RecordMemoryStore`)
- `owlagent-harness::subagents` (child runs and inline subagent snapshots)

Read [Architecture](architecture.md) to see how the eight crates divide ownership.
