---
title: OwlAgent architecture
description: Follow the eight-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

OwlAgent separates process-local agent execution from the embedding host's policy, credentials, and durable storage. Core types, state/object/memory storage, provider adapters, the EIP v1 client, multi-mount execution (Direct Local and optional Envd, Docker and E2B), browser tools and Live Desktop are implemented. The stream protocol converts public Harness observations to AG-UI 1.0.

## Crate dependencies

Arrows point from a crate to its dependencies. Dashed arrows indicate optional dependencies.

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

## Ownership boundaries

- **Core (`owlagent-core`)** owns executor-independent identifiers, canonical message/history and call-batch validation, usage accounting, context measurement, and exact decimal pricing.
- **Pricing catalogs (`owlagent-prices`)** compile a bundled snapshot or an explicitly refreshed feed into the same Core catalog. The host chooses which revision to pin to each built Agent.
- **Model (`owlagent-model`)** owns route-bound projection, pull-based generation streams, provider adapters (OpenAI Responses/Chat Completions, Anthropic Messages, Google GenerateContent), fallback/self-healing wrappers, and optional `oauth` and duplex `realtime` support.
- **Storage (`owlagent-storage`)** separates `StateBlobStore` (private continuation state), `ObjectStore` (immutable objects and `owlagent-object://obj_*` references), `FileMemoryStore` (versioned file trees), and `RecordMemoryStore` (searchable collections). The host supplies production persistence.
- **Remote environments (`owlagent-envd-client`)** implements the EIP v1 client over HTTP, WebSocket, and stdio. `owlagent-harness::environment` provides multi-mount routing, built-in Direct Local execution, optional native Docker and E2B providers for existing targets, and an optional `Envd` source that executes through authorized EIP v1 Sessions.
- **Harness (`owlagent-harness`)** owns agent composition, capability lifecycles, the run loop, usage recovery, `BoundarySink` checkpoints and compaction, tool permissions/review/deferred execution/`ThreadOrdering`, and strict Immediate Steering. The host owns admission, credentials, durable storage, and application policy. The `browser` feature binds a catalog of Host-scoped CDP runtimes; pair it with `envd` for the CDP tunnel bridge. `realtime` binds Live Desktop to a duplex model session and a separately authorized Environment.
- **Stream protocol (`owlagent-stream-protocol`)** converts a Harness Run and its inline child observations to AG-UI 1.0. The host delivers events and journals durable frames with their tool-call associations. On deferred restore, provide the original unanswered associations with `with_prior_calls` to deliver results under the IDs already shown to the audience.
- **Facade (`owlagent`)** re-exports the core crates and exposes optional features `oauth`, `realtime`, `testing`, `envd-client`, `stream-protocol`, `browser`, `docker`, `e2b`, and `mem0`. `full` enables these integrations except `testing`. Select `prices` for the offline catalog or `prices-refresh` for host-scheduled HTTPS updates separately.

See the [accepted architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for the complete baseline.

## Objects and media at runtime

Install `ObjectStoreCapability` and bind its owner to a scoped `ObjectStore`. Bind an `ObjectExport` resolver and reference publisher to keep each model-facing URI associated with its original catalog. The `asset_*` tools manage those associations through the bound store. Importing a file also requires an authorized Environment; the Harness reads the file through the pinned mount.

Use `RunBindings::with_media_projection` to set serving-model media limits. The Harness adapts a detached request and retains the original history. `with_file_media_understanding` adds a separately authorized and metered reader route. `MediaUrlCapability` uses a Host-supplied single-hop fetcher; `with_native_image_saver` uses a Host saver that can reconcile publication by the original generation and image occurrence.

## Agent memory at runtime

Install `FileMemoryCapability` or `RecordMemoryCapability` and bind its owner with `RunBindings::with_input`, passing `FileMemoryMounts` or `RecordMemoryMounts`. Each mount has a model-facing name, an authorized store instance, an access mode, and a `cursor_key` that identifies the visible scope. Keep the key stable across runs in the same conversation and change it if the visible scope changes.

File mounts can list `always_load` paths, and record mounts can opt into `recall`. The Harness includes bounded memory as untrusted context before the first model request for new ordinary input. File mutations check the conversation's observed versions alongside the target version. The optional `mem0` feature connects record mounts to Mem0 Platform or OSS. Its shared-namespace adapters expose search, list, and add; update and delete require a backend that can enforce the mount's scope.
