---
title: OwlAgent architecture
description: Follow the eight-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

OwlAgent separates process-local agent execution from the embedding host's policy, credentials, and durable storage. Core types, state/object storage, provider adapters, the EIP v1 client, multi-mount execution (Direct Local and optional Envd, Docker and E2B), browser tools and Live Desktop are implemented. Agent memory stores, subagents and the general AG-UI observer and display remain reserved.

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
- **Storage (`owlagent-storage`)** separates `StateBlobStore` (private continuation state), `ObjectStore` (immutable objects and `owlagent-object://obj_*` references), portable `reference` stores, and the reserved `memory` boundary. The host supplies production persistence.
- **Remote environments (`owlagent-envd-client`)** implements the EIP v1 client over HTTP, WebSocket, and stdio. `owlagent-harness::environment` provides multi-mount routing, built-in Direct Local execution, optional native Docker and E2B providers for existing targets, and an optional `Envd` source that executes through authorized EIP v1 Sessions.
- **Harness (`owlagent-harness`)** owns agent composition, capability lifecycles, the run loop, usage recovery, `BoundarySink` checkpoints and compaction, tool permissions/review/deferred execution/`ThreadOrdering`, and strict Immediate Steering. The host owns admission, credentials, durable storage, and application policy. The `browser` feature binds a catalog of Host-scoped CDP runtimes; pair it with `envd` for the CDP tunnel bridge. `realtime` binds Live Desktop to a duplex model session and a separately authorized Environment.
- **Stream protocol (`owlagent-stream-protocol`)** projects `OverlaySnapshot` to the AG-UI `CUSTOM` event `owlagent.desktop.overlay` with `realtime`. The general AG-UI 1.0 observer and display projection remain reserved. This crate observes the harness downstream; the host delivers events.
- **Facade (`owlagent`)** re-exports the core crates and exposes optional features `oauth`, `realtime`, `testing`, `envd-client`, `stream-protocol`, `browser`, `docker`, and `e2b`. `full` enables these integrations except `testing`. Select `prices` for the offline catalog or `prices-refresh` for host-scheduled HTTPS updates separately.

See the [accepted architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for the complete baseline.

## Objects and media at runtime

Install `ObjectStoreCapability` and bind its owner to a scoped `ObjectStore`. Bind an `ObjectExport` resolver and reference publisher to keep each model-facing URI associated with its original catalog. The `asset_*` tools manage those associations through the bound store. Importing a file also requires an authorized Environment; the Harness reads the file through the pinned mount.

Use `RunBindings::with_media_projection` to set serving-model media limits. The Harness adapts a detached request and retains the original history. `with_file_media_understanding` adds a separately authorized and metered reader route. `MediaUrlCapability` uses a Host-supplied single-hop fetcher; `with_native_image_saver` uses a Host saver that can reconcile publication by the original generation and image occurrence.
