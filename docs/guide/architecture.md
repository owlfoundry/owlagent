---
title: OwlAgent architecture
description: Follow the seven-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

OwlAgent separates process-local agent execution from the embedding host's policy, credentials, and durable storage. Core types, state/object storage, provider adapters, the EIP v1 client, multi-mount environments (Direct Local and optional Docker/E2B), and the harness spine are implemented; memory stores, subagents, and AG-UI projection remain reserved boundaries.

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
- **Model (`owlagent-model`)** owns route-bound projection, pull-based generation streams, provider adapters (OpenAI Responses/Chat Completions, Anthropic Messages, Google GenerateContent), fallback/self-healing wrappers, and optional `oauth` and duplex `realtime` support.
- **Storage (`owlagent-storage`)** separates `StateBlobStore` (private continuation state), `ObjectStore` (immutable objects and `owlagent-object://obj_*` references), portable `reference` stores, and the reserved `memory` boundary. The host supplies production persistence.
- **Remote environments (`owlagent-envd-client`)** implements the EIP v1 client over HTTP, WebSocket, and stdio. `owlagent-harness::environment` provides multi-mount routing, built-in Direct Local execution, optional native Docker and E2B providers for existing targets, and an optional `envd` re-export of the EIP client.
- **Harness (`owlagent-harness`)** owns agent composition, capability lifecycles, the run loop, usage recovery, `BoundarySink` checkpoints and compaction, tool permissions/review/deferred execution/`ThreadOrdering`, and strict Immediate Steering. The host owns admission, credentials, durable storage, and application policy. Subagent orchestration (`subagents`) remains reserved.
- **Stream protocol (`owlagent-stream-protocol`)** reserves the downstream AG-UI 1.0 observer and display projection boundary. The harness never depends on it, and the host chooses how to deliver events.
- **Facade (`owlagent`)** re-exports the core crates and exposes optional features `oauth`, `realtime`, `testing`, `envd-client`, `stream-protocol`, `docker`, and `e2b`. The `full` feature enables them all except `testing`.

See the [accepted architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for the complete baseline.
