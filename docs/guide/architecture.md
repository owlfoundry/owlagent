---
title: OwlAgent architecture
description: Follow the seven-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

OwlAgent's architecture separates process-local agent execution from the embedding host's policy and persistence. The workspace defines the crate boundaries; the current code implements shared primitives and compiling scaffolds.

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

- The harness owns agent composition, the run loop, and steering. The host owns admission, credentials, durable storage, and application policy.
- The storage layer separates resumable state, immutable binary objects, and memory. The host supplies production persistence.
- The envd crate adapts EIP v1 for remote environments. The optional stream-protocol crate observes the harness and projects AG-UI events; the host chooses how to deliver them.

See the [accepted architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for the complete baseline.
