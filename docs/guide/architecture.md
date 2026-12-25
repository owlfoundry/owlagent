---
title: OwlAgent architecture
description: Follow the eight-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

OwlAgent runs an Agent inside a Rust Host. The Harness drives one Run; the Host chooses whose work is admitted, binds authorized resources, and commits durable state. A Thread is the Host-owned conversation lineage across Runs.

## Crate dependencies

Arrows point to dependencies. Dashed arrows are optional. The stream protocol depends on the Harness so display processing stays downstream of execution.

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

| Crate                      | Responsibility                                                                       |
| -------------------------- | ------------------------------------------------------------------------------------ |
| `owlagent`                 | Reexports and [feature selection](./features).                                       |
| `owlagent-core`            | Canonical messages and identities, usage evidence, valuation, and common errors.     |
| `owlagent-model`           | Request projection, model profiles, provider transports, and model recovery.         |
| `owlagent-storage`         | Interfaces and reference implementations for private blobs, objects, and memory.     |
| `owlagent-harness`         | Agent composition, Run driver, checkpoints, tools, and bound execution capabilities. |
| `owlagent-envd-client`     | EIP v1 sessions, operation evidence, and Device tunnels.                             |
| `owlagent-stream-protocol` | AG-UI 1.0 projection and detached display folding.                                   |
| `owlagent-prices`          | Optional catalog compiler, bundled prices, and explicit refresh.                     |

Start with [Host runs](./host-runs) for authority and persistence or [stream and display](./stream-and-display) for the public observation path. The [accepted specification](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) defines the complete architecture.
