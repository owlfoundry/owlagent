---
title: OwlAgent architecture
description: Follow the eight-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

Build the definition once and bind the context for each run. This example uses the model from [Getting started](./getting-started).

## Freeze behavior, bind per run

```rust
let agent = Agent::builder("repeat").build()?;
let binding = model.binding();
for input in ["Say hello", "Say goodbye"] {
    let result = agent.run(input).embedded(binding.clone()).await?;
    println!("{}", result.into_output()?);
}
```

Each embedded run starts with a fresh identity and history. An application Host can supply its own bindings and use [`run_from`](./host-runs) to continue from committed history. Text output and disabled pricing are the defaults; opt in to pricing with `.pricing(...)`.

## Crate dependencies

Each arrow points to a dependency. Dashed edges require features. Labels omit the `owlagent-` prefix except for the facade.

```mermaid The observer depends on the harness. A host can run without a display.
flowchart TD
    facade[owlagent] --> core[core]
    facade --> model[model]
    facade --> storage[storage]
    facade --> harness[harness]
    facade -.-> stream[stream-protocol]
    facade -.-> envd[envd-client]
    facade -.-> prices[prices]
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

Next: [check the feature graph](./features).
