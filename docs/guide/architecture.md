---
title: OwlAgent architecture
description: Follow the eight-crate dependency graph and see how OwlAgent separates execution, storage, remote environments, and AG-UI observation.
---

# Architecture

Build a definition once and start two independent runs. The base harness owns execution. The host owns identities, grants, and the storage transaction. This example reuses `prompt()` and the `testing` imports from [Getting started](./getting-started).

## Freeze behavior, bind per run

```rust
let agent: Agent<(), String> = HarnessBuilder::new("repeat")
    .cost_policy(ModelCostPolicy::Disabled)
    .text_output()
    .build().unwrap();
let host = TestHost::new(Arc::new(TestModel::new()));
for _ in 0..2 {
    let (bindings, _) = host.bindings();
    let result = agent.run((), prompt(), bindings, Default::default()).await.unwrap();
    println!("{}", result.output.unwrap());
}
```

`build()` freezes the output contract and capabilities. `bindings()` allocates fresh thread, lineage, run, and cancellation identities. Expect `Test response 0` twice; neither call reads the other's history. To continue a committed run, use [run_from](./host-runs).

::: warning Definition error
Choose exactly one cost policy, even if it is `Disabled`. Omitting it or registering two policies fails at build time, before a model can run.
:::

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
