---
title: OwlAgent architecture
description: See how the typed agent SDK and production execution harness fit inside a Rust host, who commits checkpoints, and how the eight crates depend on each other.
---

# Architecture

## Layered architecture and host ecosystem

OwlAgent embeds a **typed agent SDK** and a **production execution harness** in your Rust process. The host can be a service, a CLI or TUI agent, a desktop assistant, or a multi-agent workspace using OwlSpace Hosted Flow. It owns identity, permissions, durable storage, and the UI.

```mermaid The host grants access for each run and commits the checkpoint it accepts.
flowchart TD
    host[Host application commits] -->|Scoped bindings| owl
    subgraph owl[OwlAgent · in process]
        sdk[Typed Agent SDK] --> run[Production Execution Harness]
    end
    owl -->|Checkpoint candidate| host
    run --> external[Models and runtimes]
    run -.-> view[Optional AG-UI 1.0 display]
```

1. **Define behavior.** Use the SDK to compose `Agent<D, O>` from capabilities and toolsets. The type parameters describe the dependencies you supply and the validated output you receive.
2. **Run with scoped access.** The harness calls the bound model and dispatches tools to authorized mounts, sandboxes, or browsers. It sends a checkpoint candidate to the host, which [commits it in a storage transaction](./host-runs).

For a live UI, enable `stream-protocol`. The host filters AG-UI 1.0 events for each audience. [`DisplayFold`](./stream-and-display) can restore the view without restarting the run.

## Freeze behavior, bind per run

Reuse the provider `model` from [Getting started](./getting-started). `agent.run(input)` returns a `RunBuilder`. Call `.embedded(...)` for one local run or `.host(bindings)` to apply application policy.

```rust
use owlagent::{Agent, EmbeddedHost};

let agent = Agent::builder("repeat").build()?;
let binding = model.into_binding();
for input in ["Say hello", "Say goodbye"] {
    let host = EmbeddedHost::new(binding.clone());
    let result = agent.run(input).embedded(host).await?;
    println!("{}", result.into_output()?);
}
```

Each embedded run starts with a fresh identity and history. An application Host can supply its own bindings and use [`agent.resume(request).host(bindings)`](./host-runs) to continue from committed history. Text output and disabled pricing are the defaults; opt in to pricing with `.pricing(...)`.

## Crate dependencies

The two layers share code: `owlagent-harness` implements both `Agent` composition and execution. Each arrow below points to a dependency. Dashed edges require features. Labels omit the `owlagent-` prefix except for the facade.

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
| `owlagent-prices`          | Offline estimates, host tariffs, and optional `PriceCache` refresh.                  |

Next: [check the feature graph](./features).

## Acknowledgements and references

- [Pydantic AI 2](https://ai.pydantic.dev/) inspired the design of typed agents, toolsets, and structured output.
- [`a13n-harness`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-harness) informed run bindings, checkpoints, and strict Immediate Steering.
- [`a13n-stream-protocol`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-stream-protocol) informed the design of resumable views over [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) events.
- [`a13n-envd` EIP v1](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) defines the protocol used by the remote environment client.
- [OwlSpace](https://github.com/owlfoundry/owlspace) Hosted Flow helped shape the boundary between workspace coordination and agent execution.
