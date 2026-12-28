<!-- rumdl-disable MD033 MD041 -->
<p align="center"><img src="docs/public/favicon.svg" width="56" height="56" alt=""></p>
<h1 align="center">OwlAgent</h1>

<p align="center">A typed agent SDK and production execution harness that run inside your Rust application. Your app controls permissions and commits checkpoints.</p>

<p align="center">
  <a href="https://github.com/owlfoundry/owlagent/actions/workflows/ci.yml"><img src="https://github.com/owlfoundry/owlagent/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://owlagent-docs.owlfoundry.org/"><img src="https://img.shields.io/badge/docs-owlagent--docs.owlfoundry.org-0f766e" alt="Documentation"></a>
  <a href="https://crates.io/crates/owlagent"><img src="https://img.shields.io/crates/v/owlagent?color=0f766e" alt="owlagent on crates.io"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-BSD--3--Clause-0f766e" alt="BSD 3-Clause"></a>
</p>

<p align="center"><a href="https://owlagent-docs.owlfoundry.org/zh/">简体中文文档</a></p>
<!-- rumdl-enable MD033 MD041 -->

## Quickstart

Run a deterministic agent without a provider account. Use stable Rust and add the `owlagent` crate with the `testing` feature:

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.3 --no-default-features --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with:

```rust
use owlagent::{
    Agent, EmbeddedHost, ModelBinding,
    model::{EgressPolicy, testing::TestModel},
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = TestModel::new()
        .custom_output("Hello from OwlAgent".into());
    let host = EmbeddedHost::new(ModelBinding::new(
        Arc::new(model), EgressPolicy::LocalOnly,
    ));

    let agent = Agent::builder("hello")
        .build()?;
    let reply = agent.run("Say hello")
        .embedded(host)
        .await?
        .into_output()?;
    println!("{reply}");
    Ok(())
}
```

Run `cargo run`. The program prints `Hello from OwlAgent`. `TestModel` supplies a fixed response. Keep the same agent and [connect a provider or bind your own host](https://owlagent-docs.owlfoundry.org/guide/getting-started).

## Why OwlAgent

- **Compose behavior with Capability 2.0.** Build one typed `Agent` with opt-in [Core Capabilities](https://owlagent-docs.owlfoundry.org/guide/capabilities), custom hooks, and tool layers. Bind a principal, model and scoped tools for each Run.
- **Keep recovery in your application.** Commit checkpoints in your storage transaction, use SHA-256 content-addressed state blobs locally, and bind a separate model for background compaction. `LocalToolExecutionRuntime` owns transferable tools across foreground release.
- **Choose where work runs.** Address local files or remote environments by alias. Envd reverse WebSockets apply outbound backpressure. Bind an authorized browser or desktop separately and use OpenAI Realtime or Gemini Live for duplex interaction.
- **Serve a separate view for each audience.** Filter AG-UI events and restore a display from sealed snapshot pages and its journal without calling the model again.

A Rust service, CLI or TUI agent, desktop assistant, or multi-agent workspace using OwlSpace Hosted Flow can embed both layers. The host supplies scoped bindings for each run and decides which checkpoint to commit.

```mermaid
flowchart TD
    host[Host applications: services, CLI/TUI, desktop, OwlSpace Hosted Flow] -->|Scoped bindings| owl
    subgraph owl[OwlAgent · in process]
        sdk[Typed Agent SDK] --> run[Production Execution Harness]
    end
    owl -->|Checkpoint candidate → host commit| host
    run --> models[Model providers]
    run --> env[Sandboxes and browsers]
    run -.-> view[Optional AG-UI 1.0 display]
```

Read the [architecture guide](https://owlagent-docs.owlfoundry.org/guide/architecture) or the [runtime contracts](spec/README.md).

## Choose features

| Scenario                                                | Facade features               |
| ------------------------------------------------------- | ----------------------------- |
| Host-bound model, tools, and checkpoint sink            | None                          |
| Local model fixtures                                    | `testing`                     |
| Browser over an Envd tunnel                             | `browser`, `envd-client`      |
| Duplex session with overlay events                      | `realtime`, `stream-protocol` |
| All runtime integrations with offline pricing and tests | `full`, `prices`, `testing`   |

[Generate Cargo.toml](https://owlagent-docs.owlfoundry.org/#features) or see the [complete feature table](crates/owlagent/README.md#optional-features). `prices` includes the offline `genai-prices` 0.4.1 catalog. Add `prices-refresh` to [refresh a shared `PriceCache`](https://owlagent-docs.owlfoundry.org/guide/usage-and-pricing) from the GitHub v3 feed. Successful checks stay fresh for one hour by default.

## Crates

| Crate                                                          | Owns                                                                                             |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| [`owlagent-core`](crates/owlagent-core/)                       | Shared identifiers, messages, usage, valuation, and error categories                             |
| [`owlagent-prices`](crates/owlagent-prices/)                   | Bundled model pricing catalog and optional live refresh                                          |
| [`owlagent-model`](crates/owlagent-model/)                     | Model interfaces, profiles, provider adapters, and provider recovery                             |
| [`owlagent-storage`](crates/owlagent-storage/)                 | State, immutable objects, and memory boundaries                                                  |
| [`owlagent-envd-client`](crates/owlagent-envd-client/)         | Client boundary for the Environment Interface Protocol (EIP) v1                                  |
| [`owlagent-harness`](crates/owlagent-harness/)                 | Agent composition, run lifecycle, tools, steering, and multi-mount environments                  |
| [`owlagent-stream-protocol`](crates/owlagent-stream-protocol/) | AG-UI 1.0 observation, resumable display folding, and optional desktop overlay or ACP projection |
| [`owlagent`](crates/owlagent/)                                 | SDK facade and feature forwarding; no optional features enabled by default                       |

## Acknowledgements and references

- [Pydantic AI 2](https://ai.pydantic.dev/) inspired the design of typed agents, toolsets, and structured output.
- [`a13n-harness`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-harness) informed run bindings, checkpoints, and strict Immediate Steering.
- [`a13n-stream-protocol`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-stream-protocol) informed the design of resumable views over [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) events.
- [`a13n-envd` EIP v1](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) defines the protocol used by the remote environment client.
- [OwlSpace](https://github.com/owlfoundry/owlspace) Hosted Flow helped shape the boundary between workspace coordination and agent execution.

## Development

```bash
make install
make rust-check rust-test
make docs-install docs-check
make docs-dev
make check
```

See [Contributing](CONTRIBUTING.md) for prerequisites and local validation, and [Development](DEVELOPMENT.md) for engineering rules. OwlAgent is licensed under the [BSD 3-Clause License](LICENSE).
