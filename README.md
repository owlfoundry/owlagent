<!-- rumdl-disable MD033 MD041 -->
<p align="center"><img src="docs/public/favicon.svg" width="56" height="56" alt=""></p>
<h1 align="center">OwlAgent</h1>

<p align="center">An embeddable Rust SDK for model calls, tools, and resumable agent runs. Your app owns permissions and durable state.</p>

<p align="center">
  <a href="https://github.com/owlfoundry/owlagent/actions/workflows/ci.yml"><img src="https://github.com/owlfoundry/owlagent/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://owlagent-docs.owlfoundry.org/"><img src="https://img.shields.io/badge/docs-owlagent--docs.owlfoundry.org-0f766e" alt="Documentation"></a>
  <a href="https://github.com/owlfoundry/owlagent"><img src="https://img.shields.io/badge/source-Git-0f766e" alt="Source: Git"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-BSD--3--Clause-0f766e" alt="BSD 3-Clause"></a>
</p>

<p align="center"><a href="https://owlagent-docs.owlfoundry.org/zh/">简体中文文档</a></p>
<!-- rumdl-enable MD033 MD041 -->

## Quickstart

Run a deterministic agent without a provider account. Use stable Rust and add the Git dependency with the `testing` feature:

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with:

```rust
use owlagent::{
    core::{Content, InputId, InputKey, InputSource},
    harness::{
        Agent, HarnessBuilder, RunInput, composition::ModelCostPolicy,
        testing::TestHost,
    },
    model::testing::TestModel,
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let agent: Agent<(), String> = HarnessBuilder::new("hello")
        .cost_policy(ModelCostPolicy::Disabled)
        .text_output()
        .build()
        .unwrap();

    let model = TestModel::new()
        .custom_output("Hello from OwlAgent".into());
    let (bindings, _) = TestHost::new(Arc::new(model)).bindings();
    let result = agent
        .run((), prompt(), bindings, Default::default())
        .await
        .unwrap();
    println!("{}", result.output.unwrap());
}

fn prompt() -> RunInput {
    RunInput {
        key: InputKey {
            source: InputSource::new("cli"),
            input_id: InputId::new("greeting"),
        },
        content: vec![Content::Text("Say hello".into())],
    }
}
```

Run `cargo run`. The program prints `Hello from OwlAgent`. `TestModel` supplies the response; the harness still prepares the input and runs the agent. [Replace the test host](https://owlagent-docs.owlfoundry.org/guide/getting-started) with your model, identity, and authorization callback.

## Why OwlAgent

- **Reuse a definition across requests.** Build one typed `Agent`, then bind a principal, model, and scoped tools for each run. Choose OpenAI, Anthropic, Google, or your own model.
- **Keep recovery in your application.** Commit checkpoints in your storage transaction. Reconcile an interrupted tool call against its original owner before retrying work.
- **Choose where work runs.** Address local files or remote environments by alias. Grant a browser session independently of a file mount.
- **Serve a separate view for each audience.** Filter AG-UI events and restore a display from its journal without calling the model again.

```mermaid
flowchart LR
    H[Host authority] -->|Scoped bindings| R[Harness execution]
    R -->|Checkpoint candidate| H
    R -->|Observations| V[Optional AG-UI display]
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

[Generate Cargo.toml](https://owlagent-docs.owlfoundry.org/#features) or see the [complete feature table](crates/owlagent/README.md#optional-features). `prices-refresh` adds explicit HTTP refresh and includes `prices`.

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

## Design references

- [Pydantic AI 2](https://ai.pydantic.dev/) informs agent composition, capabilities, toolsets, structured output, and deferred tools. OwlAgent exposes Rust interfaces and has no Python runtime dependency.
- [`a13n-harness`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-harness) informs host bindings, middleware, run lifecycle, snapshots, and strict Immediate Steering.
- [`a13n-stream-protocol`](https://github.com/converge-ai-labs/agent-foundation/tree/main/spec/a13n-stream-protocol) informs downstream [AG-UI 1.0](https://docs.ag-ui.com/spec/1.0) observation and display projection.
- [`a13n-envd`](https://github.com/converge-ai-labs/agent-foundation/tree/main/proto/a13n-envd/eip/v1) defines EIP v1. OwlAgent is a client of the existing daemon.
- [OwlSpace](https://github.com/owlfoundry/owlspace) coordinates work across hosts; OwlAgent runs agents inside a host. OwlSpace Hosted Flow is a first-class embedding use case.

## Development

```bash
make install
make rust-check rust-test
make docs-install docs-check
make docs-dev
make check
```

See [Contributing](CONTRIBUTING.md) for prerequisites and local validation, and [Development](DEVELOPMENT.md) for engineering rules. OwlAgent is licensed under the [BSD 3-Clause License](LICENSE).
