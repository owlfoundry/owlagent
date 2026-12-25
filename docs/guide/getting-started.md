---
title: Get started with OwlAgent
description: Run a first Rust Agent through the OwlAgent facade and verify the local Host integration without a provider account.
---

# Getting started

An `Agent` describes behavior. A Host binds a model, authority, and a Run identity each time it starts the Agent. This example uses `testing` for an in-memory model and runs without a provider account.

## Run a minimal Host

Use the [workspace Rust toolchain](https://github.com/owlfoundry/owlagent/blob/main/rust-toolchain.toml) and add the facade and Tokio to a binary crate:

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features --features testing
cargo add tokio --features rt,macros
```

Save this as `src/main.rs`:

```rust
use std::sync::Arc;

use owlagent::{
    core::{Content, HistoryScope, InputId, InputKey, InputSource, LineageId, RunId, ThreadId},
    harness::{
        Agent, HarnessBuilder, RunInput,
        composition::ModelCostPolicy,
        run::{EgressPolicy, ModelBinding, RunBindings, RunDisposition, RunIdentity, RunOverrides},
    },
    model::{
        CancellationToken, FinishReason, PartKind, PartValue, ProviderEvent,
        testing::{ScriptedModel, Step},
    },
};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let agent: Agent<(), String> = HarnessBuilder::new("greeting")
        .cost_policy(ModelCostPolicy::Disabled)
        .text_output()
        .build()
        .unwrap();
    let model = ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 0,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0,
            value: Some(PartValue::Text("Hello from OwlAgent".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]]);
    let bindings = RunBindings::new(
        RunIdentity {
            history: HistoryScope {
                thread_id: ThreadId::new("example-thread"),
                lineage_id: LineageId::new("example-lineage"),
            },
            run_id: RunId::new("example-run"),
            principal: "example-user".into(),
        },
        ModelBinding::new(Arc::new(model), EgressPolicy::LocalOnly),
        Arc::new(|_, _| true),
        CancellationToken::new(),
    );
    let input = RunInput {
        key: InputKey {
            source: InputSource::new("example"),
            input_id: InputId::new("hello"),
        },
        content: vec![Content::Text("Say hello".into())],
    };
    let result = agent
        .run((), input, bindings, RunOverrides::default())
        .await
        .unwrap();
    assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    println!("{}", result.output.unwrap());
}
```

Run `cargo run`. The program prints `Hello from OwlAgent`. `RunBindings::new` supplies the identity, model, authority callback, and cancellation token; the permissive callback applies only to this fixture. A real Host evaluates current authority for the requested operation. `Agent::run` returns the terminal result; use `Agent::stream` to consume intermediate observations.

## Verify the embedding boundaries

Run these from an OwlAgent repository checkout:

```bash
cargo test --locked -p owlagent --no-default-features --test hosted_flow
cargo test --locked -p owlagent --no-default-features --features full,prices,testing --test full_host
```

- `hosted_flow` builds with no optional features. Its Host binds a local tool, exact valuation, and a committed checkpoint with private replay bytes.
- `full_host` exercises Local execution, object and memory bindings, Inline delegation, pricing, OpenTelemetry, AG-UI display continuation, loopback MCP, and a Host-owned CodeAct callback. It needs no provider credentials or external services.

Choose [features](./features), then add [Host authority and checkpoint publication](./host-runs) for your application.
