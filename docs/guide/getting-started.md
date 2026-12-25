---
title: Get started with OwlAgent
description: Run a first Rust Agent through the OwlAgent facade and verify the local Host integration without a provider account.
---

# Getting started

Run a text agent in a new Rust binary. The `testing` feature supplies an in-memory host and model. Once Cargo has fetched dependencies, the program needs no network, credentials, or database.

## Run the offline example

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with this program:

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

Run `cargo run`. Expect one line: `Hello from OwlAgent`. Change `custom_output` to change the reply. Changing the prompt alone keeps the scripted answer: this checks the run path, not model quality.

```mermaid The test host binds a local model; the agent returns typed text.
flowchart TD
    H[TestHost] --> B[Run bindings]
    B --> A[Agent::run]
    A --> O[String]
```

## Supply your own bindings

Keep `agent` and `prompt()`. Replace the fixture setup with your application's `RunIdentity`, an `Arc<dyn Model>` for an in-process model, and a current authority callback. Use a matching egress policy for network adapters.

```rust
use owlagent::{
    harness::run::{EgressPolicy, ModelBinding, RunBindings},
    model::CancellationToken,
};

let bindings = RunBindings::new(
    identity,
    ModelBinding::new(model, EgressPolicy::LocalOnly),
    authority,
    CancellationToken::new(),
);
```

`TestHost` grants fixture access. In production reject unauthorized operations in `authority`, and inspect `result.outcome.disposition()` before consuming optional output. A denied run may have no text to unwrap.

See [hosted_flow.rs](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs) for a complete host with no optional features. Next: [reuse an agent](./architecture) or [pick integrations](./features).
