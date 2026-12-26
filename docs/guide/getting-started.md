---
title: Get started with OwlAgent
description: Run a Rust agent offline with TestModel, switch to OpenAI, then bind tenant-specific authority with RunBindings.
---

# Getting started

Start with a fixed reply, then switch to a provider. Both examples use `EmbeddedHost` inside your Rust process.

## Run your first agent

Create a project with stable Rust. The `testing` feature supplies an offline model, so you can run this example without an API key:

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.2 --no-default-features --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with this program:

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

Run `cargo run`. It prints `Hello from OwlAgent`. `TestModel` returns fixed text. To inspect the requests a model receives, see [Models and testing](./models-and-testing).

## Connect a provider

In a fresh CLI project, install the base crate and Tokio without `testing`. Set `OPENAI_API_KEY` in your environment:

```bash
cargo add owlagent@0.2 --no-default-features
cargo add tokio --features rt,macros
```

```rust
use owlagent::{Agent, EmbeddedHost, OpenAiResponses};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = OpenAiResponses::from_env("gpt-5.4")?;
    let host = EmbeddedHost::new(model.into_binding());
    let agent = Agent::builder("hello").build()?;
    let prompt = std::env::args().nth(1).ok_or("pass a prompt")?;
    let reply = agent.run(prompt).embedded(host).await?.into_output()?;
    println!("{reply}");
    Ok(())
}
```

Save the program in `src/main.rs` and run `cargo run -- "Say hello"`. This sends a potentially billable request to the official OpenAI HTTPS endpoint. `into_binding()` derives the egress policy from that endpoint. Other adapters include `AnthropicMessages::from_env` (`ANTHROPIC_API_KEY`) and `GoogleGenerateContent::from_env` (`GEMINI_API_KEY`).

`EmbeddedHost` automatically grants only statically registered local tools and rejects private model connections. Tool closures run with your process privileges. Register only code you trust. See [typed tools and structured output](./tools-and-connectors).

## Supply your own host

A multi-tenant service can share one `Agent`. For each request, take the identity, model, and authorization callback from the authenticated tenant context and supply a cancellation token for that run:

```rust
use owlagent::{Agent, ModelBinding, RunBindings, CancellationToken};
use owlagent::harness::run::{RunAuthority, RunIdentity};
use std::sync::Arc;

async fn answer(
    agent: &Agent,
    prompt: &str,
    identity: RunIdentity,
    model: ModelBinding<'_>,
    authority: Arc<RunAuthority>,
    cancel: CancellationToken,
) -> Result<String, Box<dyn std::error::Error>> {
    let bindings = RunBindings::new(identity, model, authority, cancel);
    let result = agent.run(prompt).host(bindings).await?;
    Ok(result.into_output()?)
}
```

`into_output()` extracts a completed value. To handle suspension, cancellation, or failure, retain the full result in `IntoOutputError`. See [Host runs and recovery](./host-runs) and [Architecture](./architecture).
