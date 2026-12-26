---
title: Get started with the OwlAgent Rust SDK
description: Run a Rust agent offline, connect one of four provider APIs, and call your first typed tool.
---

# Getting started

Start with a fixed reply, switch to a live model, then let the model call Rust code. The same `Agent` runs inside your process in all three steps.

## Run your first agent

**60-second offline path.** Create a binary with stable Rust. Cargo downloads the dependencies on the first build; the example runs locally with no API key.

```bash
cargo new hello-owl
cd hello-owl
cargo add owlagent@0.2 --features testing
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with this program:

```rust
use owlagent::{Agent, EmbeddedHost, ModelBinding};
use owlagent::model::{EgressPolicy, testing::TestModel};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text = "Hello from OwlAgent";
    let model = TestModel::new()
        .custom_output(text.into());
    let binding = ModelBinding::new(
        Arc::new(model),
        EgressPolicy::LocalOnly,
    );
    let host = EmbeddedHost::new(binding);

    let agent = Agent::builder("hello")
        .build()?;
    let reply = agent.run("Say hello")
        .embedded(host).await?.into_output()?;
    println!("{reply}");
    Ok(())
}
```

Run `cargo run`. The terminal prints `Hello from OwlAgent`. `TestModel` supplies the fixed answer; `EmbeddedHost` assigns a fresh run identity. `into_output()` extracts the completed `String`.

## Connect a provider

Set the key for one provider in your shell and set `MODEL_ID` to a model available to that account. Replace `src/main.rs` with this CLI. Choose the API with the first argument:

| Argument    | API                     | Environment         |
| ----------- | ----------------------- | ------------------- |
| `responses` | OpenAI Responses        | `OPENAI_API_KEY`    |
| `chat`      | OpenAI Chat Completions | `OPENAI_API_KEY`    |
| `anthropic` | Anthropic Messages      | `ANTHROPIC_API_KEY` |
| `google`    | Google GenerateContent  | `GEMINI_API_KEY`    |

```rust
use owlagent::{AnthropicMessages, GoogleGenerateContent,
    OpenAiChatCompletions, OpenAiResponses};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let id = std::env::var("MODEL_ID")?;
    let model = match args.next().as_deref() {
        Some("responses") => OpenAiResponses::from_env(id)?.into_binding(),
        Some("chat") => OpenAiChatCompletions::from_env(id)?.into_binding(),
        Some("anthropic") => AnthropicMessages::from_env(id)?.into_binding(),
        Some("google") => GoogleGenerateContent::from_env(id)?.into_binding(),
        _ => return Err("choose responses, chat, anthropic or google".into()),
    };
    let prompt = args.next().ok_or("pass a prompt")?;
    let agent = owlagent::Agent::builder("hello").build()?;
    let result = agent.run(prompt).embedded(model).await?;
    println!("{}", result.into_output()?);
    Ok(())
}
```

Run `cargo run -- responses "Say hello"`, substituting your API choice. `from_env` reads credentials and `into_binding()` pairs the adapter with its outbound network policy. The live program uses the base crate; keep `testing` for offline fixtures.

`.embedded(model)` uses the default embedded host. To supply a price catalog or a cancellation token, pass `EmbeddedHost::new(model).with_cost_catalog(catalog)` or `EmbeddedHost::new(model).with_cancellation(cancel)` instead.

## Add your first tool

Choose a model that supports function calls. Run these commands, then replace the `let agent = ...;` line in the CLI with `let agent = calculator()?;` and append this function to the file.

```bash
cargo add serde --features derive
cargo add schemars@1
```

```rust
fn calculator() -> Result<owlagent::Agent, owlagent::BuildError> {
    #[derive(serde::Deserialize, serde::Serialize, schemars::JsonSchema)]
    struct Pair { left: i32, right: i32 }

    owlagent::Agent::builder("calculator")
        .tool(owlagent::Tool::from_fn("add", "Add two integers", |p: Pair| async move {
            eprintln!("add: {} + {}", p.left, p.right);
            (i64::from(p.left) + i64::from(p.right)).to_string()
        }))
        .build()
}
```

Run `cargo run -- responses "Call add with 19 and 23"`. Look for `add: 19 + 23` on stderr to verify the call. The SDK checks arguments against the schema derived from `Pair`, decodes them, then passes the tool result back to the model for its answer.

## Choose a path

- [Core concepts](./core-concepts) explains what to reuse and what to bind for each run.
- [Agents and outputs](./agents-and-outputs) turns a model answer into a Rust struct.
- Build a [local coding assistant](./app-cli-agent) or a [multi-tenant backend](./app-hosted-service).
