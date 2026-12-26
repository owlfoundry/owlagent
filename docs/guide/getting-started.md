---
title: Get started with OwlAgent
description: Run your first Rust agent with OwlAgent, OpenAI, and a local tool.
---

# Getting started

Call a model from Rust and give it a local function to use. `LocalHost` runs the same Agent loop in your application without requiring a separate Host service.

## Run your first agent

Install the base OwlAgent facade and Tokio, then set `OPENAI_API_KEY` in your environment:

```bash
cargo new hello-owl
cd hello-owl
cargo add --git https://github.com/owlfoundry/owlagent owlagent --no-default-features
cargo add tokio --features rt,macros
```

Replace `src/main.rs` with this program:

```rust
use owlagent::{Agent, OpenAiResponses};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let model = OpenAiResponses::from_env("gpt-4.1-mini")?;
    let agent = Agent::builder("hello")
        .tool_text0("ping", "Return the service status", || async { "pong" })
        .build()?;
    let result = agent
        .run("Call ping, then tell me what it returned.")
        .embedded(model.binding())
        .await?;
    println!("{}", result.into_output()?);
    Ok(())
}
```

Run `cargo run`. `from_env` selects the official HTTPS endpoint, and the adapter's `binding()` derives its model egress from the bound endpoint. `AnthropicMessages::from_env` uses `ANTHROPIC_API_KEY`; `GoogleGemini::from_env` uses `GEMINI_API_KEY`. For a test that never calls a provider, use the scripted model in [Models and testing](./models-and-testing).

`LocalHost` grants access to the definition's statically registered local tools and rejects private model connections. Rust tool closures run with the application's process privileges, so register code you trust.

For structured output, derive `Deserialize` and `JsonSchema` on your result type and call `.output_json::<T>()`. It validates the original JSON and omits a public view by default. Use `.output_json_with_view(...)` to select public fields or `.output_public_json::<T>()` to publish the entire serializable value.

## Supply your own host

Use `.host(bindings)` when you provide application authorization, remote tools, persistence, or recovery. The same Agent accepts plain text or `RunInput::keyed` for a stable input identity. Replace `.await` with `.stream()` to receive events incrementally.

`into_output()` extracts a completed business value. If the run fails, suspends, is cancelled, or completes without a value, `RunIncomplete::into_result()` recovers the terminal result, including usage and continuation evidence.

See [Host runs](./host-runs) and [Architecture](./architecture).
