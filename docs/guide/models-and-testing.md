---
title: Model bindings, OAuth and offline Rust tests
description: Bind OpenAI, Anthropic or Google, inspect prepared requests in deterministic tests and replay provider cassettes.
---

# Models and testing

A `ModelBinding` pairs a model implementation with the destinations it can reach. Pass a different binding to the same agent to move between an offline test and a provider.

## Bind a provider

For the official HTTPS APIs, set the key in the environment and select the binding for your model ID. Each tab defines a complete helper. Use `agent.run(prompt).embedded(bind(id)?).await?` in the [quickstart](./getting-started).

::: code-group

```rust [Responses]
use owlagent::{ModelBinding, OpenAiResponses, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // OPENAI_API_KEY
    Ok(OpenAiResponses::from_env(id)?.into_binding())
}
```

```rust [Chat]
use owlagent::{ModelBinding, OpenAiChatCompletions, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // OPENAI_API_KEY
    Ok(OpenAiChatCompletions::from_env(id)?.into_binding())
}
```

```rust [Anthropic]
use owlagent::{ModelBinding, AnthropicMessages, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // ANTHROPIC_API_KEY
    Ok(AnthropicMessages::from_env(id)?.into_binding())
}
```

```rust [Google]
use owlagent::{ModelBinding, GoogleGenerateContent, SafeFailure};

fn bind(id: &str) -> Result<ModelBinding<'static>, SafeFailure> {
    // GEMINI_API_KEY
    Ok(GoogleGenerateContent::from_env(id)?.into_binding())
}
```

:::

`from_env` selects the provider endpoint and loads credentials. `into_binding()` derives egress from the adapter's destinations. For an in-process implementation, call `ModelBinding::new(Arc::new(model), EgressPolicy::LocalOnly)`.

## Configure a route and credentials

`ModelProfile` describes a route (scope, API dialect, model ID and provider origin) and its capabilities. Match it to the actual deployment. `ModelProfile::new` combines a route and two sets of overrides. Check `function_tools` for tool calls and `native_json_schema` for schema output.

At the model projection layer, `RequestSettings` carries options such as `max_output_tokens`, `parallel_tools` and `tool_choice`. Match each setting to profile support. For a whole run, set `RunLimits.budget` to cap requests and tokens across generations.

Enable `oauth` to bind a rotating credential. Give the adapter an authorized endpoint, a profile for the same account and API family, and an `OAuthSource` for that target.

```rust
use owlagent::{ModelBinding, OpenAiResponses};
use owlagent::model::{
    ModelProfile,
    adapters::{EndpointPolicy, TransportLimits, openai::ResponsesOptions},
    oauth::{OAuthSource, OAuthTarget, RotationOwner},
};
use std::sync::Arc;

fn tenant_model(profile: ModelProfile, url: &str, policy: &EndpointPolicy,
                owner: Arc<RotationOwner>, target: OAuthTarget)
    -> Result<ModelBinding<'static>, Box<dyn std::error::Error>>
{
    let auth = OAuthSource::bind(owner, vec![target])?;
    let model = OpenAiResponses::bind(profile, url, ResponsesOptions::default(),
        policy, TransportLimits::default(), Arc::new(auth))?;
    Ok(model.into_binding())
}
```

Share a `RotationOwner` across all routes using one refresh token. Across processes, use `AtomicStore` to reserve refresh work durably. Keep account selection and credential storage in the host.

## Test the result offline

Enable `testing` with `cargo add --dev owlagent@0.3 --features testing` and Tokio's `rt,macros` features. Put this test in `tests/answer.rs` and run `cargo test --test answer`.

```rust
use owlagent::{Agent, ModelBinding, model::{EgressPolicy, testing::TestModel}};
use std::sync::Arc;

#[tokio::test]
async fn fixed_answer() {
    let model = TestModel::new().seed(7).custom_output("ready".into());
    let binding = ModelBinding::new(Arc::new(model), EgressPolicy::LocalOnly);
    let agent = Agent::builder("status").build().unwrap();
    let result = agent.run("Report status").embedded(binding).await.unwrap();
    assert_eq!(result.into_output().unwrap(), "ready");
}
```

Use `TestModel` for a known output or schema-generated arguments. Select specific tools with `call_tools(CallTools::Selected(...))`. Use `ScriptedModel` when the sequence of deltas, calls and finishes is part of the test.

If a tool schema produces `unsupported_schema_fixture`, supply explicit JSON arguments in a scripted `PartKind::FunctionCall` turn. This exercises the real argument validator with your chosen values.

## Capture one prepared request

Save this second test as `tests/request.rs`. The outer collection contains one turn per model request. Each inner vector emits the provider events for that turn.

```rust
use owlagent::{Agent, ModelBinding, model::{EgressPolicy, FinishReason, PartKind,
    PartValue, ProviderEvent, testing::{ScriptedModel, Step}}};
use std::sync::Arc;

#[tokio::test]
async fn inspect_request() {
    let model = Arc::new(ScriptedModel::from_steps([vec![
        Step::Emit(ProviderEvent::PartStart { id: 0, kind: PartKind::Text }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 0, value: Some(PartValue::Text("ready".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop, safe_detail: None,
        }),
    ]]));
    let binding = ModelBinding::new(model.clone(), EgressPolicy::LocalOnly);
    let agent = Agent::builder("fixture").build().unwrap();
    let result = agent.run("Say ready").embedded(binding).await.unwrap();
    assert_eq!(result.into_output().unwrap(), "ready");
    let sent = model.received();
    assert_eq!(sent.len(), 1);
    let (request, _info) = &sent[0];
    assert_eq!(request.history().messages.len(), 1);
    assert!(request.tools().is_empty());
}
```

`received()` pairs the prepared request with `RequestInfo`. Inspect `tools()` for advertised names and `history()` for projected messages. To test a tool exchange, script a function call followed by a second turn and check the tool reply in `sent[1].0.history()`.

## Test the provider boundary

A cassette is a recorded exchange at the provider transport boundary. In an OwlAgent checkout with cached Cargo dependencies, replay the corpus offline:

```bash
cargo test --locked --offline -p owlagent-model --test cassette --features realtime
```

Use this layer to check wire details such as Gemini's grouping of parallel `functionResponse` parts in a user message before later user input. For file-bearing requests, bind a `ProviderFileAuthorizer` for the route, file ID and MIME type. See [media projection](./memory-objects-media).
