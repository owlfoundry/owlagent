---
title: Configure models, OAuth, and deterministic tests
description: Bind model profiles and credentials, choose a test fixture, and replay provider cassettes locally.
---

# Models and testing

Check exactly what a model received before debugging a provider. Enable `testing` and reuse the text agent and `prompt()` from [Getting started](./getting-started). The host supplies an identity and an authorization callback; the following fixture needs no API key.

## Capture one prepared request

```rust
use owlagent::{
    harness::run::{EgressPolicy, ModelBinding, RunBindings},
    model::{CancellationToken, FinishReason, PartKind, PartValue, ProviderEvent,
            testing::{ScriptedModel, Step}},
};

let model = Arc::new(ScriptedModel::from_steps([vec![
    Step::Emit(ProviderEvent::PartStart { id: 0, kind: PartKind::Text }),
    Step::Emit(ProviderEvent::PartEnd {
        id: 0, value: Some(PartValue::Text("ready".into())),
    }),
    Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::Stop, safe_detail: None,
    }),
]]));
let bindings = RunBindings::new(
    identity, ModelBinding::new(model.clone(), EgressPolicy::LocalOnly),
    authority, CancellationToken::new(),
);
let result = agent.run((), prompt(), bindings, Default::default()).await.unwrap();
assert_eq!(result.output.as_deref(), Some("ready"));
assert_eq!(model.received().len(), 1);
```

`ScriptedModel::received()` returns prepared requests paired with `RequestInfo`. Inspect `history()` on the first tuple element to see what survived request projection. Compare that with canonical history in the host's checkpoint.

```mermaid A fixture checks the prepared request; cassettes check the provider wire format.
flowchart TD
    R[Prepared request] --> S[ScriptedModel]
    R --> A[Provider adapter]
    A --> C[Cassette replay]
```

## Test the provider boundary

With the base build, choose OpenAI Responses or Chat Completions, Anthropic Messages, or Google GenerateContent. Bind credentials and a matching `ModelProfile` and egress policy; use `oauth` for host-managed credential rotation. Replay the recorded corpus from the repository without live credentials:

```bash
cargo test --locked -p owlagent-model --test cassette --features realtime
```

For Gemini, inspect the `contents` array. Parallel calls receive one separate user group of `functionResponse` parts before ordinary user input. A missing or mismatched batch fails projection; don't merge follow-up text into that reply group.

A `ProviderFile` also needs a `ProviderFileAuthorizer` for the current route, file ID, and MIME type. Missing authorization denies disclosure, even on a retry. Next: [apply media rules](./memory-objects-media).
