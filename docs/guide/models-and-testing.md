---
title: Configure models, OAuth, and deterministic tests
description: Bind model profiles and credentials, choose a test fixture, and replay provider cassettes locally.
---

# Models and testing

Enable `testing` to inspect exactly what a scripted model receives. This example needs no API key.

## Capture one prepared request

```rust
use std::sync::Arc;
use owlagent::{
    Agent, ModelBinding, harness::run::EgressPolicy,
    model::{FinishReason, PartKind, PartValue, ProviderEvent,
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
let agent = Agent::builder("fixture").build()?;
let binding = ModelBinding::new(model.clone(), EgressPolicy::LocalOnly);
let result = agent.run("Say ready").embedded(binding).await?;
assert_eq!(result.into_output()?, "ready");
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
