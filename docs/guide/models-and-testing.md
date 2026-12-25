---
title: Configure models, OAuth, and deterministic tests
description: Bind model profiles and credentials, choose a test fixture, and replay provider cassettes locally.
---

# Models and testing

**Features:** Base for incremental models; `oauth` for OAuth credentials; `realtime` for duplex sessions; `testing` for fixtures. A Host selects a route and binds it through `ModelBinding`; `ModelProfile` describes the serving model's capabilities and limits.

## Bind the route

1. Choose the provider adapter: OpenAI Responses or Chat Completions, Anthropic Messages, or Google GenerateContent. Bind route settings and credentials for that provider and deployment. Supply a `ProviderCatalog` or resolver when the definition can choose among compatible authorized routes.
2. For OAuth, bind `OAuthAuthSource` with a `RotationOwner` and account-specific `OAuthTarget`s. The Host owns credential leases and atomic rotation. Keep tokens out of public history, telemetry and portable checkpoints.
3. For an in-process Model, set its profile to support `Transport::InMemory`; use `model::establish` inside `Model::stream` and produce a `DispatchStream`. The `hosted_flow` fixture demonstrates the complete boundary with all optional features disabled.

The prepared request can narrow capabilities, project tools and media, or omit incompatible provider replay. Track the selected and served model separately in [usage records](./usage-and-pricing). Check explicit terminal or suspension evidence when handling interrupted streams.

## Choose the test boundary

Use `ScriptedModel` and `TestHost` for deterministic Host paths. Inspect `ScriptedModel::received()` for actual prepared requests and use the Host's checkpoint evidence for canonical history. Use the repository's Provider Cassette Replay integration target to test provider framing and adapters with the recorded corpus:

```bash
cargo test --locked -p owlagent-model --test cassette --features realtime
```

Replay runs locally. Recording is a separate operation that requires explicit `OWLAGENT_RECORD_CASSETTES=1`, a selected case, credentials and an output destination. Keep recording out of CI and ordinary test runs.
