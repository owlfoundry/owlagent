# owlagent-model

Provider-neutral generation for OwlAgent. A `ModelProfile` describes the capabilities of one
bound serving route. `ProviderCatalog` resolves exact IDs and aliases within a scope and API
dialect. `prepare` creates an immutable route-bound request from canonical history, per-request
instructions, tool declarations, and output requirements.

`Model::stream` exposes a pull-based stream. Models use `establish` to validate bindings and obtain
Host admission before dispatch. `collect()` drains that same stream into a response candidate,
provider suspension, or interruption. The Host owns budget reservations and reconciliation; the
Run driver separately decides whether to accept a completed candidate.

Use `adapters::openai::OpenAiResponses` for OpenAI Responses over HTTP or WebSocket and
`OpenAiChatCompletions` for Chat Completions-compatible HTTP routes. For the official API, use
`from_env(model_id)` and convert the adapter with `into_binding()`. For a custom route, bind an
exact endpoint and Host credential source. `EndpointPolicy` applies the Host's destination and proxy rules;
`TransportLimits` bounds I/O. An explicit WebSocket request stays on WebSocket.
`ResponsesTransport::PreferWsAllowHttp` can switch transports before create only with a current
Host reuse authorization. The stream reports its actual transport and observed service tier.

`adapters::anthropic::AnthropicMessages` binds the Messages endpoint and a scoped `x-api-key`
or an account-bound Bearer credential. `adapters::google::GoogleGenerateContent` binds either Generative Language with
`x-goog-api-key`, or a named Vertex deployment with Host-supplied Bearer authorization. Prepare
with the adapter's bound profile: it records the exact API family, endpoint, account, and model.
The credential scope returned by the Host must match that account. Use `StaticApiKey::header`
with `.with_account(...)` for a named header and account. With the `oauth` feature, an eligible
Bearer rejection from Anthropic or Vertex can refresh and replay once under the same Host
admission, just like OpenAI.

For private reasoning replay, retain the accepted response's `StreamMetadata.origin` in
`ReplayRequirements.response_origins`. The adapter preserves eligible provider blocks and rejects
missing or changed required replay material. The Host authorizes media URLs for the selected
route; the adapters pass locators through without downloading them.

`ModelFallback` retries configured availability rejections on an explicitly selected route.
`SelfHealingModel` repairs at most one exact, effective wire incompatibility per request. Both
operate before exposing a stream and obtain fresh admission from a Host-reprojected binding.

## Duplex realtime

Enable `realtime` on `owlagent-model` or `owlagent`. Bind a `realtime::OpenAiRealtime` with a
profile that declares duplex support, an exact query-free WebSocket endpoint, and Host-scoped
authentication. The adapter adds the selected model to the credential target before connecting.
`connect` returns a `RealtimeSession` after the provider confirms manual response creation.

Poll the session for typed observations while a cloned `RealtimeHandle` sends inputs. Each response
requires `create_response` with a fresh Host response and contribution; inputs and tool results never
create responses by themselves. The Host executes prepared function calls. `send_result` distinguishes
provider confirmation from an unknown send; reconnect explicitly and reconcile before replacing it.
Use `interrupt` with the local response identity and an optional playback cursor, and await `close`
for unresolved sends and effects. Keep a handle or register `RealtimeConfig::on_close` to receive
this evidence when dropping the event consumer.

## Model fixtures and retained evidence

Enable the `testing` feature to use `testing::TestModel` for deterministic multi-turn responses,
`testing::FunctionModel` and `testing::ScriptedModel` for controlled event sources, and
`testing::StepBarrier` for pull and cancellation races. These Models use the same admission and
assembly path as provider adapters.

Private replay bytes belong to canonical response candidates and detached checkpoint material.
Public stream deltas redact them. The Host must treat serialized suspensions as private state and
use fresh writer-fence evidence when rebinding them.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
