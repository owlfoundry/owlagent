# Models, providers, and output

`Model::stream` is the single incremental generation contract.
A Model translates one prepared request into ordered response parts, usage, and a final disposition.
The Harness accepts a response and evaluates its `OutputContract` inside the Run loop.
Provider completion, accepted generation, and a validated Agent result are three distinct boundaries.

## Public roles

| Role                   | Owns                                                                  | Lifetime                  |
| ---------------------- | --------------------------------------------------------------------- | ------------------------- |
| `Provider`             | Inert route definition, API family and supported construction options | Reusable configuration    |
| Official model catalog | Named model metadata, aliases and profile defaults                    | Versioned catalog data    |
| `ModelProfile`         | Capabilities and projection constraints for a serving route           | Effective Model selection |
| `RunModelResolver`     | Authorized resolution of a logical model ID                           | Current Run binding       |
| `Model`                | Incremental request execution and provider normalization              | Bound resource scope      |
| `RecoveryPolicy`       | Proposes exact compatibility repair or an authorized fallback route   | Reusable policy           |
| `OutputContract`       | Accepted value, representation and validation                         | Agent definition          |
| `RealtimeSession`      | Optional duplex conversation and media controls                       | Live connection scope     |

Inspecting a Provider or catalog entry is inert. Activation binds the authorized endpoint,
credentials and client. The creator closes an owned client; a borrowed client keeps its owner.

## Catalog and resolution

The official model catalog supplies explicit entries for supported provider families and model identifiers.
Entries distinguish API dialect, provider model ID, aliases, known profile limits, and supported modalities.
An alias resolves to one declared target in its catalog scope.
A display label or a substring of a model ID supplies no capability evidence.

The catalog separates each API dialect from deployment aliases. These first-party route families
use HTTP streaming by default. Features depend on the selected profile and account. Google
Generative Language (GLA) and Vertex AI share a family but have separate account bindings.

| API family                         | Transport         | Credential binding                 | Profile-dependent behavior                                             |
| ---------------------------------- | ----------------- | ---------------------------------- | ---------------------------------------------------------------------- |
| OpenAI Responses                   | HTTP or WebSocket | API key or Codex / ChatGPT OAuth   | Predecessors, native tools, schemas; Codex live via `realtime`         |
| OpenAI Chat Completions-compatible | HTTP streaming    | Host or Copilot / Grok via `oauth` | Function calls and structured output                                   |
| Anthropic Messages                 | HTTP streaming    | Scoped provider credentials        | Cache breakpoints, reasoning, redacted groups, tools and native output |
| Google GLA / Vertex AI             | HTTP streaming    | API or deployment credentials      | Multimodal parts, thought signatures and served service tiers          |

Anthropic Messages also supports tool-based output where the profile permits it. Other vendors
and internal gateways implement the public `Model` and `ModelProfile` contracts.
Catalog changes affect future selections. Captured routes, provider continuations and historical
usage keep their original identities. Hosts control account access and spend.
[Usage accounting](14-usage-pricing-and-observability.md) defines how the Host values observed work.

Resolution follows one precedence order:

1. Use an explicitly supplied concrete Model after checking applicable route constraints.
2. For a logical ID with a bound `RunModelResolver`, resolve it in the current authorized context.
3. Without a resolver, use the configured catalog and provider construction rules for that ID.
4. Reject an unknown, ambiguous, unsupported, or unauthorized selection before generation.

A resolver rejection or invalid return ends resolution without catalog fallback. A gateway is
an explicit route with its own destination and credential authority.

Record the requested ID, actual provider and Model, and effective profile. `FallbackPolicy` proposes
the next eligible Host-authorized route in driver order on availability failure or a subscription's
HTTP 401 Auth or 429 Quota refusal, with evidence before stream exposure that generation did not begin. Recheck tools,
output, origin, disclosure and spend on a fresh projection. Admission or authorization denial,
invalid input, cancellation and possible dispatch without conclusive evidence stop fallback.
Driver recovery retains the selected route unless the Host authorizes a new routing decision.

### Connection probes and model discovery

`probe_connection` and `discover_models` inspect one connection without creating a Model or
starting generation. Each operation has a ten-second total deadline, a 4 MiB response ceiling,
no redirects and a direct, address-checked connection. Custom base URLs include the API prefix.
OpenAI and compatible providers use Bearer authentication; Anthropic sends the same key in
`X-Api-Key` and Bearer authorization with its version header. Google uses `x-goog-api-key`.
These providers probe the model list. OpenRouter verifies the key at `/key`; its `/models`
list is public. A successful probe establishes neither entitlement nor remaining quota.

Discovery returns the first page in provider order as `DiscoveredModel` IDs and optional labels.
ChatGPT includes visible (`list`) slugs only. Copilot includes unique IDs advertising
`/chat/completions`. Both use the same selected account as inference. Discovery results carry
no inferred capabilities or prices and never constrain model selection.

## ModelProfile and request projection

Apply `ModelSettingsPatch` from the Agent, active capabilities in composition order and then
`RunOverrides`. Host limits and profile support bound the result. This includes reasoning,
thinking, parallel tool use, tool choice, maximum output tokens and `service_tier`. A profile
with explicit support can lower `ReasoningMode::Standard` or `Pro` to `reasoning.mode` on direct
OpenAI Responses. Codex never sends this field. Unsupported modes and reasoning efforts fail
before dispatch; disabling reasoning never means requesting minimal reasoning.

Codex retains header-aware tier routing. Direct OpenAI Responses, Chat Completions and Gemini
GenerateContent lower tiers from their own allowlists. Anthropic Messages lowers `standard` or
`fast` to `speed`. `ultrafast` is accepted only on direct OpenAI Responses. Other routes reject
an explicit `service_tier` before dispatch.

Function declarations carry strictness and deferred loading. A deferred function needs an active
`deferral` setting supported by the serving profile. A native tool also requires a Host grant for
its kind. The driver matches native calls to offered kinds, serving origin, call keys, provider
IDs and observed results before resolving effect evidence. Responses matches `web_search_preview`
to `web_search_call`;
Anthropic Messages matches `code_execution_20250522` to `code_execution`. These aliases apply
only to the declaring provider family. Anthropic search results require private replay, so use a
bound local search provider or reject a direct native search declaration before dispatch.
On fallback, rebuild the local functions, definition data, guidance and native declarations
from the serving route before projecting the same attempt.

Responses replays hosted `tool_search_call` and `tool_search_output` together and preserves
`mcp_list_tools` as a single provider item. Client-side search, computer control and MCP
approval exchanges require a separate protocol and are rejected before dispatch. Completed
image generation retains the provider item for replay and exposes the bounded decoded image
to the Host saver without resending it as a second output item.

Start with provider defaults and apply the explicit model profile. Endpoint restrictions and Host
constraints can only narrow the result: intersect supported sets, take the smallest applicable
limit and reject conflicts with required behavior before disclosure. Unknown support stays unknown
unless an authoritative declaration supplies it. Required features need affirmative support.

| Dimension                 | Preparation decision                                            |
| ------------------------- | --------------------------------------------------------------- |
| Context and output limits | Reserve output space and reject or compact oversized context    |
| Input media               | Select supported byte, URL or provider file representations     |
| Instructions and roles    | Place scoped instructions and preserve authorship               |
| Function tools            | Lower schemas, names, choices and parallel-call settings        |
| Native tools and search   | Offer supported provider features and preserve their ownership  |
| Output                    | Choose a permitted representation and schema dialect            |
| Reasoning                 | Apply thinking controls and origin-bound replay rules           |
| Stateful continuation     | Decide whether a predecessor, conversation or cache is reusable |
| Transport                 | Select supported HTTP, WebSocket or explicit live behavior      |

The Model receives a detached projection of [canonical messages](01-messages-content-and-history.md),
prepared tools, output requirements, effective settings, and request correlation.
The projection can adapt provider roles, wire IDs, schema syntax, and compatible replay groups.
It preserves causal order, required content, call pairing, and the meaning of validation.

`ProjectionOptions.provider_file_authorizer` is an optional, current Host check over the
selected route, file ID and MIME type. Check locator shape, compatible origin and supported MIME
before the callback; absence denies. Apply this to request parts, retained response content and
transient instructions, including route changes and continuation. Ordinary media URLs use HTTP(S)
without userinfo, fragments or credential-controlled provider storage hosts. Google lowers public
HTTPS separately from native file locators; allow `gs://` only on Vertex, not Generative Language.
The callback is process-local and is not part of a prepared request's value or digest.

An SDK HTTP or WebSocket model reports its actual `EndpointPolicy.private_network_access`;
wrappers report their widest built-in policy. The Harness rejects a transport wider than the
Run ceiling before model connection, including auxiliary and live routes. The cleartext loopback
gate is independent of address permission. A denied address grants no fallback or retry.

Preparation verifies explicit instruction roles against the effective profile. Unspecified roles,
including canonical instruction parts and `Prompted` guidance, use a declared `developer` role on
OpenAI when available and a declared `system` role otherwise. `Prompted` adds one required static
schema instruction. Within peers of the same authority and placement, transient instructions keep
composition order within `Static`, `AppendOnChange`, then `Dynamic`. Overlay provenance follows the
emitted order; canonical history and tool groups retain causal order. Google GLA and Vertex
project a batch of call-bound replies as a dedicated `user` content entry in call order.
Ordinary user, unbound retry, and continuation parts stay outside that entry, including
when they share a canonical request or follow in the next request.

`ToolDefinition` distinguishes a function declaration from a provider-native kind with options.
A function carries its description, input schema, strictness and deferral marker. `Required`
strictness needs affirmative profile support; `Auto` lets the supported adapter apply strict
validation, and `Off` disables it. Deferred functions need a deferral mode and cannot be forced
before activation. Native types are scoped to the selected provider's allowed kinds.

An adapter can remove schema annotations that carry no validation semantics.
If the provider enforces only a subset of constraints, local validation still enforces the full contract.
A representation that cannot express a required distinction fails before disclosure or dispatch.
Unsupported tool choice cannot silently disable ordinary tools or broaden output acceptance.

`RequestView` carries `InstructionBlock` values with their declared stability. Each attempt starts
from that baseline. `AttemptProjection` exposes the selected `ModelProfile` and a request-only
`ModelSettingsPatch`; output limits still intersect the Run ceiling and context reserve. Both
projections can redact checked user text and omit a complete message prefix while preserving
persistent instructions and call pairing. Fallback rebuilds from the baseline, not the failed
route's projection. The canonical history stays unchanged.

Request settings override permitted Model defaults. Explicit values remain distinct from absent values.
Protected account, authorization, endpoint, and routing fields stay under their owning binding.
Request-specific headers merge case-insensitively within the permitted set and never mutate shared defaults.

Anthropic Messages cache writes are opt-in, with independent tool, static-system and message TTLs.
An explicitly disabled request overrides route defaults. The configured profile caps explicit
breakpoints at four, selected from the last loaded tool, the static system tail, the latest message
tail and the previous user-side tail when at least 18 top-level blocks separate them. A message
tail skips blocks annotated `owlagent.cache_ephemeral = true`; if the latest user turn has no
stable block, use the preceding stable block. The Harness marks `RuntimeState` request-context
continuations ephemeral, including time, usage and working-state reminders. Stable context stays
eligible. Dynamic instructions do not anchor cache writes.
Selected TTLs
are nonincreasing in provider evaluation order. OpenAI cache retention is independent of the cache
key and requires support for the exact requested value. An explicit key takes precedence.
With `PromptCacheKeyPolicy::Auto`, an affirmatively supported route derives the key from thread
affinity when no key is supplied; `Disabled` disables derivation. Provider-specific cache fields do not cross
provider boundaries.

The Harness supplies content authorized for the selected route.
The model crate consumes resolved content; it has no authority to dereference private locators.
An auxiliary request receives its own projection, permitted capabilities, limits, and accounting correlation.

## Generation admission

The Host supplies the [generation gate](14-usage-pricing-and-observability.md#generation-admission)
through `RunBindings::with_generation_admission`. `RunConfiguration::requires_generation_admission()`
reports the effective requirement after combining model, Host and inherited policy.
Before each new generation, including repair and fallback, enforce local limits and call the
bound Host `GenerationAdmission`. The model crate consumes this contract independently of the Harness.
A refused, cancelled or failed check stops before dispatch. `RequestBudget` applies when supplied.

| Path                                        | `call_id`, check and budget | Attempt and route                       | Eligibility                                                 |
| ------------------------------------------- | --------------------------- | --------------------------------------- | ----------------------------------------------------------- |
| Primary, validation retry or model recovery | New                         | New attempt, selected route             | Driver authorizes a fresh decision                          |
| Fallback                                    | New                         | Same attempt, next authorized route     | Eligible establishment failure and fresh projection         |
| Exact repair, including item-count trimming | New                         | Same attempt and route                  | One effective change before stream exposure                 |
| Authentication replay                       | Reuse                       | Same attempt and route                  | Pre-generation rejection and eligible credential recovery   |
| Transport retry or handshake fallback       | Reuse                       | Same attempt and route                  | Proven pre-generation stop, replayable body, bounded policy |
| Provider continuation                       | Reuse original scope        | Same route; fresh attempt in a new Run  | Confirmed compatible continuation with exact predecessor    |
| Realtime `response.create`                  | New per response            | Bound route, no primary attempt         | Ready session and authorized input                          |
| Auxiliary generation                        | New                         | Separate operation and authorized route | Current attribution and limits                              |

Reuse preserves the original admission only while its authority remains valid. If generation
may have begun, resolve the original evidence before retrying. A lost response never authorizes
transparent regeneration. The [driver](03-run-driver-steering-and-recovery.md) separately decides
whether a fresh generation is safe. A provider suspension carries the generation identity,
continuation evidence and usage scope across the `Waiting` boundary.

## Incremental generation

A `Model::stream` call establishes one response stream or returns an establishment error.
A collecting helper consumes that same stream to completion.
An adapter for an atomic provider result emits the equivalent complete parts and disposition.
It cannot expose a second non-streaming path with different authentication or output semantics.

```mermaid
stateDiagram-v2
    [*] --> Establishing
    Establishing --> Open: stream established
    Establishing --> Rejected: request failed
    Open --> Open: part or usage update
    Open --> Finished: final provider disposition
    Open --> Suspended: confirmed continuation
    Suspended --> [*]
    Open --> Interrupted: error or cancellation
    Open --> Interrupted: missing required completion
    Finished --> [*]
    Rejected --> [*]
    Interrupted --> [*]
```

The stream contract exposes these facts as available:

- Request identity, serving route, actual transport, and permitted response metadata.
- Ordered starts, deltas, and final values for text, reasoning, media, calls, and provider-native parts.
- Usage reports with their cumulative or incremental semantics and accounting scope.
- A single final disposition with normalized finish reason and relevant safe provider detail.

A response closes every required part before successful completion.
Unknown part updates, conflicting final values, repeated terminal markers with conflicting meaning,
and missing required end markers are protocol failures.
A provider whose documented completion is end-of-stream can complete without a separate marker.

The adapter distinguishes stop, tool request, output limit, context exhaustion, filtering,
provider suspension, and failure where the provider supplies that evidence.
A raw context-limit reason takes precedence over a generic length signal.
An explicit suspension carries its provider-owned continuation requirements and origin.
A disconnected socket alone proves neither suspension nor success. OpenAI Responses only
retrieves an HTTP stream when the binding explicitly enables stored background responses and
records a valid response ID and sequence cursor at an intact SSE boundary. Retrieve checks the
original projection and endpoint and starts after the stored event, without a new generation.
Anthropic `pause_turn` suspends at `message_stop`; continuation appends the retained assistant
blocks and preserves the execution container when the provider supplies one.

OpenAI reasoning summaries and raw reasoning are separate ordered parts. Replay validates both
against the origin-bound item snapshot.

Late response metadata updates the open stream and its accounting evidence. The final candidate
uses the observed served tier and model, including fields supplied only by the terminal frame.
A wire frame’s usage and observed native effects enter the accounting obligation before its content
can be consumed.

The driver can stop consumption and request cancellation.
The Model stops producing into the closed request, releases or fences its transport resources,
and reports available usage and any uncertain provider activity.
A partial stream remains observable; it cannot be replayed as a fresh complete result.
[Run recovery](03-run-driver-steering-and-recovery.md) owns replacement generation and its budget.

## Exact request repair

`SelfHealingPolicy` proposes an exact, effective repair for a rejected detached projection.
`FallbackPolicy` proposes a route from the driver's current allowed order. Neither policy opens a
stream, executes retries or requests admission. A leading provider error can qualify before an
adapter exposes its stream, even after HTTP success. Stream exposure ends policy eligibility.

The driver owns routing, bounds, re-projection and a fresh admission for a replacement generation.
A rejection with possible dispatch, usage, native effects, or an unsettled obligation cannot
justify replacement through either policy.

| Exact rejection                                 | Permitted request-only change                                                                                                 |
| ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Invalid provider item or predecessor            | Drop invalid provider locators and dependent replay metadata; send a valid independent view                                   |
| Incomplete, modified or invalid signed thinking | Omit affected historical thinking and its dependent private group                                                             |
| Explicitly stale or unverifiable reasoning      | Omit incompatible reasoning artifacts as a unit                                                                               |
| Explicit oversized inline media payload         | Replace eligible media with a notice only under an allowed lossy projection                                                   |
| Confirmed top-level input-item-count HTTP 400   | Evict replaceable overlays under [context recovery](07-checkpoints-context-and-compaction.md#context-recovery-and-item-count) |

A generic status, model name, gateway label, authentication signature error, or malformed current call
cannot establish a historical thinking rejection.
Preserve ordinary call names, arguments, results, portable summaries and output constraints.
When a required group cannot be projected safely, the request fails.

Only the detached request changes. Canonical history, saved checkpoints and future projections
retain their original values. With [duplicate image references](12-memory-objects-and-media.md#duplicate-image-references)
enabled, the detached projection counts active inline images, not their textual references.

## Responses transport

The Responses adapter uses one request dialect over HTTP streaming or WebSocket.
API-key and Codex routes default to HTTP. Model or request settings select WebSocket explicitly.
Transport choice changes connection behavior, not the meaning of output or tool calls.

| Decision     | Rule                                                                               |
| ------------ | ---------------------------------------------------------------------------------- |
| Endpoint     | Check the actual destination against Host policy before connecting                 |
| Handshake    | Use the same authorized account and route as the request                           |
| Reuse        | Require matching endpoint, credential scope, settings and compatible session state |
| Continuation | Reuse only a confirmed compatible predecessor and its exact retained prefix        |
| Limits       | Enforce configured deadlines, message size and cumulative response-byte limits     |
| Observation  | Report the transport actually used, including permitted fallback                   |

WebSocket policy evaluation maps `ws` and `wss` to their corresponding HTTP origins.
Official environment-backed adapters use a fixed HTTPS endpoint and deny private network access.
A derived `ModelBinding` names the bound direct inference hosts and ports when credential lookup
has no network effects. A proxy or credential source with undeclared egress cannot establish a
narrow egress claim. The Host's address and endpoint ceilings remain authoritative at admission.

The adapter rejects redirect-based endpoint changes and applies the Host's proxy and TLS policy.
The Host may bind fixed, non-secret query parameters, such as Azure `api-version`. The raw
endpoint URL and per-request options cannot introduce arbitrary query parameters.
A shared connection cannot mix response lanes or route one request's metadata to another caller.

Explicit conversation and predecessor settings are mutually exclusive. Either setting needs Host
confirmation of the exact retained prefix or of an empty remote seed. A full input starts with static
instructions and append-on-change baselines, followed by canonical history. A nonempty retained
prefix receives only the canonical suffix. A route that declares request-local instruction support
receives dynamic text in top-level `instructions` on every HTTP or WebSocket create. This field is
separate from persisted input and its item-count limit. A route without that capability rejects a
dynamic instruction. Chat Completions sends all three stability classes as instruction messages.
A conversation confirmation authorizes one create because the provider appends to that conversation.
Claim the confirmation when sending the create, after preflight and handshake. A new turn requires
an updated confirmation. A confirmed input-count rejection on an empty seed permits one exact trim
of the rejected request under fresh admission; it does not reopen ordinary use of the confirmation.

Automatic previous-response selection applies only when neither setting overrides it. A changed
prefix, compaction, route change, or incompatible account invalidates automatic selection for the
request. The adapter sends a full projection only when it is independently valid; an unverified
explicit locator or a required unavailable predecessor fails clearly. Request-local instructions and
local input-token estimates do not change retained-prefix proof or WebSocket lane identity. A
suspended generation still binds its complete projection, including request-local instructions.
Private suspension state retains bounded volatile runtime context and file description or
omission decisions. Restore rechecks current metadata policy, reader identity and disclosure,
then verifies the reconstructed request digest without another reader generation.

A failed handshake before dispatch can use an allowed fallback. An explicit WebSocket request
remains on WebSocket. A binding may prefer WebSocket with HTTP fallback when the request leaves
transport unset and the Host reauthorizes the one-time reuse of the original admission.
A busy connection can use an independently authorized HTTP request before sending the response command.
After possible dispatch the adapter preserves uncertainty and follows the protocol's actual replay guarantees.
An unassociated first frame on a reused socket does not prove rejection of the current request.
OpenAI HTTP `429` or `503` before stream establishment may establish unavailability when the
response carries no consumption evidence. HTTP `502` and `504` after the create is sent leave
upstream execution uncertain.
It never treats a lost response as proof that provider-native effects did not occur.

Provider transport retries require a replayable request and a bounded policy.
Cancellation, non-replayable bodies, and failures after stream establishment end transport replay.
Authentication replay, request repair, and driver recovery have separate eligibility and accounting.
A lower layer cannot restart the complete Agent loop.

### ModelAffinity

`ModelAffinity` derives an opaque provider-facing default from `ThreadId`.
The derivation uses UUID v5 with namespace `abaa2d61-05a5-4e7b-b89c-44e34066e70a`
and the exact UTF-8 bytes of the Thread identifier as the name.
The wire value is the canonical lowercase, hyphenated, 36-character UUID.

The derivation preserves whitespace, prefixes, case, and Unicode form in the input.
A Thread identifier that already looks like a UUID still goes through derivation.
The result is independent of Run, process, clock, Model, and provider.
The namespace, byte encoding, and rendering form one compatibility contract.

Supported gateway affinity, automatic prompt-cache keys, and Codex session defaults use this value.
Explicit permitted native settings take precedence and remain unchanged.
Affinity is a routing hint, not proof of identity, authority or history retention.
A provider-issued turn token remains scoped to its own compatible route and session.

## OAuth and credential sources

`owlagent-model/oauth` supports explicit credential sources for embedded and hosted applications.
A Host chooses the source and account. A Model request never starts interactive authorization,
searches an unrelated CLI installation, or switches to an ambient API key after authentication failure.

The Host binds load and save to an account and persistence scope. An SDK-managed source follows
its provider lifecycle. A rotating source coordinates all writers that share a token; process-local
coordination covers only cooperating callers in that process.

| Source contract           | Observable obligation                                                                                  |
| ------------------------- | ------------------------------------------------------------------------------------------------------ |
| SDK-managed load and save | Validate account binding, adopt a newer stored set before refresh, report persistence failures         |
| Atomic rotating source    | Compare current identity, serialize exchange, publish the complete replacement or preserve uncertainty |
| Access-only grant         | Use the authorized grant while accepted; require explicit reauthentication on exhaustion               |

Codex and ChatGPT integrations keep SDK-managed credential behavior at the provider boundary.
A rotated value retained in provider memory after a failed save is not a durable rotation acknowledgement.
Grok and Copilot rotating sources coordinate the exchange with their Host store.
The source validates the issuing account and application before adopting a replacement.

### Subscription grants

The Host presents login URLs, owns installation identity and durably publishes the complete
credential generation, including private `GrantDetails`. Browser flows use S256 PKCE and
validate a unique state and exact loopback callback within ten minutes. A pasted URL is data.
Device challenges expire from issuance; polling respects pending and slowdown responses.
Only an explicit development binding redirects protocol traffic to a literal loopback server.
Production uses isolated HTTPS channels for login, key verification, refresh and inference.

- **Codex** accepts browser login or the fifteen-minute device protocol. The Host publishes the
  login ID token separately. Responses derives thread headers from `ModelAffinity` and routing
  from the model and effective tier, omitting `auto`. The first nonempty successful turn header
  wins for that Run and Thread. Create a fresh adapter for each live Run; share its grant owner.
- **Sign in with ChatGPT** registers a public client with a stable Host UUIDv4 URN. The Host
  protects and claims serialized pending state. The direct token response binds issuer,
  audience, expiry, nonce and subject. Plan consent enables developer-role Responses.
  Both OpenAI subscriptions stream with `store=false` and omit unsupported sampling and output limits.
- **Copilot** binds GitHub device login to its issuing client, source and login. Absolute expiry
  survives reload. **Grok** supports device login and discovered browser OIDC; the latter verifies
  the ID-token signature against issuer keys and the advertised subset of RS256, ES256 and ES384.
  Both use account-bound Chat Completions and reload before each request.
- **Google AI Plan** uses an operator registration, a verified Google subject and ES256 DPoP
  token proofs. Explicit nonce and clock challenges allow bounded resubmission. The atomic
  source preserves the private key, nonce and grant expiry. Missing per-user quota consent
  requires a new authorization. Stateless Interactions replay signed thoughts and call IDs,
  and complete on `interaction.completed`. Only a classified one-minute burst refusal before
  streaming can reuse admission once, after 15–60 seconds within the original deadline.

Codex and Copilot expose fixed-target quota queries. Each query uses the selected account's
credential owner, provider headers and bounded typed response parsing. No query exposes the token
or allows callers to choose a destination. An access-only Copilot binding reloads a Host-supplied
external grant and never refreshes it. The Host can choose the subscription model's prompt-cache
policy without changing login, refresh, inference endpoints or session routing. The explicit
`Auto` policy derives a request-body key on supported Responses subscriptions. Routes without
known cache-key support omit it, and an unset policy leaves existing behavior unchanged.

### Atomic rotation

```mermaid
stateDiagram-v2
    [*] --> Current
    Current --> Current: adopt newer compatible credentials
    Current --> Reserved: expected generation still current
    Reserved --> Current: RefreshNotDispatched
    Reserved --> Replaced: publish complete new set
    Reserved --> Reauthenticate: definitive rejection
    Reserved --> Uncertain: possible dispatch or unconfirmed publication
    Uncertain --> Replaced: authoritative replacement
    Uncertain --> Reauthenticate: no recoverable replacement
    Replaced --> [*]
    Reauthenticate --> [*]
```

The source compares the expected credential generation with the current account-bound record.
A compatible newer record wins without a second exchange.
Otherwise the source fences reuse of the old rotating token before sending the exchange.
It installs the complete replacement, including any rotated refresh token, as one publication.
A stale writer cannot overwrite a newer account or credential generation.
The standard token exchange ignores unrelated response extensions and checks known identity
claims against the bound scope. An omitted or null refresh token retains the current refresh
token. An omitted lifetime leaves expiry to the issuer; a reported lifetime is a positive
integer in seconds.

`RefreshNotDispatched` means the token request provably did not leave the client.
Only this proof permits releasing the reservation without a replacement and reusing the old token.
Timeout, cancellation after possible dispatch, a lost reply or failed publication leaves the
exchange uncertain. Keep the durable fence across workers and restarts until recovery or login.

A definitive refresh rejection such as `invalid_grant` retires the rejected generation and
requires reauthentication unless the source can adopt a verified newer set. Mismatched issuer,
account or application fails closed. A stale generation can only observe the current record or
reconcile its own reservation. It cannot reserve or publish over a successor.

After a crash with an outstanding reservation, recover the exact exchange state before allowing
another writer. If publication acknowledgement was lost, reread the authoritative generation:
adopt the matching committed replacement or a verified newer one; otherwise retain the fence.
An SDK-managed save failure reports a persistence error even when the SDK still holds usable
credentials in memory. An atomic source keeps the old token fenced until recovery resolves it.

An eligible pre-generation authentication rejection permits one refresh-or-adopt and one replay
of the admitted generation. This applies to OpenAI, Anthropic, and Vertex Bearer HTTP requests
and to an eligible rejected OpenAI WebSocket handshake. The Host must authorize reuse. An HTTP
rejection needs a valid Bearer `invalid_token` challenge and no response, usage, or native effect
evidence. Propagate a second rejection. Once generation may have started, transparent
authentication replay is forbidden.

### Request isolation

Credentials, account headers, routing hints, and provider turn state bind to the exact authorized origin,
including scheme, host, and effective port, and to the permitted API destination within that origin.
A hostname suffix, lookalike route, alternate port, or redirect cannot inherit them.
A separate authorization endpoint receives only the credentials intended for its exchange.

An adapter constructs request-local headers and state even when sharing a connection pool.
It prevents caller overrides of protected fields and isolates concurrent accounts and sessions.
Response-derived routing data applies only to the matching binding and eligible successor.
Tokens, account secrets, and raw authentication responses stay out of history, diagnostics, and public events.

## Duplex conversation

`owlagent_model::realtime` defines `RealtimeModel`, session handles and events for text, audio
and supported media. `OpenAiRealtime` and `GoogleRealtime` implement it on their bound routes.
A profile must declare duplex separately from ordinary streaming WebSocket support.
`ModelBinding::from_realtime` binds the exact duplex adapter, including its endpoint and
credential source. A different instance with the same profile cannot replace it. This binding
cannot serve unary requests. Network ceilings apply to both the endpoint and credential refresh.

| Transition              | Required evidence and behavior                                                   |
| ----------------------- | -------------------------------------------------------------------------------- |
| Connect → ready         | Authenticate the live route and establish instructions and advertised tools      |
| Ready → active          | Admit each new generation before `response.create` or the Google activity writes |
| Active → ready          | Settle completed output and usage for that response                              |
| Active → draining       | Interrupt the named response, recording the declared playback unit and position  |
| Draining → ready        | Consume or fence late updates and settle available usage before a successor      |
| Any live state → closed | Stop new sends, close owned waits and report unresolved sends or effects         |

Automatic creation requires the same admission before its triggering action. Disable automatic
creation or reject the mode if the provider can bypass this check. Send, media commit and clear
report local acceptance separately from provider acknowledgement.
Playback position is an estimate. Live tool calls require current preparation, authority and
execution ownership. The Harness can project alias names and defaults from its scoped Environment
catalog; arbitrary retrieved context does not become instructions.

Live enters the same Run wrapper as ordinary generation. Step and request wrappers prepare
the socket declaration, projected history and initial input. Reject incompatible settings,
native tools and declared between-turn actions before opening the socket. The Host selects
input audio, transcription, truncation and reconnect policy on the builder before binding the session.

Gemini Live tracks the full pending input batch before the first activity write. A failed
`create_response` retains unconfirmed receipts for close without replay or a later `ResponseDone`.
Commit confirmed manual input once, before the first tool batch or the final answer of its turn.
`FunctionBatchReady` closes a batch of calls inside an active turn. The Harness settles each
batch in its own canonical response namespace, without new admission or duplicate usage.
Cancellation revokes each pending call before dispatch or result delivery. `ResponseDone`
closes the turn and settles its generation.

OpenAI Realtime sends a tool result and its optional linked visual context as separate items.
Both require provider acknowledgment for `Confirmed`. Gemini Live sends tool images in the
function response and has no result acknowledgment: a started write yields `Unconfirmed`.
Tool calls are scoped to the admitted response and cancelled when their provider turn ends or is
lost. Non-blocking Gemini results can use `INTERRUPT` while that response is active; they cannot
trigger a new response after its admission has ended.

Reconnect defaults to three attempts per drop and fifty per session, with bounded backoff. OpenAI
reapplies its session configuration (by default retaining 80 percent at truncation) and seeds a
bounded confirmed text history. Gemini restores a current session handle when available; a fresh
session can seed text without generation. A lost call is cancelled. An interrupted call response
can reconcile a restored exchange only when the handle covers the call and the original admission
still owns the write. Reconnect never replays an uncertain tool result. `Reconnected.state_restored`
reports whether provider conversation state was recovered; a text seed alone is not restoration.
Only inputs in flight at that disconnect affect restoration. Older unresolved receipts remain in
the close report.
Without a current handle, a Host-authorized compact prefix and its later confirmed turns form a
bounded text seed. The SDK transport reset hook fences desktop state before a replacement
socket can accept actions.
A live conversation yields observations and history independently of business output validation.
[Live desktop](11-multi-browser-and-live-desktop.md) owns screen sharing and browser-specific control.

## OutputContract

The Agent definition fixes one business output contract.
A typed registration or a declarative schema supplies the value contract, decoder, and validation rules.
The text convenience selects text explicitly. Reject conflicting or missing declarations at build.
A per-Run override cannot replace the contract during recovery or continuation.
`wrap_output` receives an `OutputDraft` with the candidate text, JSON or named output arguments.
Prompted JSON and malformed native JSON arrive as raw text. A wrapper can replace that text or
supply a JSON value and clear `invalid_structured_output` after repair. The terminal validator
checks the flag, rejects ambiguous documents and decodes the transformed candidate. `OutputIssue::Correct` uses the same
correction budget as contract validation, including a rejection after the continuation returns.

| Mode         | Provider-facing representation             | Local acceptance                                  |
| ------------ | ------------------------------------------ | ------------------------------------------------- |
| `Text`       | Complete answer text                       | Text decoder and validators                       |
| `Native`     | Provider-enforced structured response      | Decode and validate against the original contract |
| `Prompted`   | Instructions describing the required value | Parse the complete answer and validate locally    |
| `OutputTool` | One or more named output declarations      | Validate selected arguments and output conversion |

The definition declares permitted alternatives. Preparation chooses a supported projection before generation.
A provider that cannot force an output call can use automatic tool choice when permitted;
ordinary text still fails an output-tool-only business contract.
An output declaration cannot collide with an ordinary function, proxy control, or native tool.

A declarative object contract validates against its supplied JSON Schema, including nested requirements,
without coercing strings into numbers or retrieving remote schemas. The typed JSON helpers
derive the schema from the business type, then validate the candidate before deserializing it.
`OutputContract::new` accepts a custom decoder; that decoder owns its custom local acceptance rules.
`output_json` supplies no public view. `output_json_with_view` publishes only the caller-selected
projection, and `output_json_public` explicitly opts in to serializing the business value.
Adapters normalize wire fragments of one answer before local acceptance. A text-encoded native
JSON answer becomes structured output only on a successful finish; truncation keeps the provider
finish reason and usage without parsing a partial document. On a valid stop, malformed native
JSON remains bounded text with `invalid_structured_output` so the validator can request a correction.
An interrupted stream or malformed protocol frame is not a candidate. Prompted output exposes
incremental text for the same logical answer.

Run synchronous or asynchronous typed validators inside the loop before terminal selection.
`OutputIssue::Correct` supplies a structured category and a safe retry prompt within the correction
limit. A typed JSON schema mismatch can identify the schema pointer and constraint keyword,
never the instance path or value. Only an explicit `Correction::model_safe` hint discloses business guidance. Decoder messages,
validator diagnostics and rejected values stay out of the prompt. `OutputIssue::Fatal` stops the
Run. A completed `invalid_structured_output` follows the correction path, never transport recovery.

`DeferredToolRequests` is a control outcome, excluded from business outputs and nested output alternatives.
A parsed partial value, successful tool return, or provider stop marker alone cannot complete a Run.
After interruption, require a complete accepted candidate. Never stitch partial JSON or unrelated
text fragments into the final value.

### Mixed batch settlement

Index every call in emission order before scheduling. The first emitted output call wins
selection; argument closure and task completion order cannot promote a later candidate.
Independent functions may run in parallel. A sequential tool waits for predecessor foreground
settlement, including permitted receipts. A Thread-wide barrier requires actual completion under
[execution ordering](06-execution-ownership-and-effect-recovery.md#ordering-and-barriers).

Resolve the batch in this order:

1. Settle ordinary functions through the [tool pipeline](05-tools-permissions-and-deferred.md).
   Preserve actual replies and all pending work. Required execution failure or an unowned unknown
   effect blocks success; reconcile or fail before choosing an output. A permitted receipt with
   a live owner settles the foreground obligation unless completion is required.
2. For a pending approval or external result, suspend with the complete batch, output candidates,
   completed siblings and any corrections. Resume remaining obligations before validating output.
3. A function correction suppresses output for the whole batch. An ordinary denial or tool failure
   follows its declared reply policy: a terminal or corrective disposition blocks acceptance;
   a settled informational reply alone leaves an explicit output call eligible.
4. Validate the selected output call once if still eligible. Without an output call, a response
   containing ordinary functions continues with their replies. Accompanying text, native structured
   values and prompted values cannot finish that batch. In a function-free response, validate
   the complete candidate under the prepared representation.
5. Resolve accepted steering at the [closing fence](03-run-driver-steering-and-recovery.md).
   If another step is required, preserve the replies, withhold success and incorporate the input.

| Output slot                                   | One canonical reply after resolution                                                           |
| --------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| Selected and accepted                         | Acknowledge selection, even on terminal success, without inventing a serialized business value |
| Selected but invalid                          | Call-bound correction or safe failure on exhaustion                                            |
| Later candidate                               | Explicit unused disposition; it cannot replace the first choice                                |
| Suppressed by a function, failure or steering | Explicit skipped disposition with the safe reason                                              |

Emit these replies in the original call order alongside function replies. A pending sibling delays
final disposition of the selected slot. An invalid candidate without a call produces one general
output retry. Only genuinely outstanding work remains pending in the display projection.

### Correction limits

The default is two corrections for JSON schema contracts and zero for text or output tools.
An explicit `max_output_retries` overrides the default, including zero.
A configured output retry limit counts replacement requests for rejected business candidates
within one logical Run, once per rejected response regardless of validator count. A function
correction consumes one allowance per corrected invocation against the actual target's Run limit.
A malformed proxy envelope consumes only its control allowance. Forwarding adds no second charge.
Carry consumed allowances with an unresolved batch through suspension.
A retry limit of zero permits initial evaluation only. On exhaustion, preserve known results and
outstanding obligations, close the affected slots with safe failures and stop before further
dispatch. Cancellation or an unresolved effect takes precedence over scheduling any correction.
Every replacement remains subject to generation admission and Run limits.

## Conformance vectors

1. **Resolver denial.** A logical ID exists in the catalog but the bound resolver rejects it.
   No fallback client is constructed and no credentials are requested for another route.
2. **Early rejection.** A provider rejects an invalid historical signature before stream establishment.
   One detached repair succeeds; the same rejection after establishment receives no repair.
3. **Affinity.** The exact Thread ID `thread-ä` derives `0a71e0a0-8627-5dad-8adb-71f80a0941d3`.
   A later Run derives the same value; an explicit cache key remains unchanged.
4. **Origin isolation.** An authenticated route redirects to another port.
   The adapter withholds credentials, affinity headers, and turn state from the new destination.
5. **Rotation race.** Two writers present the same rotating generation. One publishes a replacement;
   the other adopts it. A lost exchange reply instead fences reuse without `RefreshNotDispatched` proof.
6. **Output race.** Two output calls close in reverse order. The first emitted call retains priority.
   A sibling function retry suppresses both outputs and produces one complete corrective batch.
7. **Barrier and steering.** Steering arrives while a sequential tool separates two parallel groups.
   Neither group crosses the barrier, and a valid candidate cannot discard the input.
8. **Live reconnect.** A result send loses its connection. The new session starts without confirmed delivery
   and never dispatches the completed tool again to reconstruct the send.
9. **Admission count.** A proven pre-generation authentication rejection and its authorized
   replay share one check. Exact repair and an eligible fallback each require a fresh check.
   A rejected check sends nothing. An item-count repair consumes the same single repair allowance.
10. **Rotation loss.** Crash with a reservation and no dispatch proof. Fence the token across
    restart. A matching committed replacement resolves a lost save reply; a stale writer cannot
    overwrite it. A definitive `invalid_grant` requires reauthentication and a second rejection
    ends authentication replay.
11. **Deferred correction.** One function needs correction while a sibling is deferred. Resume
    the sibling once, preserve the correction and pair every suppressed output with a reply.
    No validation budget is charged for an output that never reached validation.
12. **Live admission.** Interrupt an active response, drain late usage and create a new response.
    The two responses have independent checks and accounting even on one connection.
13. **Instruction projection.** Interleave stability classes and overlay priorities. Compare ordered
    provider arrays, preserve canonical/tool order and trim only emitted stale overlays. Keep required
    schema guidance on every provider and reject roles without profile support.
14. **Responses reuse.** Change only dynamic text or the token estimate across HTTP and WebSocket
    turns; keep the retained prefix valid. Change a baseline or retained history; use an eligible full
    request or reject the explicit locator. Changing dynamic text still invalidates a suspended resume.
15. **Cache wire and usage.** Exercise Anthropic slot budgets, the 17/18/20-block lookback and mixed
    TTLs, OpenAI retention and cache keys, and both Google deployments. Replay provider frames so
    missing cache counters remain distinguishable from explicit zero.
16. **Subscription isolation.** Reject an altered callback, signature or origin before publication.
    Rotate one grant through a concurrent rejection and preserve its complete successor. Reuse
    Codex affinity across Runs without carrying turn state. Refuse a public catalog redirect.
