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
| `SelfHealingModel`     | One exact request-only compatibility repair                           | Individual request        |
| `OutputContract`       | Accepted value, representation and validation                         | Agent definition          |
| `RealtimeSession`      | Optional duplex conversation and media controls                       | Live connection scope     |

A Provider definition can be inspected, compared, and validated without opening a connection,
reading account files, refreshing credentials, or starting a login flow.
A Host supplies authorized endpoint, credential, and client bindings when it activates the route.
The resource owner closes a client it creates; a borrowed client retains its original owner.

## Catalog and resolution

The official model catalog supplies explicit entries for supported provider families and model identifiers.
Entries distinguish API dialect, provider model ID, aliases, known profile limits, and supported modalities.
An alias resolves to one declared target in its catalog scope.
A display label or a substring of a model ID supplies no capability evidence.

The catalog distinguishes a provider's published model identity from a Host deployment or gateway alias.
For example, an OpenAI Responses route and a chat-completions-compatible endpoint can expose the same
model name while requiring different request adapters and continuation rules.
A catalog update can add entries or revise defaults for new selections. It cannot change a captured route,
move a pending provider continuation to another origin, or reinterpret historical usage.

A catalog query has no account side effects. A Host can restrict the available selection,
register another compatible adapter, or supply a concrete Model outside the catalog.
Availability to a particular account and permission to spend remain Host decisions.
[Usage accounting](14-usage-pricing-and-observability.md) defines how the Host values observed work.

Resolution follows one precedence order:

1. Use an explicitly supplied concrete Model after checking applicable route constraints.
2. For a logical ID with a bound `RunModelResolver`, resolve it in the current authorized context.
3. Without a resolver, use the configured catalog and provider construction rules for that ID.
4. Reject an unknown, ambiguous, unsupported, or unauthorized selection before generation.

A resolver rejection or invalid return ends resolution. It cannot fall through to a more permissive catalog lookup.
A gateway is an explicit route with its own destination and credential authority.
An application can map several logical names to the same serving Model while retaining the requested identity for audit.

The effective selection records the requested ID, actual provider and model, and applicable profile.
A configured fallback must satisfy the same output, tool, disclosure, and authorization constraints.
Changing the actual route requires a fresh projection, including an origin check on provider artifacts.
An in-Run recovery request keeps its selected route unless a separate authorized routing decision changes it.

## ModelProfile and request projection

The effective `ModelProfile` describes what the serving route can represent.
Provider defaults, model-specific declarations, endpoint restrictions, and explicit Host constraints
compose before the Harness prepares a request. Unsupported and unknown capabilities remain distinct.
A feature that requires affirmative support cannot rely on an unknown flag.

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

An adapter can remove schema annotations that carry no validation semantics.
If the provider enforces only a subset of constraints, local validation still enforces the full contract.
A representation that cannot express a required distinction fails before disclosure or dispatch.
Unsupported tool choice cannot silently disable ordinary tools or broaden output acceptance.

Request settings override permitted Model defaults. Explicit values remain distinct from absent values.
Protected account, authorization, endpoint, and routing fields stay under their owning binding.
Request-specific headers merge case-insensitively within the permitted set and never mutate shared defaults.

The Harness supplies content authorized for the selected route.
The model crate consumes that content without resolving arbitrary Agent object handles or private state locators.
An auxiliary request receives its own projection, permitted capabilities, limits, and accounting correlation.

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
    Open --> Finished: provider disposition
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
A disconnected socket alone proves neither suspension nor success.

The driver can stop consumption and request cancellation.
The Model stops producing into the closed request, releases or fences its transport resources,
and reports available usage and any uncertain provider activity.
A partial stream remains observable; it cannot be replayed as a fresh complete result.
[Run recovery](03-run-driver-steering-and-recovery.md) owns replacement generation and its budget.

## Exact request repair

`SelfHealingModel` preserves the wrapped Model's profile and public streaming behavior.
It applies at most one effective repair to one detached request before stream establishment.
Composition reuses an explicitly wrapped Model; stacking wrappers cannot multiply the allowance.

1. Invoke the selected Model with the prepared request.
2. On establishment rejection, match the first configured rule with exact provider evidence.
3. Construct a detached replacement and verify an actual permitted change.
4. Establish the stream once more with the same route, settings, and unaffected request parameters.
5. Propagate a second failure without another repair.

A leading provider error read before the adapter returns the stream can qualify even after HTTP success.
Once the adapter exposes the stream, a subsequent failure cannot enter repair, even before the first text token.
An unmatched error or a repair that changes nothing propagates the original failure.

| Exact rejection                                 | Permitted request-only change                                                               |
| ----------------------------------------------- | ------------------------------------------------------------------------------------------- |
| Invalid provider item or predecessor            | Drop invalid provider locators and dependent replay metadata; send a valid independent view |
| Incomplete, modified or invalid signed thinking | Omit affected historical thinking and its dependent private group                           |
| Explicitly stale or unverifiable reasoning      | Omit incompatible reasoning artifacts as a unit                                             |
| Explicit oversized inline media payload         | Replace eligible media with a removal notice only under an allowed lossy projection         |

A generic status, model name, gateway label, authentication signature error, or malformed current call
cannot establish a historical thinking rejection.
A repair preserves ordinary call names, arguments, results, portable summaries, and current output constraints.
When a required group cannot be projected safely, the request fails.

The original request, canonical history, prior checkpoints, and future projections remain unchanged.
The wrapper never edits an earlier response, switches accounts, dispatches tools, or restarts the Run.
Accounting identifies each actual request without inventing another primary attempt.

## Responses transport

The Responses adapter uses one request dialect over HTTP streaming or WebSocket.
HTTP is the default for API-key and Codex routes. Effective Model and request settings select WebSocket explicitly.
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
The adapter rejects redirect-based endpoint changes and applies the Host's proxy and TLS policy.
A shared connection cannot mix response lanes or route one request's metadata to another caller.

Explicit conversation and predecessor settings follow the provider's exclusivity rules.
Automatic previous-response selection applies only when neither setting overrides it.
A changed prefix, compaction, route change, or incompatible account invalidates dependent automatic state.
The adapter sends an independent full projection when valid; a required unavailable predecessor fails clearly.

A failed handshake before dispatch can use an allowed fallback.
A busy connection can use an independently authorized HTTP request before sending the response command.
After possible dispatch the adapter preserves uncertainty and follows the protocol's actual replay guarantees.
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
Affinity does not replace internal Thread identity, authorize access, or prove a provider retained any history.
A provider-issued turn token remains scoped to its own compatible route and session.

## OAuth and credential sources

`owlagent-model/oauth` supports explicit credential sources for embedded and hosted applications.
A Host chooses the source and account. A Model request never starts interactive authorization,
searches an unrelated CLI installation, or switches to an ambient API key after authentication failure.

The integration uses the provider SDK's supported credential lifecycle when it supplies one.
The Host binds load and save operations to the expected account and persistence scope.
For rotating credentials that need coordinated exchange, the source owns atomic rotation across its writers.
An in-process single-flight guarantee applies only to cooperating callers in that process.

| Source contract           | Observable obligation                                                                                  |
| ------------------------- | ------------------------------------------------------------------------------------------------------ |
| SDK-managed load and save | Validate account binding, adopt a newer stored set before refresh, report persistence failures         |
| Atomic rotating source    | Compare current identity, serialize exchange, publish the complete replacement or preserve uncertainty |
| Access-only grant         | Use the authorized grant while accepted; require explicit reauthentication on exhaustion               |

Codex and ChatGPT integrations keep SDK-managed credential behavior at the provider boundary.
A rotated value retained in provider memory after a failed save is not a durable rotation acknowledgement.
Grok and Copilot rotating sources coordinate the exchange with their Host store.
The source validates the issuing account and application before adopting a replacement.

### Atomic rotation

```mermaid
stateDiagram-v2
    [*] --> Current
    Current --> Current: adopt newer compatible credentials
    Current --> Reserved: expected generation still current
    Reserved --> Current: RefreshNotDispatched
    Reserved --> Replaced: publish complete new set
    Reserved --> Uncertain: possible dispatch without safe publication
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

`RefreshNotDispatched` means the token request provably did not leave the client.
Only this proof permits releasing the reservation without a replacement and reusing the old token.
A timeout, cancellation after possible dispatch, lost response, or failed replacement publication retains uncertainty.
A durable source preserves that fence across workers and restarts until authoritative recovery or reauthentication.

An eligible authentication rejection permits at most one refresh-or-adopt and one authentication replay.
A second rejection propagates. A rejected WebSocket handshake follows the same bound before response dispatch.
A provider that has already begun delivering a response cannot trigger transparent authentication replay.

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

`RealtimeSession` adds an optional duplex interface for live text, audio, and supported media.
`CodexLiveModel` binds its live route to the same account, origin, and affinity constraints.
A live session has explicit connect, send, media commit or clear, response creation, interruption, and close semantics.
Support comes from the live profile; ordinary Responses WebSocket support alone is insufficient.

Initial instructions and tool declarations belong to the connection setup.
A successful send establishes local delivery evidence, independent of provider acknowledgement or playback.
Audio playback position uses one declared unit per interruption.
A playback estimate cannot prove a user heard the response.

Live tool calls use current preparation, authorization, and execution ownership.
Connection-time advertisement never bypasses a later denial.
A confirmed tool-result send can establish connection-local context presence.
An interrupted or ambiguous send leaves delivery unresolved; reconnect rebuilds connection-local evidence.
A reconnect never reissues a mutation to reconstruct a missing tool result.

Live interruption targets an active response, while closing ends the session and its owned waits.
A live conversation produces observations and conversation history, not a validated business `O`.
[Live desktop](11-multi-browser-and-live-desktop.md) owns screen sharing and browser-specific control.

## OutputContract

The Agent definition fixes one business output contract.
A typed registration or a declarative schema supplies the value contract, decoder, and validation rules.
A text convenience definition selects text explicitly. Conflicting or missing required declarations fail construction.
A per-Run override cannot replace the contract during recovery or continuation.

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
without coercing strings into numbers or retrieving remote schemas.
Typed output can use synchronous or asynchronous validators. Validation runs in the loop before terminal selection.
A correctable failure consumes the output-validation budget and provides a safe retry prompt.
Exhaustion fails the Run. A validator failure cannot trigger model transport recovery.

`DeferredToolRequests` is a control outcome, excluded from business outputs and nested output alternatives.
A parsed partial value, successful tool return, or provider stop marker alone cannot complete a Run.
After interruption the output comes from a complete accepted candidate; the Harness never stitches JSON fragments
or concatenates unrelated partial text into the final value.

### Mixed batch settlement

The Harness indexes all calls in emission order before scheduling work.
It partitions ordinary functions from output candidates without changing their `CallKey` values.
The first emitted output call has precedence, even if another candidate's arguments close first.
Later candidates receive explicit unused dispositions and cannot replace an invalid first choice by winning a race.

1. Settle ordinary function obligations under the [tool pipeline](05-tools-permissions-and-deferred.md).
2. Respect every sequential barrier. Work before a barrier settles before it starts; later work waits for it.
3. Preserve any pending approval or external result as suspension, with the original batch and completed siblings.
4. If a function requests correction, suppress output acceptance and return the required corrective replies.
5. Otherwise validate the selected eligible output and settle every remaining output slot explicitly.
6. Resolve accepted steering before allowing the driver to close with the candidate.

Independent functions can finish in parallel. Settlement and candidate priority follow emission, never completion time.
A function retry prevents output conversion from committing a result for the rejected batch.
A terminal execution failure or unresolved effect follows its own recovery boundary before any output can win.
A plain text preamble accompanying function calls is not an implicit final answer.

An outstanding deferred batch cannot publish a successful business output.
Resume evaluates remaining obligations against the compatible contract without repeating completed functions.
When steering requires another step, the driver preserves the batch replies and queued input and withholds terminal success.
[Admission and closing](03-run-driver-steering-and-recovery.md) resolve races with late submissions.

## Conformance Vectors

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
7. **Barrier and steering.** A sequential function separates two parallel groups and steering arrives during execution.
   Neither group crosses the barrier, and a valid candidate cannot discard the input.
8. **Live reconnect.** A result send loses its connection. The new session starts without confirmed delivery
   and never dispatches the completed tool again to reconstruct the send.
