# AG-UI stream protocol and display

`owlagent-stream-protocol` converts ordered public Harness observations into AG-UI 1.0 events.
`DisplayFold` turns the visible events into incremental display items. A Host can reconnect a
viewer by restoring a display cut and replaying the visible suffix while the original execution
continues.

| Boundary                                            | Responsibility                                                                       |
| --------------------------------------------------- | ------------------------------------------------------------------------------------ |
| [Run stream](14-usage-pricing-and-observability.md) | Ordered observations, child provenance and classified outcome                        |
| `AguiObserver::single_run`                          | Conversion for a single Thread and Run                                               |
| `AguiObserver::run_tree`                            | Root stream, inline invocations, attribution and grammar                             |
| Host `AguiEventProcessor`                           | Replay-stable visibility, redaction and truncation                                   |
| `DisplayFold`                                       | Item identity, updates, attribution, fragments and display continuation              |
| Host                                                | Audience, content retention, journal, cursors, replay, paging, transport and fan-out |

The stream crate observes `owlagent-harness` downstream and shares values with `owlagent-core`.
It performs no storage or transport I/O. `owlagent/stream-protocol` selects it independently of
`owlagent/envd-client`. The facade weakly forwards ACP and realtime projections only when the
stream crate is enabled. The [feature matrix](00-architecture-and-crate-boundaries.md) owns the
complete build surface.

## Wire contract

Use the [AG-UI 1.0 schema][schema] and [behavioral specification][agui] together. Validate
producer fixtures against the pinned schema, including all 31 standard event discriminators.
A particular Run emits only the applicable families.

| Family             | Standard events                                                                                            |
| ------------------ | ---------------------------------------------------------------------------------------------------------- |
| Run                | `RUN_STARTED`, `RUN_FINISHED`, `RUN_ERROR`                                                                 |
| Step               | `STEP_STARTED`, `STEP_FINISHED`                                                                            |
| Text               | `TEXT_MESSAGE_START`, `TEXT_MESSAGE_CONTENT`, `TEXT_MESSAGE_END`, `TEXT_MESSAGE_CHUNK`                     |
| Tool               | `TOOL_CALL_START`, `TOOL_CALL_ARGS`, `TOOL_CALL_END`, `TOOL_CALL_CHUNK`, `TOOL_CALL_RESULT`                |
| Reasoning span     | `REASONING_START`, `REASONING_END`                                                                         |
| Reasoning message  | `REASONING_MESSAGE_START`, `REASONING_MESSAGE_CONTENT`, `REASONING_MESSAGE_END`, `REASONING_MESSAGE_CHUNK` |
| Encrypted artifact | `REASONING_ENCRYPTED_VALUE`                                                                                |
| State and history  | `STATE_SNAPSHOT`, `STATE_DELTA`, `MESSAGES_SNAPSHOT`                                                       |
| Activity           | `ACTIVITY_SNAPSHOT`, `ACTIVITY_DELTA`                                                                      |
| Subagent           | `SUBAGENT_STARTED`, `SUBAGENT_FINISHED`, `SUBAGENT_ERROR`                                                  |
| Passthrough        | `RAW`, `CUSTOM`                                                                                            |

### Production and consumption

Emit the schema's lower camelCase fields. Each root `RUN_STARTED` declares
`protocolVersion: "1.0"`, `threadId` and `runId`. Omit absent optional fields. Preserve required
JSON values even when null, including `CUSTOM.value` and `RAW.event`. Keep timestamps and token
counts within their schema ranges and the JavaScript safe integer bound of `2^53 - 1`.
Private additions belong in permitted `metadata` or `CUSTOM` payloads.

Apply the [processing model][processing] to live, replay and reconnect paths:

1. Decode and apply compatibility translation, then consumer middleware. Validate known values
   before any expansion that could conceal a malformed chunk.
2. Warn and drop unknown event types. Strip unknown members of closed objects and unrecognized
   union variants at their containing boundary. Remove the enclosing value when a required
   position cannot survive, or just the unknown list entry where applicable. Preserve open
   objects, including metadata and extra JSON Patch operation members.
3. A malformed known value is fatal. Expand shorthand into explicit events, verify sequence
   grammar, then expose the result to application code. A protocol violation is distinct from a
   valid `RUN_ERROR` reporting an execution failure.
4. Apply the same distinction between unknown and malformed input when sending or receiving
   `RunAgentInput`. Admission of an operation requires separate Host validation.

`RAW` carries authorized native data with optional source. `CUSTOM` carries a name and JSON
value. Both are standalone observations. Treat unrecognized application payloads as opaque data.
Neither route can disclose private checkpoint contents or bypass the audience policy.

### Runs, steps and termination

A stream starts with `RUN_STARTED` or a first-frame `RUN_ERROR` for a pre-start failure. Open
one Run at a time. Steps may overlap; pair each start and finish by exact `(owner, stepName)`.
Reject a duplicate open, orphan finish or conflicting attribution.

| Source disposition | Projection                                                                |
| ------------------ | ------------------------------------------------------------------------- |
| Completed          | `RUN_FINISHED` with `outcome.type = "success"`                            |
| Cancelled          | `RUN_FINISHED` with `outcome.type = "cancelled"`, no result or interrupts |
| Waiting for input  | Select the specific interaction route below                               |
| Failed             | `RUN_ERROR` with the public `SafeFailure` message and code                |

Close all open messages, calls, spans, steps and announced subagents before `RUN_FINISHED`,
including cancellation. An absent outcome means success on input. Omit `result` when there is
no return value. For a valid typed result with no wire representation, including JSON `null`,
omit the field and set `metadata["owlagent.result_omitted"] = true`.

`RUN_ERROR` abandons remaining open work for presentation. Preserve previously delivered
content. A single late `RUN_ERROR` after `RUN_FINISHED` changes presentation to failed, for
example after a transport flush failure. It is not a second Harness terminal item and cannot
reverse committed effects. After an error only a new `RUN_STARTED` can follow. After a finish
only that late error or a new Run can follow.

Sequential Runs start with empty open sets. Thread messages and shared state persist until
replaced. Restate existing history with snapshots; streaming the same message again appends.
Unexpected end of delivery with an open Run is truncation. The consumer never invents a
terminal event for missing evidence.

### Identity, ownership and reopening

Allocate a flat, Thread-unique `messageId` for each distinct message across the root and all
inline children. A tool result has its own message ID. Each projected `toolCallId` identifies
one canonical call occurrence across those same owners. Preserve the inverse association to
scope and [CallKey](01-messages-content-and-history.md#response-and-call-identity). A repeated
provider label in another response gets a different projected ID.

An explicit opener establishes owner and identity. Append deltas in order while the entity is
open. Reject a second open or content or end without a matching opener. Text defaults to role
`assistant`; reasoning messages use `reasoning`. Reopening a closed message or call appends to
the same entity. Keep its owner, role and name or its tool name and `parentMessageId` unchanged.
A continuation omitting attribution inherits its opener; reject conflicting attribution. A
call attached to a message shares that message's owner.

A reasoning span and a reasoning message have independent open sets. They may share an ID. A
span can contain multiple messages; the span alone cannot receive message deltas. Project only
public reasoning content. For an authorized public encrypted artifact, `subtype` and `entityId`
select the message or tool call that holds `encryptedValue`. Keep it opaque and return the exact
value only to its issuer. Warn if preservation is impossible or the entity is unknown; a missing
target permits omission. A replacement message snapshot also replaces its encrypted value.
[Private replay artifacts](01-messages-content-and-history.md) stay outside public observations.

### Inline subagents

`SUBAGENT_STARTED` announces a unique invocation with `subagentRunId` before its attributed
events. `parentSubagentRunId` names an already announced parent for nested delegation. Omit the
parent field for a direct child and omit `subagentRunId` on root events. A consumer also accepts
legal attribution without lifecycle announcements. Track parallel invocations independently.

Forward inline observations in root production order and suppress child `RUN_*` frames. Close
the child's own presentations before its terminal event. Use `SUBAGENT_FINISHED` for success;
`SUBAGENT_ERROR` carries a safe error or a distinct `cancelled` code when a child stops without
completion. A child error leaves the parent free to continue. On a root error abandon remaining
open children. No child lifecycle event carries a separate token rollup.

On input, accept the standard `suspended` subagent outcome and its optional `interruptIds`.
Only the invocation's own interrupts are attributed to it. A descendant can suspend an ancestor
without the ancestor owning an interrupt. Native
[inline delegation](08-delegation-and-external-acp.md) resolves decisions inline.

### Shorthand streams

Follow [chunk expansion][streaming] independently per owner lane. The first text or reasoning
chunk needs `messageId`; the first tool chunk needs both `toolCallId` and `toolCallName`.
Resolve a tagged continuation in its lane. An identified continuation inherits its opener's
owner. With neither ID nor owner, prefer the active root stream of the same kind, otherwise the
sole matching stream. Reject unresolved or ambiguous continuations.

Repeated fields must agree with the opener, including defaults and omissions. A metadata-only
continuation retains its metadata. Never mix explicit and shorthand forms within one item.
Synthesize the shorthand end before:

- a different item opens in the same lane, or another message, call, step, state, custom or
  reasoning event interrupts that lane;
- that subagent terminates, closing only its lane;
- a Run lifecycle event or `MESSAGES_SNAPSHOT` closes every lane.

`RAW`, both activity events and `REASONING_ENCRYPTED_VALUE` leave shorthand open.
`SUBAGENT_STARTED` opens another lane. A lossy observation cannot determine a durable boundary:
OwlAgent uses explicit streamed items around transient emissions. When consuming shorthand,
normalize it with all received events before separating transient observations from the journal.

### State, activity and metadata

`STATE_SNAPSHOT` replaces the whole shared document. `STATE_DELTA` patches the current value,
initially the input state. Apply a child's state events to the same document as the root's;
attribution records provenance only.

Apply each RFC 6902 patch atomically. Malformed operations are fatal. A well-formed patch that
cannot apply leaves the baseline intact; warn, skip the failed patch and resynchronize with a
fresh snapshot of that document or activity. Never expose partial changes.

`MESSAGES_SNAPSHOT` reconciles the conversation by ID. Replace matching messages in place,
append new ones in snapshot order and remove absent ones. Preserve absent activity or reasoning
messages only when the snapshot has no message of that respective role. Each message supplies
its own attribution. Strip activity messages from outgoing Run input.

`ACTIVITY_SNAPSHOT` creates an activity or replaces its content, type and owner while preserving
accumulated metadata. With `replace: false`, create if absent; otherwise retain the existing
content, type and owner. `ACTIVITY_DELTA` patches the content and supplies its new type. The
result must remain an object. Warn and skip a delta for a missing or non-activity target.

`metadata` is an optional object. Merge by key, last value wins, preserving null values and
replacing nested objects wholesale. Reserve `ag-ui` for the protocol. Message events merge into
their message, tool arguments into their call, a result into its own tool message and activity
events into the activity. Standalone event metadata stays on its event. A message snapshot
replaces stored metadata with the message.

## Tool calls and continuation input

The stream observes the canonical tool reply. Private MCP audiences and protocol metadata
removed by the [MCP result projection](13-mcp-codeact-and-connectors.md#observation-and-settlement)
are unavailable to display adapters.

### From fragments to canonical calls

Before [response acceptance](03-run-driver-steering-and-recovery.md), correlate provisional
parts by source scope, attempt, response occurrence and part identity. Keep argument deltas
separate even if provider labels repeat. A closed part can still belong to a rejected response.
Show provisional progress only as a Harness extension. On rejection or preemption discard the
provisional call projection and close exposed text and reasoning presentations.

At acceptance bind each occurrence once to `(scope, CallKey)` in canonical emission order.
Allocate its wire ID once. Return the association to the Host alongside the projected frames.
The Host retains this correlation with the filtered journal for folding and resume preflight.
A standalone wire consumer tracks the projected ID without guessing a private `CallKey`.

A visible standard call opens with `TOOL_CALL_START`, carries its
complete argument text through `TOOL_CALL_ARGS` and closes with `TOOL_CALL_END`. End establishes
argument completeness, not validation or execution. Use the same projected ID for replies,
interrupt links, item correlation and every associated extension's `tool_call_id`.

- Project a Harness-owned function or output call with its actual accepted reply. A denial,
  call-bound correction, safe failure, unused or suppressed output and retained receipt are
  replies when they close that canonical slot. Emit one `TOOL_CALL_RESULT` with role `tool`;
  a receipt records handoff, not later completion. A general retry closes no slot.
- A proxy exposes the outer call and its reply. Nested targets, provider-native activity and
  later retained completion observations use attributed extensions unless an independently
  representable call and matching result exist. Never create another frontend obligation from
  an inner effect.
- A waiting approval can link to the announced call by `toolCallId`. Retain genuine pending
  calls. Delay a display-only call whose reply depends on unresolved sibling settlement until
  its disposition is known. Do not expose an unfinished output candidate as a frontend tool.
- An ordinary frontend call is the application's to answer. The producer leaves it unanswered.
  Gate publication of frontend proposals until the adapter can represent the whole turn.

### Denied and skipped replies

`Denied` and `Skipped` close their call with one standard `TOOL_CALL_RESULT` and mark the
operation as not dispatched. The result carries `metadata["owlagent.tool_outcome"]` with
`denied` or `skipped`; the reason remains in processable `content`. These classifications do
not set `owlagent.system_failure`, manufacture a `SafeFailure`, or require a custom event.

The consumer merges the classification for the same call, reply message and owner from live
results and tool messages in snapshots. Omission preserves the accepted classification;
conflicting classifications reject the update atomically. The display stores `result_outcome`
independently of status: `denied` projects as `failed`, and `skipped` as `completed`.
A result without classification retains the standard system-failure or error behavior. Resume
checks both axes against the accepted reply fact, including replies whose content is omitted.
Image and other custom supplements never settle a call.

### Turn mapping and preflight

The [tool contract](05-tools-permissions-and-deferred.md#client-turns-and-interrupts) identifies
which obligations require input. Classify them by the admitted delivery path, not the tool name.

1. **Ordinary frontend turn.** Finish with `success`. If present, `pendingToolCallIds` lists
   exactly the calls started and unanswered, in opening order. Consumers derive them from the
   stream when the list is absent or empty. A continuing application answers every frontend
   call through `RunAgentInput.messages`, including failures and declines. The producer cannot
   supply a synthetic `TOOL_CALL_RESULT` or interrupt for one.
2. **True interruption.** A blocking `DeferredToolRequests` batch, including mixed approvals
   and blocking external results, finishes with `outcome.type = "interrupt"`. Supply a nonempty
   `interrupts` list with unique IDs, reasons and applicable call links. Keep the categories
   distinct. An explicit question or elicitation that suspends the Run follows this route.
   Infer any unanswered calls separately; this outcome has no `pendingToolCallIds` field.
3. **Incompatible mix.** Ordinary frontend calls and true interrupts require different terminal
   outcomes. Reject an inseparable mixed projection rather than relabeling either. A Host can
   arrange separate ordinary turns or negotiate blocking external requests before admission.
4. **Provider-only suspension.** Preserve the provider's `Waiting` cut under the
   [driver contract](03-run-driver-steering-and-recovery.md#provider-suspension). With no
   outside decision there is no AG-UI interrupt to answer. Reject an unsupported standalone
   projection and use the Host's provider continuation path.

Reject a known incompatible route before exposing proposals. If discovered during conversion,
return an explicit projection error. A Host ending an open wire stream can report `RUN_ERROR`
for that adapter failure while retaining the actual Harness disposition and original obligations.

Before sending a resume, cover every interrupt from the latest interrupted Run on that Thread
exactly once in `RunAgentInput.resume`. Entries identify `interruptId` and status `resolved` or
`cancelled`; expired entries permit only `cancelled`. Preserve Thread, messages and state under
a fresh Run ID. `resolved` supplies typed feedback, not authorization.

The Host maps wire IDs back to the authoritative predecessor, original `CallKey`, category,
actual target and current grants. Preflight the whole submission, including outstanding sibling
coverage, before consuming a decision or dispatching approved work. Reject ambiguous, duplicate,
missing, wrong-kind, stale or already settled answers. An unrelated entry cannot satisfy a
known obligation. A display cut alone cannot establish the pending batch.

### Terminal usage

`RUN_FINISHED.usage` and `RUN_ERROR.usage`, when available, aggregate this Run's measured work
by provider and model. Include interrupted and recovered attempts and inline children. Exclude
independent Runs and predecessor contributions, including the prior baseline of a continued
generation. Use [normalized counts](14-usage-pricing-and-observability.md#counter-semantics).
Unknown counts remain absent. A late wire error cannot charge the same usage again.

## Observers and visibility

The observer validates source kind, Thread, Run, production order and multipart correlation.
For each `observe(item)`, stage conversion, apply the optional `AguiEventProcessor`, validate the
visible grammar and schema, then fragment eligible custom events. Commit the staged conversion
and return detached frames together. `AguiObservationError` leaves the prior observer state
intact and exposes no partial output. Release child conversion state after its terminal while
preserving identity evidence needed to reject reuse.

The processor is replay-stable for the same source item, event and immutable audience policy.
These are the allowed individual edits; other standard events pass unchanged:

| Event                                     | Permitted action                                             |
| ----------------------------------------- | ------------------------------------------------------------ |
| Text or reasoning content, tool arguments | Replace `delta` only                                         |
| `REASONING_ENCRYPTED_VALUE`               | Preserve exactly or omit the entire event before publication |
| `TOOL_CALL_RESULT`                        | Replace `content` only                                       |
| `RUN_FINISHED`                            | Redact or omit `result` within its schema                    |
| `RUN_ERROR`                               | Redact `message` only                                        |
| `CUSTOM`                                  | Keep unchanged or omit before fragmentation                  |

A processor cannot rewrite `encryptedValue`, change identity or attribution, or drop Run
lifecycle frames. A whole-entity visibility decision precedes its first visible frame and
covers every continuation, reopen, dependent result, snapshot appearance, image and citation.
Preserve required references, interrupt coverage and usage. If hiding an entity would leave an
orphan, conceal an actionable obligation or break grammar, reject the projection atomically.
A display redaction never changes the operands the Host reviews or executes.

Environment tool results retain the effective alias and native path; transfer results also
identify the destination alias and path. A projected file-change fact reports a successful
receipt and adds no authority, hidden provider identity, or original file content.

## OwlAgent namespace registry

The following registry separates event names, metadata and stored state. OwlAgent-owned segments
use `snake_case`. Reserve `owlagent.*` for the registered owner. A third-party `CapabilityEvent`
may keep its validated `kind` as a `CUSTOM` name in its own namespace. Reject attempts to claim
an OwlAgent name, inject reserved metadata or impersonate a built-in event through a generic
extension. Only trusted producers supply built-in semantics.

### Custom events

| Name or family                                                 | Producer and payload                                               |
| -------------------------------------------------------------- | ------------------------------------------------------------------ |
| `owlagent.harness.<kind>`                                      | Public Harness observation with source envelope                    |
| `owlagent.harness.tool.<name>`                                 | Authorized tool supplement with exact target correlation           |
| `owlagent.harness.context`                                     | Context projection, including `memory_context` and `memory_recall` |
| `owlagent.harness.usage_report`                                | Changed usage records and reporting frontier                       |
| `owlagent.harness.tool_progress`                               | Transient tool progress                                            |
| `owlagent.input.<kind>`                                        | Authored input, projected context or media descriptor              |
| `owlagent.tool_images`                                         | Authorized tool-image supplement                                   |
| `owlagent.text_citations`                                      | Citation supplement for one text message                           |
| `owlagent.browser.human_control`                               | Transient browser handback wait                                    |
| `owlagent.desktop.overlay`                                     | Transient desktop overlay snapshot                                 |
| `owlagent.acp.tool`, `owlagent.acp.plan`, `owlagent.acp.usage` | ACP observations                                                   |
| `owlagent.realtime.transcript`                                 | Corrected realtime transcript snapshot                             |
| `owlagent.stream.fragment`                                     | One ordered slice of an authorized custom event                    |

Generic Harness events carry `{thread_id, run_id, sequence, occurred_at, event}` in `value`.
Context and usage use that envelope with their respective event payloads. Dedicated payloads
below take precedence over generic naming. Inline supplements carry the same `subagentRunId`
as their owner on the outer event.

### Metadata, state and Host projections

| Name                            | Carrier and meaning                                                |
| ------------------------------- | ------------------------------------------------------------------ |
| `owlagent.tool_outcome`         | Trusted tool-result metadata; `denied` or `skipped` classification |
| `owlagent.system_failure`       | Trusted tool-result metadata; `true` marks a system failure        |
| `owlagent.result_omitted`       | Terminal metadata; `true` marks an unrepresentable typed result    |
| `owlagent.object_ref`           | Authorized media metadata containing a structured reference        |
| `owlagent.media_omitted`        | Content part metadata describing a non-projected media payload     |
| `owlagent.acp`                  | Standard event metadata for ACP session or tool provenance         |
| `owlagent.supports_object_refs` | Trusted tool declaration for reference transport                   |
| `owlagent.cold_start`           | Internal result metadata; `preserve` exempts cold-start shortening |
| `owlagent.codeact`              | Versioned capability state for explicit JSON values                |
| `owlagent.usage`                | Versioned accounting snapshot, independent of display delivery     |

Tool declarations, internal tags and state namespaces are not automatically projected onto the
wire. The [telemetry instruments](14-usage-pricing-and-observability.md#metrics-and-lifecycle)
use a separate measurement namespace. `DisplayContinuation`, `ContentRef` and the Host's
`PendingInteractions` sidecar are not standard fields or custom event discriminators.

### Transient observations

During an open Run these events may be coalesced or lost. They create no durable item, patch,
checkpoint entry, fragment assembly, continuation data or model message.

- `owlagent.harness.tool_progress` carries `tool_call_id`, optional progress and total, and up
  to 512 characters of plain text. Coalesce over approximately 250 ms. Apply only to the
  matching in-progress item and clear on settlement.
- `owlagent.browser.human_control` carries `browser_key`, `tool_call_id` and phase `waiting`,
  `resumed` or `yielded` for opt-in waits. The Host owns the actual control epoch and notice.
- `owlagent.desktop.overlay` carries `revision`, `target`, `items`, `virtual_cursor` and
  `ttl_ms`. Apply full replacements, expiry and clears under the
  [Live Desktop rules](11-multi-browser-and-live-desktop.md#input-and-overlays).

### Media, input and citations

Tool results use a string or an ordered list of standard content parts. Encode structured data
as text. In a multipart result, keep text, objects and omitted media in their original order.
A media descriptor uses a text part with empty text and structured metadata. Its MIME type and
display name are nullable. Inline bytes, base64, storage locators and `BlobRef` stay private.

- `owlagent.object_ref` carries `{object_ref, kind, media_type, display_name}`. The reference is
  the canonical `owlagent-object://obj_*` URI. Classification ignores ASCII case, surrounding
  whitespace and MIME parameters. MIME types in the `image/`, `audio/` and `video/`
  families select those kinds; PDF and `text/` select `document`; other and unknown MIME types
  select `object`. The Host checks catalog and audience rights before resolving the URI.
- `owlagent.media_omitted` carries `{kind, media_type, display_name}`. The authored media kind is
  `image`, `audio`, `video`, `document` or `provider_file`.
- `owlagent.tool_images` associates `{tool_call_id, images, unavailable}` with the original call.
  `images` contains only object descriptors with an `image/` MIME type. `unavailable` counts
  only omitted image parts. Other media stays in the result without affecting the image track.

The Host can supply separately authorized display references. A display `ContentRef` cannot
substitute for an Agent object grant.

`owlagent.input.<kind>` uses `user`, `steering`, `context`, `recovery`, `async_subagent`,
`background_process` or `media`. Only `user` and `steering` are authored input. Input metadata
can carry `display`, `source_id`, media information, an authorized preview and caller JSON.
`display: false` hides presentation while retaining correlation.

At `TEXT_MESSAGE_END`, attach `memory_sources` from the same request and inline scope. Preserve
kind, memory identity, delivery status, file or record digests, optional cursor and truncation
flag. These are historical delivery observations, distinct from quoted sources and file text.

`owlagent.text_citations` carries `{message_id, citations, replace?}`. Append distinct entries
unless replacement is requested. Limit a message to 64 citations and 24 KiB of compact UTF-8
JSON. Each citation has 1–4 sources, titles up to 256 characters and at most two excerpts of
512 characters each. Omit locators over 2,048 characters instead of shortening them.

An anchor identifies `content` or `marker` with zero-based half-open Unicode code-point offsets.
Validate `0 <= start < end <= visible_length` against the filtered message. Remap after edits
only with an exact correspondence; otherwise omit the invalid attachment. Keep the request's
latest text in its revisable tail until the owner's final open step finishes for that request,
or until the owner or Run settles. A later citation still targets the same attributed item by ID,
including after the item enters a sealed page.

### Pending interactions

`PendingInteractions` is a full-replacement Host view of active MCP elicitations. Each entry
binds a request ID, Thread, Run, projected tool call, server, expiry, message and bounded form
schema or HTTPS destination with display host. An empty set clears the view. The
[MCP owner](13-mcp-codeact-and-connectors.md#input-reconciliation) validates responses and
can clear a retained task after Run closure without appending to a closed stream.

## Fragmentation and reassembly

Measure the complete serialized UTF-8 `CustomEvent` after filtering. Up to 48 KiB travels
intact. For a larger durable event, serialize the entire original event once and divide that
JSON text into ordered `owlagent.stream.fragment` events. `value` contains:

- `id`: unique within the producing Run across all owners, stable on replay;
- `index`: zero-based consecutive position, starting at zero;
- `count`: fixed positive fragment count;
- `data`: a nonempty substring of the original JSON text at Unicode scalar boundaries.

Each serialized outer envelope must fit 64 KiB, including escaped `data`, correlation, metadata
and attribution. If the overhead leaves no room for a valid slice or the original exceeds the
assembly limit, fail before publishing any fragment. Fragment events cannot nest. Bound or drop
an oversized transient event before publication; it cannot become durable through fragmentation.

`CustomEventAssembler` admits at most eight concurrent assemblies and 64 MiB of combined UTF-8
text. Key by producer, Run and `id`; require consistent owner, count and next index. Interleaving
different IDs is legal. Concatenate data byte-for-byte, then verify one complete non-fragment
custom event with matching owner before exposing its payload.

On invalid order, conflicting owner, malformed JSON, exceeded budget or missing pieces at
terminal, discard the affected assembly and report an observation gap. Keep unrelated assemblies
intact. A transport pause at an intact watermark preserves incomplete visible assemblies for
reconnect; a broken suffix requires resynchronization.

## Display fold and continuation

```mermaid
flowchart LR
    P[Live producer] --> O[Resident observer and processor]
    O --> J[Visible durable frames]
    J --> F[DisplayFold]
    F --> I[Items and patches]
    F --> S[PagedDisplaySnapshot]
    S --> R[Restored fold]
    J -->|Suffix after watermark| R
```

### Items and patches

`DisplayFold` projects ordered `text_message`, `reasoning_message`, `tool_call` and `observation`
items. Each has a stable ID, dense creation ordinal starting at one, stream position, timestamps
and status. Reopen updates the existing item. Limit inline fields to 262,144 characters and
observations to 32,768 bytes. The Host can externalize content under a scoped `ContentRef`.

A visible frame yields an observation with its position, event and optional `ItemPatch`.
Apply changes in order. `create` supplies the complete initial item and ordinal. `update`
applies `fields`, `set`, `unset` and `append` in that order. Append extends inline strings;
referenced fields remain intact until explicitly replaced. A message snapshot can bind a sealed
tool call's previously unknown parent exactly once. Reject a patch that changes an established
identity, skips a creation ordinal or targets a missing item without partially updating the
display. Field-name `ContentRef` bindings require a single projected target in a message snapshot.

Items begin `in_progress`. Settle a matching reply as `completed` or `failed` using trusted
failure evidence, retaining public content. At an interrupt, mark correlated unresolved items
`waiting`. At a frontend turn mark the unanswered application calls `waiting`. Mark other
unfinished items `interrupted` at terminal. A late presentation failure preserves delivered
items and their original effect evidence.

### Snapshot contract

`DisplaySnapshot` pairs detached visible items with a versioned `DisplayContinuation`. Export
is a pure cut: it emits no synthetic end, terminal or patch. The format must preserve:

1. Schema version, Thread, Run, producer incarnation, audience, processor and retention policy
   versions, the last committed visible frame watermark and next creation ordinal.
2. Stable item identities, ordinals and positions, open lanes and entities, closed entities
   eligible to reopen, owner and parent associations, step and subagent lifecycle, and any
   state, message or activity baselines needed by the next visible event.
3. Incomplete visible part occurrences, accepted `(scope, CallKey)` argument buffers and inverse
   wire correlations, with independent buffers per call and inline owner. The live observer
   retains source-side provisional fragments that have not become visible.
4. The revisable request tail, pending attribution, memory and citation associations, incomplete
   visible fragment assemblies and their bounds, and scoped content references.

`export_paged_snapshot` shares immutable `SealedDisplayPage` values for the contiguous
sealed prefix and copies the `active_tail` at the same watermark. A sealed item is outside the
active index and revisable request tails, and is no longer `in_progress`. A tool call also
needs complete arguments and an accepted terminal reply. Completing the arguments alone does
not advance the frontier past a call.

Each complete page holds 64 items, a zero-based `page_index`, its first and last creation
ordinals, and its own `content_bindings`. `digest_sha256` is the lowercase SHA-256 hex digest of
the compact JSON tuple `(page_index, first_ordinal, last_ordinal, items, content_bindings)`.
The tail has a separate `tail_bindings` manifest; the paged continuation leaves the flat
`content_refs` manifest empty. `into_snapshot` flattens those manifests and items in order.

Routine exports reuse sealed pages by reference and share unchanged continuation index blocks.
They compute display bindings for newly sealed pages and the active tail only. When a valid
frame revises an already sealed item, invalidate the page containing its ordinal and every
following page, then rebuild from that point. Earlier pages retain their identity. This
covers later encrypted values, message snapshots, reopens and other valid retroactive changes.
Sealing is a cut optimization and does not restrict the visible stream grammar.

A source item can yield zero, one or many durable frames. The Host watermark identifies the
last included frame **after** processing and fragmentation, including its offset within a
multi-frame conversion or an equivalent unique journal position. Neither a source sequence
alone nor a transient delivery advances a cut through a partially consumed conversion.

### Restore and reconnect

`DisplayFold::from_snapshot` constructs a fold from a flat cut. `SealedDisplayPage::verify`
checks a single page's ordinal range, digest and content manifest independently of the journal.
Validate the entire snapshot and continuation together before publication. Check supported
version or explicit migration, exact Thread, Run and producer, current audience and policy,
watermark, unique IDs, ordinal continuity, ownership and references, valid open and closed sets,
argument correlations, tail dependencies and assembly budgets. `from_paged_snapshot` also
checks the page order and ranges, digests, per-page and tail manifests, and the sealed item
invariant. Digests identify page payloads; the Host's journal and current policy establish an
acceptable cut. Reject incompatible cuts atomically. A policy change requires a newly authorized
projection.

An expired `ContentRef` marks optional display content unavailable. If this changes a sealed
item, rebuild pages from its page onward. If its value is required to apply the suffix, obtain
a fresh compatible snapshot. Neither case grants access to a different object or a private state
blob.

For a reconnect to a live producer, keep its converter resident. Restore the fold and consume
the filtered journal strictly after the watermark. To skip a same-position redelivery after
restore, the Host supplies the frame and correlation from that exact authorized journal position.
The cut's retained evidence must match that delivery. Without both, start after the watermark.
A conflicting duplicate, gap or reordered position stops advancement and requests a consistent
snapshot or intact suffix. Restore cannot reopen a Run, reconstruct the source observer or
cause dispatch. A restarted execution opens a new Run and fold under Host lineage correlation.

At every valid frame boundary, uninterrupted folding and restoring that cut plus its intact
suffix produce identical visible items, identities, ordinals, content and lifecycle states.

## ACP and realtime projections

`owlagent-stream-protocol/acp` maps [ACP turns](08-delegation-and-external-acp.md) into root
AG-UI Runs. Use the AG-UI version on `RUN_STARTED` independently of ACP's numeric handshake.
Preserve native session and tool provenance in `owlagent.acp` metadata or the registered ACP
custom events. Suppress historical load traffic and peer echoes containing hidden Host context.
Project authored input separately. A peer stop retains its reported reason and actual outcome.

On an ACP tool observation named `call_mcp_tool`, unwrap only a JSON object `rawInput` whose
`ServerName` exactly matches the configured Host MCP server and whose `ToolName` is a nonempty
string. Project its `Arguments` as `rawInput` when present and mark the row as `hostTool`. Strip
`mcp__{server}__` or `{server}/` from the projected tool name when the prefix identifies the
configured server. Mark direct calls with either Host prefix as `hostTool` and project their
unprefixed name without `rawInput`. Keep the native tool call ID and session provenance.
Within the prompt and peer session, an announced wrapper can receive its envelope on a later
update. Use the cached target name for status-only updates and completion frames with the same
tool call ID. An envelope for another server or a direct call
to a third-party tool keeps its native identity and does not project wrapped arguments. This
correlation supplies no tool execution authority.

`extract_host_tool_receipt` recognizes only a canonical `tool_execution_receipt` or the exact
single-text Host MCP representation. Callers establish Host provenance before using it; ordinary
peer-native results and error results remain unchanged.

`owlagent-stream-protocol/realtime` maps speech updates into `owlagent.realtime.transcript`
with `{message_id, role, text, final}`. Each update replaces the corrected text snapshot for
that message. Raw audio travels separately on the Host's media channel.

## Conformance vectors

1. **Wire inventory.** Validate all 31 event types and representative root, child, ACP and
   realtime projections against the pinned schema. Preserve required nulls; omit null results.
   Unknown closed fields are stripped on input, malformed known fields fail.
2. **Lifecycle.** Accept a first-frame error, sequential Runs and one late error after finish.
   Reject an open step at finish. Truncation cannot turn into cancellation or success.
3. **Owners.** Reopen text with the same owner; reject a conflicting child tag. Give a reasoning
   span and its message the same ID. Interleave equal step names under different owners.
4. **Chunks.** Exercise required openers, root and sole-child resolution, ambiguity, conflicting
   repeats, cross-family closure and every stand-aside event. Dropping an overlay leaves the
   same durable item boundaries.
5. **Snapshots.** Patch shared state from a child. Fail the second operation atomically and
   recover by snapshot. Reconcile missing reasoning and activity roles and `replace: false`.
   Check shallow metadata replacement with null preserved.
6. **Calls.** Interleave two calls and an inline child with repeated provider labels. Reject a
   response after part close. Only accepted calls receive canonical IDs and standard results.
7. **Continuation input.** Round-trip ordinary frontend results and a mixed blocking batch on
   their respective paths. Reject partial feedback, a resolved expired interrupt, incompatible
   mixed delivery and unsupported provider-only suspension without invented input.
8. **Visibility.** Reject encrypted-value rewriting and an orphaned result atomically. Return an
   authorized artifact unchanged to its issuer. Drop a citation invalidated by redaction.
9. **Accounting.** Include interrupted attempts and two inline children once. Exclude an async
   child and predecessor usage while preserving separate Host records.
10. **Fragments.** Split escaped quotes and four-byte characters, interleave owners and verify
    complete envelope budgets. A missing terminal slice reports a gap without partial content.
11. **Cut equivalence.** Cut after every visible frame, including within one conversion, across
    open calls, fragmented events, late citations and transient observations. Restore equal
    items with no transient state. A changed audience or corrupt continuation commits nothing.
12. **Paged cuts.** Reuse the sealed prefix across hundreds of items, compare the flattened
    cut with the full snapshot, restore and replay, and invalidate from the first touched page
    after a late encrypted value or message snapshot. Reject mismatched page and tail manifests.
13. **Media and ACP.** Keep mixed text, PDF, image and omitted audio ordered without
    polluting the image supplement. Keep an unwrapped Host MCP target on status-only frames
    for the same peer session and call ID; leave third-party targets wrapped or native.

[agui]: https://docs.ag-ui.com/spec/1.0
[schema]: https://docs.ag-ui.com/spec/1.0/schema.json
[processing]: https://docs.ag-ui.com/spec/1.0/basic/processing
[streaming]: https://docs.ag-ui.com/spec/1.0/basic/patterns/streaming
