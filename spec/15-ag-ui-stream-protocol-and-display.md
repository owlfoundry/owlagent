# 15. AG-UI Stream Protocol and Display

## Design Position

`owlagent-stream-protocol` is the process-local observation and display-projection crate downstream of `owlagent-harness`. It depends solely on `owlagent-core` and `owlagent-harness` (never the reverse) and opens no database, filesystem handle, or network connection.

The crate guarantees **strict AG-UI 1.0 wire compatibility** using canonical camelCase standard fields, `protocolVersion: "1.0"`, all 31 standard AG-UI 1.0 event types, and namespaced `owlagent.*` `CUSTOM` extensions for public Harness observations without a direct standard representation. Unlike legacy raw-history replay observers, `owlagent-stream-protocol` intentionally omits `observer.resume(raw_history)`: continuity across live reconnects and Host display checkpoints is owned exclusively by `DisplayFold`, versioned `DisplayContinuation`, and incremental `ItemPatch` deltas.

## Ownership Matrix

| Concern                                                                                | Owner                                                 |
| -------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| Canonical source stream (`HarnessEvent`, `HarnessRunResultEvent`)                      | `owlagent-harness`                                    |
| Standard AG-UI 1.0 conversion, inline `subagentRunId`, grammar enforcement, framing    | `HarnessAguiObserver` / `HarnessAguiStreamObserver`   |
| Content redaction, truncation, and whole-entity visibility policy                      | Host `AguiEventProcessor`                             |
| Incremental block normalization, `(scope, CallKey)` arg buffers, `DisplayContinuation` | `DisplayFold`                                         |
| Compliant ACP v1 and Realtime transcript projection into AG-UI 1.0                     | `AcpRunStream` / Realtime adapter (`stream-protocol`) |
| Event journal persistence, replay cursors, paging, HTTP/SSE/WS transport, fan-out      | Host                                                  |

## Strict AG-UI 1.0 Wire Contract

Every emitted frame conforms to the [AG-UI 1.0 JSON Schema](https://docs.ag-ui.com/spec/1.0/schema.json) and the [upstream behavior rules](https://docs.ag-ui.com/spec/1.0):

- **Canonical encoding:** Lower camelCase standard fields (`threadId`, `runId`, `protocolVersion`, `messageId`, `toolCallId`, `toolCallName`, `parentMessageId`, `subagentRunId`, `encryptedValue`), omitting absent optional fields while preserving required fields whose value may be `null` (such as `CUSTOM.value`). Timestamps and numeric counters remain within JavaScript safe integer bounds (`|n| <= 2^53 - 1`).
- **All 31 standard event discriminators:** `TEXT_MESSAGE_{START,CONTENT,END,CHUNK}`, `TOOL_CALL_{START,ARGS,END,CHUNK,RESULT}`, `STATE_{SNAPSHOT,DELTA}`, `MESSAGES_SNAPSHOT`, `ACTIVITY_{SNAPSHOT,DELTA}`, `RAW`, `CUSTOM`, `RUN_{STARTED,FINISHED,ERROR}`, `STEP_{STARTED,FINISHED}`, `REASONING_{START,END}`, `REASONING_MESSAGE_{START,CONTENT,END,CHUNK}`, `REASONING_ENCRYPTED_VALUE`, and `SUBAGENT_{STARTED,FINISHED,ERROR}`. Legacy `THINKING_*` discriminators are never emitted.

### Standard Harness-to-AG-UI Mapping

| Public Harness observation                         | AG-UI 1.0 representation                                                                                        |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Logical `run_started`                              | `RUN_STARTED` with `protocolVersion: "1.0"`                                                                     |
| Assistant text start, delta, end                   | `TEXT_MESSAGE_START`, `TEXT_MESSAGE_CONTENT`, `TEXT_MESSAGE_END`                                                |
| Disclosed reasoning and authorized opaque artifact | `REASONING_MESSAGE_{START,CONTENT,END}` and `REASONING_ENCRYPTED_VALUE`                                         |
| Canonical tool call in an accepted model response  | `TOOL_CALL_START`, complete `TOOL_CALL_ARGS`, `TOOL_CALL_END`                                                   |
| Admitted function or output tool return            | `TOOL_CALL_RESULT` (`role: "tool"`, the same projected `toolCallId` as the opener)                              |
| Completed / cancelled / suspended terminal result  | `RUN_FINISHED` (`outcome.type`: `success`, `cancelled`, or `interrupt`; only `interrupt` lists pending targets) |
| Failed terminal result                             | `RUN_ERROR` carrying Harness `SafeFailure` code and message                                                     |
| Inline child lifecycle                             | `SUBAGENT_STARTED`, `SUBAGENT_FINISHED`, `SUBAGENT_ERROR`                                                       |
| Tool extra extension (`<name>`)                    | `CUSTOM` named `owlagent.harness.tool.<name>`                                                                   |
| Other Harness extension (`<kind>`)                 | `CUSTOM` named `owlagent.harness.<kind>`                                                                        |
| Native `CapabilityEvent`                           | `CUSTOM` preserving unchanged `CapabilityEvent.kind`                                                            |
| Input text / media event                           | `CUSTOM` named `owlagent.input.{user,steering,context,recovery,async_subagent,background_process,media}`        |

Generic `owlagent.harness.*` observations carry `{thread_id, run_id, sequence, occurred_at, event}` in `CUSTOM.value`. Dedicated extensions use their own payload contracts below. Only an authorized compatible opaque artifact projects as `REASONING_ENCRYPTED_VALUE`; that event does not expose raw reasoning or arbitrary provider signatures. Tool-call parts remain provisional `CUSTOM` progress, even after `PartEndEvent`. Once the [Run driver accepts the complete response](03-run-driver-steering-and-recovery.md), publish one standard `TOOL_CALL_START`/`TOOL_CALL_ARGS`/`TOOL_CALL_END` sequence for each canonical call. Rejection or steering that prevents acceptance discards the provisional standard projection. On terminal or response rejection, close open text and reasoning presentations without inventing calls. Only announced standard calls participate in [upstream pending-call inference](https://docs.ag-ui.com/spec/1.0/events/tool-calls).

### AG-UI 1.0 Stream Grammar, Identity, and Lifecycle Rules

`owlagent-stream-protocol` enforces the full upstream AG-UI 1.0 grammar rather than an ad-hoc subset:

1. **Legal lifecycle sequences:** A stream may emit a first-frame `RUN_ERROR` (pre-start failure); a single late `RUN_ERROR` after `RUN_FINISHED` marks presentation failed without rolling back committed business effects; and sequential Runs on one connection may start a new `RUN_STARTED`. Interleaved `STEP_STARTED` and `STEP_FINISHED` events pair strictly by `(owner, stepName)`.
2. **Flat-unique entity IDs and legal reopen:** Distinct entities across root and all inline children in one stream MUST carry flat-unique `messageId` (and generated `toolCallId`) values so AG-UI 1.0 clients indexing by ID alone never collide. Reopening or appending to the **same** entity after `*_END` is legal when carrying that entity's exact owner; a continuation omitting owner inherits its opener, whereas a conflicting owner fails validation atomically.
3. **`*_CHUNK` normalization:** `TEXT_MESSAGE_CHUNK`, `REASONING_MESSAGE_CHUNK`, and `TOOL_CALL_CHUNK` normalize in owner lanes under the [upstream streaming grammar](https://docs.ag-ui.com/spec/1.0/basic/patterns/streaming). A new item closes its prior lane item before opening. A continuation with neither identifier nor owner selects the active root stream of its kind, otherwise the sole active stream of that kind. Missing required opening fields and ambiguous continuations fail. This lane selection is separate from explicit entity and argument correlation.
4. **Root-owned state lane:** `STATE_SNAPSHOT` and `STATE_DELTA` always represent root state; inline children never overwrite or partition the root state lane.
5. **Inline child usage aggregation vs billing isolation:** Terminal `usage` aggregates measured contributions for the logical Run, including its interrupted and recovered `ModelAttempt`s and inline child calls. Report per provider and model under the [upstream accounting rules](https://docs.ag-ui.com/spec/1.0/events/lifecycle); omit unknown counts rather than fabricating zero. Exclude independent async Runs and contributions already reported by a predecessor Run, even when it shares a resumed usage ledger. This rollup is display-only; [Usage, Pricing, and Observability](14-usage-pricing-and-observability.md) owns attribution and billing inputs.
6. **Frontend tool calls vs true interrupts:** Unanswered client-side tool calls continuing as ordinary turns travel in subsequent `RunAgentInput.messages`. True `RUN_FINISHED` with `outcome.type = "interrupt"` suspensions require complete `RunAgentInput.resume` entries (`resolved` or `cancelled`) matching pending interrupt IDs; expired interrupts may only be `cancelled`.

## Observers and Grammar-Preserving Processor

`HarnessAguiObserver` binds to one `(thread_id, run_id)`. `HarnessAguiStreamObserver` binds to one root Run and forwards inline children in source order, maintaining independent per-Run multipart state, suppressing child `RUN_*` frames, attributing child events with `subagentRunId`, closing open child parts before `SUBAGENT_FINISHED` / `SUBAGENT_ERROR`, and releasing child converter state at parent delegation completion.

Each `observe(item)` call executes atomically in six steps: stage multipart state -> convert -> run optional `AguiEventProcessor` -> validate processor output -> fragment oversized `CUSTOM` frames -> commit staged state and return detached frames. Any error leaves observer state completely untouched.

`AguiEventProcessor` MUST be **replay-stable** (pure function of source item, converted event, and immutable Host config) and **grammar-preserving**:

| Event category                                                        | Permitted processor actions                                                            |
| --------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `TEXT_MESSAGE_CONTENT`, `REASONING_MESSAGE_CONTENT`, `TOOL_CALL_ARGS` | Mutate `delta` only; cannot drop frame or change type/IDs/correlation                  |
| `REASONING_ENCRYPTED_VALUE`                                           | Mutate `encryptedValue` or drop frame                                                  |
| `TOOL_CALL_RESULT`                                                    | Mutate `content` only; cannot drop frame or alter `toolCallId`/role                    |
| `RUN_FINISHED`, `RUN_ERROR`                                           | Mutate `result` (on finish) or `message` (on error) only; cannot drop lifecycle frames |
| `CUSTOM`                                                              | Retain unchanged or drop whole event (evaluated before fragmentation)                  |
| `RUN_STARTED`, `SUBAGENT_*`, `*_START`, `*_END`                       | Structural/lifecycle frames; cannot be dropped individually (whole-entity filter only) |

## Display Fold and Continuation (No `resume(raw_history)`)

`owlagent-stream-protocol` deliberately provides **no** `observer.resume(raw_history)` API. Hosts never retain or replay raw Harness token streams to reconstruct display state.

```mermaid
flowchart LR
    Stream["Live Harness Stream"] --> Obs["HarnessAguiStreamObserver"]
    Obs --> Fold["DisplayFold"]
    Fold -->|"live update"| Out["Observed(sequence, event, ItemPatch?)"]
    Fold -->|"pure detached cut"| Snap["DisplaySnapshot(items, DisplayContinuation)"]
    Snap -->|"same live producer reconnect"| Restored["Restored DisplayFold"]
    Suffix["Filtered Suffix after Host Watermark"] --> Restored
```

### Items, Patches, and Versioned `DisplayContinuation`

1. **Display items and `ItemPatch`:** `DisplayFold` projects ordered `Item` records (`text_message`, `reasoning_message`, `tool_call`, `observation`) with stable IDs, dense ordinals (`>= 1`), stream positions, timestamps, states (`in_progress`, `waiting`, `completed`, `interrupted`, `failed`), bounded inline content (262,144 characters per field and 32,768 bytes per observation), and optional Host-owned `ContentRef` handles. Each frame returns an optional `ItemPatch` whose `changes` apply in order:
   - `create`: insert complete initial `item` with its ordinal.
   - `update`: apply `fields`, then `set`, then `unset`, then `append` (extending local inline strings while preserving referenced fields until replaced).
   - At `RUN_FINISHED` with `outcome.type = "interrupt"`, tool calls named in `interrupts` settle as `waiting`; other unfinished items at a terminal boundary settle as `interrupted`. First-party tool results marked `owlagent.system-failure = true` settle as `failed` while keeping public content.
2. **Versioned `DisplayContinuation`:** Captures a pure detached cut (never synthesizing `END`, interrupting active blocks, or hiding live delivery deltas) containing:
   - schema version, Run identity, Host watermark, retention/processor policy version, and next display ordinal;
   - sufficient information to continue open entities and revise the open-request tail, including inline child ownership and outstanding attribution;
   - active streamed arguments correlated by **`(scope, CallKey)`**, isolated across calls and children;
   - incomplete visible custom-event assemblies and unresolved memory source and citation attachments.
3. **Reconnect vs restarted Run:**
   - **Same live producer reconnect:** Restore `DisplayFold` from `DisplaySnapshot`, advance from the Host watermark cursor, and fold the filtered suffix without emitting a duplicate `RUN_STARTED`.
   - **Restarted Harness execution:** Open a new AG-UI Run with its own `RUN_STARTED` and fresh `DisplayFold`, linked to prior Runs through Host Thread/Lineage metadata.
4. **Cut-equivalence invariant:** For every valid event boundary, folding the full stream yields the exact same items, identities, ordinals, and lifecycle states as restoring the snapshot at that cut and folding the intact suffix.

## Fragmentation, Transient Lanes, and Media/Metadata Extensions

### UTF-8 Byte-Budgeted Custom Fragmentation (`owlagent.stream.fragment`)

Oversized `CUSTOM` events apply lossless framing **after** whole-event processor filtering:

1. Any `CUSTOM` event whose serialized UTF-8 JSON size is `<= 48 KiB` stays intact.
2. Larger `CUSTOM` events split into ordered `CUSTOM` frames named `owlagent.stream.fragment` with `{id, index, count, data}`. Splitting enforces a strict **UTF-8 byte ceiling `<= 64 KiB` on the entire serialized outer `CustomEvent` JSON envelope** (accounting for `timestamp`, `subagentRunId`, `name`, metadata, and JSON-escaped `data`), always slicing on valid UTF-8 character boundaries rather than raw code-point heuristics.
3. `CustomEventAssembler` supports interleaved assemblies up to **8 concurrent pending events** and **64 MiB** combined UTF-8 text budget. Out-of-order indices, mismatched counts, invalid JSON, or exceeded budgets discard the broken assembly and flag an explicit observation gap without emitting partial domain content.

### Lossy Transient Lanes

Three ephemeral observations travel on a lossy transient lane and are **excluded** from observer history, durable display items, checkpoint deltas, `DisplayContinuation`, and canonical model messages:

| Custom event name                | Payload and display behavior                                                                                                               |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `owlagent.harness.tool_progress` | `{tool_call_id, progress?, total?, message?}` (<= 512 chars, coalesced ~250 ms); overlays matching `in_progress` tool item, clears on end. |
| `owlagent.desktop.overlay`       | `{revision, target, items, virtual_cursor, ttl_ms}`; full snapshot replacement with client-local TTL expiry; `item = None`.                |
| `owlagent.browser.human_control` | `{browser_key, tool_call_id, phase: "waiting"|"resumed"|"yielded"}`; mirrors opt-in handback wait during open Runs; `item = None`.         |

### Multimodal Results, `owlagent.tool_images`, Memory Sources, Citations, and Pending Interactions

1. **Payload-free media & `ObjectRef` bridge:** `TOOL_CALL_RESULT` and `owlagent.input.media` never embed inline binary bytes or base64 on AG-UI. Standard AG-UI `ImagePart` / `AudioPart` / `VideoPart` / `DocumentPart` with `UrlSource` or `FileSource` are preferred whenever an authorized URL or provider handle exists; otherwise use a payload-omitted descriptor in allowed event metadata or a dedicated extension, not a standard part missing its required source. The descriptor may carry `owlagent.object_ref` containing a structured `object_ref` (`owlagent-object://obj_*`). An authorized Host integration may resolve an Agent object or separate display `ContentRef` into `owlagent.tool_images` supplements (`{tool_call_id, images, unavailable}` plus optional `subagentRunId`), attached to the matching tool item. Private checkpoint `BlobRef` values never enter the public stream. Legacy `a13n.harness-ui.tool_images` aliases are not supported.
2. **Input visibility (`ContentMetadata`):** `owlagent.input.*` carries `metadata` (`display`, `source_id?`, `media`, `preview?`, caller JSON); authored input events are strictly `owlagent.input.user` and `owlagent.input.steering`. Consumers hide `display: false` items without altering correlation.
3. **Reply `memory_sources`:** At `TEXT_MESSAGE_END`, assistant text items receive `content.memory_sources` from automatic file/record memory delivery observations in the same inline scope (`kind`, `memory`, `memory_id?`, `status`, digest-only `files`/`records`, `cursor?`, `sources_truncated`). Sources are historical delivery evidence, never file text or citations.
4. **Reply `citations` (`owlagent.text_citations`):** Supplements assistant text in its scope (`{message_id, citations, replace?}`, up to **64 distinct citations**, **24 KiB** compact UTF-8 JSON budget, **1..=4 sources** per citation, titles <= 256 chars, <= 2 excerpts <= 512 chars each, locators <= 2,048 chars omitted rather than truncated). Optional anchors use zero-based half-open **Unicode code-point** offsets (`0 <= start < end`, `kind: "content" | "marker"`). Open-request assistant text stays in the revisable tail until request settlement so late annotations survive checkpoint cuts.
5. **`PendingInteractions`:** Full-replacement Host projection for active MCP Elicitations (`request_id`, Thread/Run/tool-call correlation, MCP server attribution, expiry, message, bounded form schema or HTTPS URL with display host); an empty set clears pending interactions.

## Compliant ACP and Realtime Projections

1. **External ACP (`AcpRunStream`, `feature = "acp"`):** Projects ACP v1 session updates into strictly compliant AG-UI 1.0 frames:
   - Always emits `protocolVersion: "1.0"` on root `RUN_STARTED`.
   - Places ACP session/tool provenance inside the `owlagent.acp` key in standard AG-UI `metadata` or namespaced `owlagent.acp.*` `CUSTOM` events (`owlagent.acp.tool`, `owlagent.acp.plan`, `owlagent.acp.usage`)—**never** as non-standard top-level fields on standard AG-UI events.
   - Suppresses ACP user-message echoes containing hidden Host prompt context.
2. **Realtime transcripts:** Projects `SpeechPart` start/delta/end updates into `owlagent.realtime.transcript` (`{message_id, role, text, final}` carrying full corrected text snapshots), while raw audio streams travel exclusively on the Host's separate binary media channel.

## Failure Semantics and Compatibility

| Failure condition                                                         | Required outcome                                                                                 |
| ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| Invalid source type, changed Run correlation, conflicting multipart kind  | Atomic `AguiObservationError`; observer and fold state remain unchanged                          |
| `AguiEventProcessor` drops `*_START`/`*_END`/`RUN_*` or alters struct IDs | Atomic `AguiObservationError`; frame is not committed                                            |
| Missing fragment, out-of-order fragment, or > 64 MiB assembly budget      | Discards incomplete assembly and records explicit observation gap; emits no partial domain event |
| Valid code-first Run output lacking a JSON representation                 | Omits `RUN_FINISHED.result` and sets `metadata["owlagent.result_omitted"] = true`                |
| Expired interrupt answered with `resolved` in `RunAgentInput.resume`      | Rejected; expired interrupts permit `cancelled` only                                             |

## Conformance Vectors

1. **Strict AG-UI 1.0 Schema Validation:** Validate every frame across ordinary Runs, inline subagents, suspended interrupts, ACP turns, and Realtime turns against the pinned upstream AG-UI 1.0 JSON Schema, asserting `protocolVersion: "1.0"`, zero `THINKING_*` events, zero private top-level fields, and flat-unique `messageId` across distinct root/child entities.
2. **Legal Lifecycle & Reopen Grammar:** Verify first-frame `RUN_ERROR`, single late `RUN_ERROR` after `RUN_FINISHED`, sequential `RUN_STARTED`, interleaved `(owner, stepName)` steps, same-entity reopen after `*_END`, missing-owner inheritance, and replacement of the active shorthand item by a new ID in its lane. Resolve an untagged continuation to a matching root lane, then to a unique child lane, and reject remaining ambiguity or owner conflicts.
3. **Inline Child Usage Aggregate vs Billing Isolation:** Complete a root Run with two inline children and one async child; interrupt and recover one model attempt before finishing the root Run. Verify `RUN_FINISHED.usage` counts this Run’s root and inline-child contributions, including the interrupted attempt. Exclude earlier Runs and the async child; the Host reporter still retains separate, deduplicated accounting records.
4. **Grammar-Preserving Processor Rejection:** Configure `AguiEventProcessor` to drop `TEXT_MESSAGE_END` or `TOOL_CALL_START`; verify `observe()` fails atomically with `AguiObservationError` and leaves observer state unchanged.
5. **Concurrent `(scope, CallKey)` Argument Buffering:** Interleave streamed `args_delta` chunks across two parallel tool calls and one inline child; verify `DisplayFold` isolates each buffer cleanly across snapshot export and restore.
6. **UTF-8 Byte-Budget Fragmentation:** Emit a `CUSTOM` event containing 4-byte Unicode characters and heavily escaped quotes exceeding 48 KiB; verify every `owlagent.stream.fragment` serialized outer JSON frame is `<= 64 KiB` UTF-8 bytes, splits strictly on valid UTF-8 boundaries, and reassembles byte-identically.
7. **DisplayContinuation Cut Equivalence & Transient Exclusion:** Cut a stream containing interleaved inline children, fragmented custom events, late citations, `owlagent.harness.tool_progress`, `owlagent.desktop.overlay`, and `owlagent.browser.human_control` at every index; verify restored folding matches full-stream folding identically and none of the three transient events appear in `DisplaySnapshot.items` or `DisplayContinuation`.
8. **Rejected response with closed call part:** Close a tool-call part, then preempt the model attempt or reject the response as truncated. Complete the same logical Run after recovery. Assert that no standard tool-call sequence or inferred pending call refers to the rejected response.
