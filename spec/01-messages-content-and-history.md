# Messages, content, and history

Canonical history records what the Agent received, what the Model emitted, and how each call settled.
The Harness maintains this ordered record independently of provider request formats and display events.
A change of Model requires a compatible projection of the retained conversation.

## Direction and authorship

A canonical message has one direction and an ordered sequence of parts.
`ModelRequest` carries input **to** the Model. `ModelResponse` carries output **from** it.
Direction determines which parts are legal; provenance determines who supplied them.
A tool return travels toward the Model without becoming user-authored input.

| Request part | Source                                        | Meaning                                      |
| ------------ | --------------------------------------------- | -------------------------------------------- |
| Instructions | Definition, authorized capability, or toolset | Behavior for the selected scope              |
| User input   | Admitted caller or steering source            | Ordered content and input identity           |
| Tool return  | Settlement of a specific call                 | Result content and truthful disposition      |
| Retry prompt | Validator or policy                           | Corrective input, optionally bound to a call |
| Continuation | Driver or authorized history transformation   | Reason and context for continued generation  |

| Response part                          | Source               | Meaning                                       |
| -------------------------------------- | -------------------- | --------------------------------------------- |
| Text or media                          | Model                | Answer content in emission order              |
| Private reasoning or thought signature | Originating provider | Restricted data for compatible replay         |
| Function call                          | Model                | Request to invoke a prepared tool             |
| Output call                            | Model                | Candidate for an output contract              |
| Native call or result                  | Provider             | Provider-owned activity and correlation       |
| Opaque replay artifact                 | Originating provider | Private replay data bound to its origin       |
| Public encrypted reasoning             | Provider adapter     | Explicitly disclosed artifact                 |
| `Reasoning`                            | Provider adapter     | Summary or raw reasoning text with provenance |

A message can mix compatible parts. Text on both sides of a call remains at its original positions.
Quoted instructions retain the enclosing part's authority. A retrieved document remains data.

The Harness distinguishes persistent message parts from instructions computed for one request.
Rendering a request repeatedly does not append another copy of transient instructions.
A recorded instruction preserves its source and scope when history is projected or compacted.

A request can collect several admitted inputs. Each keeps its identity, order, and content boundaries.
Consecutive requests are legal when their ordering respects outstanding calls.
A provider that requires alternating roles receives a compatible projection with the same semantics.
For [Google](04-models-providers-and-output.md#modelprofile-and-request-projection), call-bound
replies keep a separate provider user entry from ordinary user or correction content.

## Content algebra

Content is an ordered composition of typed values. A scalar text convenience input expands to one text part.
Empty content, an absent field, an empty string, JSON `null`, and an empty byte sequence remain distinct.
Each receiving contract decides which of those values it accepts.

| Content          | Canonical information                             | Projection constraint                   |
| ---------------- | ------------------------------------------------- | --------------------------------------- |
| Text             | Exact Unicode text                                | Preserve boundaries that carry meaning  |
| Structured data  | JSON value and intended role                      | Preserve types and numeric meaning      |
| Image            | Media type, source and optional detail            | Match supported image inputs or outputs |
| Audio            | Media type, source and format metadata            | Preserve encoding and channel semantics |
| Video            | Media type, source and applicable timing          | Preserve ordering and declared ranges   |
| Document or file | Media type, source and optional display name      | Treat the name as metadata              |
| Provider file    | Opaque file identity and origin                   | Require compatible authorized access    |
| `Object`         | `ObjectRef`, optional media type and display name | Resolve under current object authority  |

Binary content uses a declared media type and a byte value or an explicitly supported external source.
A URL is a locator. Passing a URL to a provider and fetching its bytes locally are different operations.
The Host authorizes the selected route before either disclosure or retrieval.
A filename, MIME type, or text resembling a URI never triggers a read by itself.
Provider files retain their typed identity and declaring origin. Before disclosure, the selected
model route must support that origin and media type, and the current Host binding must authorize
the specific provider file. An ordinary URL never grants provider-file access. See
[media disclosure](12-memory-objects-and-media.md#media-urls-and-provider-files).

A multimodal user part can contain text, an image, and a further text instruction in that order.
A tool return can contain structured status and several attachments.
A textual fallback requires an explicit projection rule that preserves the relevant meaning.
Unsupported required content fails preparation before sending a partial request.

The canonical representation preserves argument data separately from rendered text.
An adapter retains raw invalid argument input when needed for safe correction.
It never repairs malformed JSON by guessing a missing value, closing a string, or dispatching a parsed prefix.

### Binary values

`BytesValue` has exactly two native representations:

- `BytesValue::Inline` carries the bytes directly.
- `BytesValue::Ref(BlobRef)` identifies immutable bytes in the authorized `StateBlobStore` scope.

A reference preserves the byte identity and integrity information required by its state contract.
Materializing it yields the same bytes as the inline form.
Media type, provider origin, and placement belong to the containing content, independent of storage form.
Moving bytes out of line leaves the surrounding message identity and call order unchanged.

```mermaid
flowchart LR
    I[Inline bytes] -->|externalize| S[StateBlobStore]
    S -->|scoped locator| B[BlobRef]
    B -->|authorized verified read| I
    I -->|explicit object admission| O[ObjectStore]
    O --> R[ObjectRef]
    R -->|authorized tool substitution| V[Effective value]
```

`BlobRef` serves private state reconstruction. A Model receives supported content, never a
private locator. Missing, corrupt or unauthorized required bytes fail reconstruction.

`ObjectRef` names an explicitly admitted [Agent object](12-memory-objects-and-media.md) by catalog
and object IDs. Optional `media_type` and `display_name` belong to the containing `Object` part
and do not affect storage identity.
[Tool substitution](05-tools-permissions-and-deferred.md) resolves it under current authority.
Saving the reference in a message neither pins the object nor renews access.

## Provider origin and restricted content

A provider origin describes the compatibility scope of a provider-owned value.
It binds the adapter and API family, endpoint or deployment, and the account, model, or session restrictions
that the issuing provider places on replay. It contains no credential material.
An adapter must establish compatibility from trusted binding data before forwarding such a value.

| Value                                          | Preservation                                             | Disclosure                                         |
| ---------------------------------------------- | -------------------------------------------------------- | -------------------------------------------------- |
| Public answer content                          | Canonical parts                                          | Authorized history, output and display projections |
| Private reasoning                              | Original restricted representation                       | Compatible provider replay only                    |
| Thought signature                              | Exact value and associated part                          | Compatible signed sequence only                    |
| Private origin-bound replay artifact           | Exact payload, origin, type and attachment               | Compatible provider replay only                    |
| Authorized public encrypted reasoning artifact | Exact encrypted value and adapter disclosure designation | Unmodified projection to an authorized audience    |
| Reasoning text (`summary` or `raw`)            | Text, kind and nonempty provenance                       | Public summary projection accepts only `summary`   |

A provider can associate a signature with a call, a text fragment, or a sequence.
The Harness preserves that association, including relative order and required opaque companions.
A signature cannot be moved to an edited part or reconstructed from public text.
A provider response locator is reusable only while its origin and predecessor conditions hold.

The provider adapter evaluates the entire dependent group when preparing replay:

1. Verify the issuing scope and the compatibility of the current route.
2. Verify that signed or referenced content and its required neighbors remain intact.
3. Forward a compatible group exactly as required by the provider.
4. Omit an optional incompatible group from the outgoing projection as a unit.
5. Reject the projection if required semantics cannot survive omission.

An origin change never converts restricted data to instructions, text, or tool arguments.
Unknown origin cannot establish replay permission.
Only an authorized history transformation can remove an omitted artifact from canonical history.

Public streams and telemetry exclude private replay data. Diagnostics, indexes and usage reports
also exclude it. Checkpoint blobs inherit its access and retention policy.

`ResponsePart::Reasoning` carries text with an explicit `ReasoningTextKind`: `summary` for a
separately supplied summary and `raw` for unabridged reasoning text. Raw text does not enter the
summary projection. With no compatible replay mapping, model projection omits optional raw text
and rejects required raw text. The Harness never generates a summary by exposing hidden content.

For public encrypted reasoning, the adapter must explicitly designate that exact value for
disclosure and Host audience policy must permit it.
[Display projection](15-ag-ui-stream-protocol-and-display.md) forwards it unchanged as
`REASONING_ENCRYPTED_VALUE`. Unmarked opaque values default to private replay data.

## From stream to response

A Model stream can interleave fragments of several parts.
The adapter correlates fragments by the stream's part identity and establishes a stable response order.
A part has one start, ordered updates while open, and one close.
A complete part delivered atomically has the same meaning as its assembled equivalent.

```mermaid
stateDiagram-v2
    [*] --> Collecting
    Collecting --> Collecting: part or usage update
    Collecting --> Suspended: confirmed provider continuation
    Suspended --> Collecting: same generation resumes
    Collecting --> Complete: valid response boundary
    Collecting --> Interrupted: cancellation or stream failure
    Complete --> Committed: driver accepts response
    Complete --> Interrupted: truncation or preemption before acceptance
    Interrupted --> Prefix: eligible normalized content
    Interrupted --> Discarded: no eligible content
    Committed --> [*]
    Prefix --> [*]
    Discarded --> [*]
```

Only an accepted response opens Harness or output slots. Even a closed call part from a rejected,
truncated or preempted generation produces neither a dispatch nor a standard display call.
Provider-native activity can already have occurred. Preserve its evidence for reconciliation and
attribute all observed work under [usage accounting](14-usage-pricing-and-observability.md),
which defines overlapping counters and cumulative updates.

[Model streaming](04-models-providers-and-output.md) determines completion and error classification.
An interrupted response can retain a marked prefix of independently valid content. It excludes
unaccepted local calls and broken native groups and cannot satisfy a final output contract.

## Response and call identity

Every canonical response occurrence has an immutable `ResponseId` unique across the Thread lineage.
This includes responses without calls and retained incomplete prefixes.
A provider's response ID remains separate metadata. Repeated provider IDs cannot collapse two occurrences.

The lineage owner retains enough allocation evidence to reject reuse even after compaction or
removal of the visible response. Import checks both visible and retired identities. Continuation
preserves retained identities and allocates fresh ones for new occurrences.

`CallKey(response_id, ordinal)` identifies a call within its canonical response.
The ordinal is the zero-based position among call parts in emission order.
Text, reasoning, result parts, and argument updates consume no ordinal.
A provider-native call keeps its own kind and correlation even when interleaved with Harness calls.
The kind determines the settlement owner.

Order follows the response's declared part order, or first emission when the stream defines order by starts.
A call whose argument stream closes first can have a later ordinal.
Validation, task scheduling, approval order, and completion time cannot renumber calls.
Once referenced, a response transformation preserves its call keys or replaces the whole eligible unit.

| Emission | Part                                | Key       | Settlement owner  |
| -------- | ----------------------------------- | --------- | ----------------- |
| 1        | Text                                | None      | Answer projection |
| 2        | Function `read` starts              | `(r7, 0)` | Harness           |
| 3        | Function `read` starts              | `(r7, 1)` | Harness           |
| 4        | Arguments for the second call close | Unchanged | Harness           |
| 5        | Output call starts                  | `(r7, 2)` | Output contract   |
| 6        | Arguments for the first call close  | Unchanged | Harness           |

A provider call ID correlates wire parts within its applicable response.
A provider that requires unique IDs receives unambiguous IDs and matching returns.
If two incoming references cannot be distinguished, the adapter rejects the ambiguous pairing.
A repeated ID in a later response is independent of the earlier `CallKey`.

A proxy call retains the outer model-visible name and arguments.
The invocation record identifies the actual target and effective arguments separately.
Neither a proxy target name nor a provider string replaces the canonical key.
[Display adapters](15-ag-ui-stream-protocol-and-display.md) derive wire identities in their own scope.

## Complete tool batches

A response opens a batch for calls that require a Harness reply, including output calls.
A provider-owned call with a native result follows the provider group's integrity rules instead.
The Harness never redispatches provider-owned activity to complete a local batch.

Each open slot belongs to exactly one `CallKey`.
The Harness tracks settlement independently from the order in which results arrive.
A tool return or call-bound retry closes one slot. A general output retry closes none.
[Mixed batch settlement](04-models-providers-and-output.md#mixed-batch-settlement) assigns each
output call one selected, unused, suppressed or corrective reply. An output slot awaiting a
suspended sibling stays in that exact batch until disposition. The display projection uses the
same settled replies, including those attached to a terminal answer.

| Disposition                         | History consequence                                         |
| ----------------------------------- | ----------------------------------------------------------- |
| Returned or failed                  | Preserve the actual result or safe failure for the call     |
| Denied or skipped                   | Explain the disposition without claiming execution          |
| Correctable error                   | Pair the corrective reply with the original call            |
| Retained                            | Record the receipt as such when the tool contract allows it |
| Deferred                            | Preserve an open slot and the exact pending request         |
| Interrupted after possible dispatch | Preserve uncertainty and available execution evidence       |

A retained receipt can complete the conversational obligation to report acceptance.
The execution owner still owes an execution outcome.
A later result is a new correlated observation or input, never a second return for a closed slot.
An approval alone closes no execution-result slot.

Before the next ordinary primary request:

1. Match every reply to a call in the open response and verify its kind and identity.
2. Require one disposition for every required slot, with no duplicates or foreign replies.
3. Emit the reply group in call emission order, preserving each return's content order.
4. Place subsequent user input and steering after the group, even when accepted during execution.
5. Preserve any provider-required adjacency when rendering the group.

A paused history can end with a pending batch only alongside sufficient continuation evidence.
Completed siblings stay fixed while the pending slots are resolved.
A deferred result that conflicts with a completed slot invalidates the submission before any slot changes.
[Deferred tools](05-tools-permissions-and-deferred.md) defines the permitted resume evidence.

At an explicitly interrupted boundary, history normalization can state that no result was recorded
and the effect may have occurred. It retains any known operation identity for reconciliation.
This reply repairs conversational shape; [effect recovery](06-execution-ownership-and-effect-recovery.md)
remains authoritative for replay. A missing arbitrary historical return is an integrity error.

## History integrity and evolution

The Harness validates direction, part legality, provenance, identities, references, call linkage
and group completeness at import, restore, transformation and projection. Consumers see the
previous consistent history or the complete validated replacement.

| History frontier                                                                 | Next legal action                                                                      |
| -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Empty history                                                                    | Start with an input allowed by the definition                                          |
| Complete groups, including consecutive requests or independent completed answers | Continue in semantic order; project only if the route preserves that order             |
| Open call batch or provider suspension                                           | Restore with exact pending evidence and settle or resume the original obligation first |
| Explicitly interrupted boundary                                                  | Normalize the prefix and reconcile outstanding work before continuing                  |
| Orphan or duplicate reply, reused ID, unexplained gap or invalid required data   | Reject before dispatch or replacement                                                  |

A request cannot skip an outstanding reply group. Adjacent responses require independent legal
boundaries; a provider adapter may fold roles only when provenance and all obligations survive.

A provider request is a derived view. Role folding, wire ID adaptation, schema lowering,
and exact provider repair leave the original semantic messages untouched.
A failed projection publishes no altered canonical history.
A display transcript lacks the private and causal data required to serve as a checkpoint.

[Context management](07-checkpoints-context-and-compaction.md) can replace eligible history with a summary.
A retained call and its required replies form a unit. Pending input, unresolved effects,
and required provider attachments survive according to their own retention rules.
A generated summary identifies its source as a transformation, never as a user decision or tool result.

Unknown optional annotations can pass through their declared opaque namespace.
Readers reject unknown required parts, unsupported byte forms and unrecognized settlements.
A migration preserves stable identities, content order, origin restrictions, and pending obligations.
Cancellation during migration leaves the original state usable.

## Conformance vectors

1. **Direction.** A tool returns text beginning with a system instruction marker.
   The next request contains tool content with the original key and no new instruction.
2. **Binary round trip.** An inline image is externalized and restored.
   Its bytes, media type, and position match; a corrupt blob rejects the candidate without fallback.
3. **Origin switch.** Two accounts use the same public model name.
   The second receives compatible public text and no private reasoning, signature, or account-bound file ID.
4. **Interleaved calls.** The second `read` above completes first.
   Its reply still occupies `(r7, 1)` and follows `(r7, 0)` in the next request.
5. **Reused provider ID.** Two responses emit `call_1` before and after a checkpoint.
   A result for the earlier response cannot settle the newer call.
6. **Mixed settlement.** One call returns, one awaits approval, and steering arrives.
   Resume keeps the first return and places steering after both replies before the next request.
7. **Interrupted emission.** Text precedes an unfinished call when generation stops.
   The eligible prefix can survive, the call never dispatches, and prior usage remains visible.
8. **History replacement.** A compactor keeps a return while deleting its call.
   Validation rejects the replacement and leaves the complete predecessor available.
9. **Disclosure.** Two opaque values arrive together. Only the explicitly public encrypted value
   is eligible for unchanged display. The unlabeled one stays private even under a permissive UI.
10. **Closed provisional call.** A call closes before the response is preempted. It opens no
    pending slot or standard call sequence. Recorded provider activity still requires settlement.
11. **Retired identity.** Import a response with an ID removed by compaction. Reject reuse even
    when no visible message still carries that ID.
