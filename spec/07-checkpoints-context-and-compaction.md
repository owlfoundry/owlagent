# Checkpoints, context, and compaction

The Harness produces detached, semantically complete cuts of a Run. The Host selects and
publishes durable continuations. Canonical history, provider request projection, and display
observations serve different consumers. A prefix can be safe to display and still be unsafe to
resume.

This chapter owns candidate publication, the continuation envelope, context layering, and
canonical history replacement.
[Messages, content, and history](01-messages-content-and-history.md) owns message integrity.
[Execution ownership and effect recovery](06-execution-ownership-and-effect-recovery.md) owns
effect evidence. [AG-UI stream protocol and display](15-ag-ui-stream-protocol-and-display.md)
owns display reconstruction.

## Producer boundaries and durable selection

| Concern                         | Owner                                          |
| ------------------------------- | ---------------------------------------------- |
| Safe cut and canonical state    | `RunDriver`                                    |
| Candidate delivery to the Host  | `BoundarySink`                                 |
| Selection, publication, and CAS | Host                                           |
| Blob backing, access, and GC    | Host through `StateBlobStore`                  |
| Input incorporation evidence    | `RunDriver`, correlated by Host input identity |
| Execution and effect settlement | Execution owner and effect provider            |

`BoundarySink` receives `CheckpointCandidate` values at explicit producer-side cuts. It is
independent of public stream polling and delivery. Dropping an observer does not grant authority
to publish an older cut or cause an otherwise running producer to skip its boundary policy. A
sink can decline to save an optional cut or return publication failure; the Host defines which
boundaries require an acknowledgement before proceeding. An effectful invocation still needs its
own gate acknowledgement.

| Candidate field       | Meaning                                                          |
| --------------------- | ---------------------------------------------------------------- |
| `run_id`              | Run that produced this cut                                       |
| `lineage`             | Independently advancing continuation lineage                     |
| `base_revision`       | Host-provided identity of the selected predecessor or head       |
| `writer_epoch`        | Host-provided fence for the current publisher                    |
| `boundary_seq`        | Strictly increasing cut sequence within this producing Run       |
| `kind`                | Semantic `BoundaryKind`, not a display status                    |
| `observation_through` | Producer observation watermark captured with the cut             |
| `state`               | Detached canonical `HarnessState` at the cut                     |
| `incorporated_inputs` | Exact accepted input identities incorporated through the cut     |
| `refs`                | Complete transitive continuation blob closure for `state`        |

The fields form one immutable candidate. The watermark is a correlation fact, not a display
delivery acknowledgement or proof that an effect completed. `boundary_seq` orders cuts and never
substitutes for the Host's revision or writer fence. A later `boundary_seq` from an obsolete
writer cannot publish over a successor.

### Boundary kinds

| `BoundaryKind`  | Captured frontier                                                            |
| --------------- | ---------------------------------------------------------------------------- |
| `ReadyForModel` | Canonical input/model boundary is sealed for the next request                |
| `BeforeEffect`  | Prepared invocation and continuation frontier before effectful dispatch      |
| `Waiting`       | A complete suspension boundary with exact outstanding obligations            |
| `Interrupted`   | Interruption settles the available canonical frontier and pending inputs     |
| `Terminal`      | Final canonical continuation state, with unresolved effects reported as such |

A cut includes closed history groups and explicitly identified outstanding obligations; it never
exposes an unfinished provider part as a finalized message. `Waiting` distinguishes a waiting
Run or exact deferred/tool obligation from a completed result. `Terminal` describes the Run, not
every retained execution, tool reply, or external delivery that outlives it.

`latest_candidate()` is a diagnostic pull of the last emitted candidate. It neither forces the
running producer to reach a fresh safe cut nor acknowledges storage. A Host that requires a cut
before admission, dispatch, or shutdown obtains it at the corresponding producer boundary and
records its own publication result.

### Publication and retention

```mermaid
flowchart TD
    A[Producer emits detached candidate] --> B[Validate lineage, revision, and fence]
    B --> C[Write and verify referenced blobs]
    C --> D{CAS selected head}
    D -->|Current writer and predecessor| E[New committed continuation]
    D -->|Stale or failed| F[Keep prior committed head]
    C --> G[Unreferenced blobs remain GC candidates]
    E --> H[Restore with fresh bindings]
```

A durable Host writes the state and every referenced blob before it makes the new head visible;
it checks the current revision and writer epoch again in the atomic head publication. A Host
can let a writer advance its own published head using the current expected revision, provided
that revision is the candidate's `base_revision` or a verified intermediate publication of the
same Run and epoch based on it. The new cut must advance `boundary_seq` past the current cut;
otherwise it is stale or an exact idempotent duplicate. The Host never mutates the candidate's
captured `base_revision`. A conflicting head or epoch requires reselection or recovery, not a
write with a fabricated predecessor.

A publish operation can be idempotent by exact candidate identity and payload. Lost publication
acknowledgement is resolved against the durable head, not by reapplying the underlying tool or
input. A stale, rejected, or interrupted publication leaves the previous head valid. GC traces
the closure of retained checkpoints and in-flight publication pins; it can reclaim abandoned,
unreferenced blobs without reading every nested child. Blob retention must bridge the entire
publish race.

Hosts can retain multiple cuts for diagnosis or history. Restoring an older cut is a separate
authorized choice; it does not discard newer effect or admission evidence. Pair previously
accepted external input with the chosen frontier using the Host's durable input records and
known incorporation, never by guessing from display text. A lost public stream and a lost
durable candidate are independent failures.

## Portable `HarnessState`

| Member                    | Portable meaning                                                           |
| ------------------------- | -------------------------------------------------------------------------- |
| Envelope version          | Outer contract independent of individual payload codecs                    |
| Thread ID                 | Stable identity of the canonical history being advanced                    |
| Canonical history         | Detached messages, finalized parts, and semantic provenance                |
| Capability states         | Detached values namespaced by stable Capability ID and codec version       |
| `environment_states`      | Mount-name keyed, versioned, provider-owned portable target references     |
| Inline child state or ref | Detached child continuation and its transitive references                  |
| Pending accepted inputs   | Ordered identities and payloads not yet incorporated at the saved frontier |
| Blob refs                 | Closure of required private continuation values                            |

The envelope carries no executable object, live tool, credential, provider client, Session
handle, approval waiter, queue implementation, durable execution record, or Host lease.
Environment state identifies a compatible target under new bindings; it never defines which
mounts to construct. Hosts can keep additional durable queues and deferred-result facts
alongside the envelope; the precise frontier still governs what can be consumed.

Restore creates a new Run with fresh bindings and preserves the Thread identity. It validates
the supported envelope version and required fields before dispatch. Unknown compatible optional
envelope fields and unclaimed Capability namespaces stay opaque and survive round-trips. An
active Capability or provider must validate the version and payload it uses; an incompatible
required payload fails explicitly. Neither missing state nor a parse error generates a silent
replacement identity.

`fork()` copies detached history and compatible state into a newly allocated root Thread and
lineage, with fresh Thread identities for every retained inline child. It clears
`environment_states` throughout the copied tree; a stored child may be forked lazily when
hydrated using its newly assigned identity. Parent/child snapshots and blob references remain
content, not authority. The fork does not receive Host execution ownership, async child
registrations, the source writer fence, or the ability to address old native handles. Historical
pending input preserved as content is not a new acceptance receipt from the source Thread.

### `StateBlobStore`

The Host can externalize eligible `BytesValue` payloads and inline child continuation values
into the private checkpoint retention domain. A reference supplies opaque identity and expected
integrity/size evidence; load validates that evidence and current Host authorization before
restoration. Without a store, newly produced values stay inline where supported. A required
unavailable or invalid reference fails restoration; it is never rendered as empty bytes or
replaced with a user-visible object URL.

`StateBlobStore` retains by checkpoint reachability and Host policy.
[Memory, objects, and media](12-memory-objects-and-media.md) owns `ObjectStore`, which admits
separate Agent-facing references and uses its own retention and authority. Identical bytes do
not make the references convertible and do not couple their deletion, promotion, delivery, or
access rules. Hydration reconstructs an eligible byte value without rewriting provider metadata.

## Restoring canonical history

1. Select and validate the detached state and complete its required hydration under current Host
   authority.
2. Apply an eligible `CompactionPatch` at the validated frontier, if one accompanies the
   continuation.
3. Reconcile current authored system instructions and normalize the interrupted or deferred
   frontier.
4. Resolve applicable accepted-input facts and previously recorded results under their exact
   identities. Apply current tool and target checks to any eligible unresolved invocation.
5. Rebuild live context projections and validate the provider request before dispatch.

### Interrupted frontiers

An interrupted response can retain emitted append-only text, finalized reasoning with its opaque
provenance, and complete portable parts that maintain the message contract. Unfinished thinking
or call arguments remain outside the checkpoint. Keep provider-native call/result groups only
when their canonical pairing survives. Token-truncated, unadmitted calls do not become ordinary
executable calls on restore; any independent provider-native effects remain subject to their own
evidence.

Preserve all recorded ordinary returns, including native corrections and handoff receipts. If an
interrupted ordinary batch has an unanswered call that cannot be recovered, close the
conversational boundary with a bounded failure identifying the missing result and applicable
effect uncertainty. Never synthesize a successful provider-native result. Keep a genuine waiting
or accepted deferred batch correlated to its exact outstanding calls until its accepted facts
are applied; do not overwrite them with a generic interrupted result.

### `ToolRecoveryMode`

| Mode       | Unanswered restored ordinary call                                                     |
| ---------- | ------------------------------------------------------------------------------------- |
| `declared` | Consider fresh dispatch only where the prepared tool declares repetition acceptable   |
| `never`    | Close unresolved calls without fresh dispatch, preserving their known effect evidence |
| `always`   | Consider fresh dispatch without requiring the tool's declaration                      |

These policies govern the restored pending call frontier. Known completions, admitted retained
executions, uncertain target-bound mutations awaiting reconciliation, and accepted deferred
results are handled first; `always` does not override
[effect recovery](06-execution-ownership-and-effect-recovery.md), authorization, or current
preparation. Accepted results and denials can be consumed under every mode. Old approval does
not confer fresh dispatch authority after restoration. A new approved action uses the current
exact target and its own correlation. The selected `HarnessState` remains immutable.

### Prompt and input reconciliation

Reconcile the authored system prefix with the current executable and Host bindings; keep
historical interaction order, semantic user provenance, and complete tool groups. Rewrite
neither historical user intent nor provider reasoning as system instructions. If the provider
keeps conversation or cached-content seeds, the effective request must represent the selected
canonical history; a discarded prefix cannot return through an old provider continuation.

The producer tracks accepted input until canonical incorporation. An incorporated input consumed
by compaction stays consumed. Pending accepted inputs stay ordered and resume once, using exact
identity and origin. A display echo, enqueue receipt, or processed transport item is not
incorporation evidence.

`without_input()` removes an exact source-tagged input and its replay entries from a detached
state before model observation, preserving other content in the same message, completed returns,
and unrelated state. The Host stops the affected attempt and selects the corrected state before
dispatch. It cannot use this operation after that input has been observed by a model,
summarized, or used to derive effects. Withdrawability therefore requires a Host gate before
observation, not cleanup after delivery.

## Request context projection

`InstructionBlock` captures instruction source and trusted placement separately from cache
stability. A trusted instruction can be dynamic; stable text can remain untrusted data. Cache
grouping never raises authority or moves text across a trust boundary. Stable blocks keep their
identity and ordering when semantically unchanged; modifications invalidate their relevant
provider cache shape under [Models, providers, and output](04-models-providers-and-output.md).

| Material             | Projection contract                                                    |
| -------------------- | ---------------------------------------------------------------------- |
| Authored instruction | Definition and Capability guidance in assigned authority order         |
| Trusted Host blocks  | Captured Host-selected instruction sources and placements              |
| `WorkingState`       | Bounded current notes, tasks, and relevant lifecycle hints             |
| `WorkspaceOutline`   | Bounded current workspace orientation and selectable resources         |
| `FileContext`        | Selected authorized references or file excerpts with provenance        |
| `Handoff`            | Explicit continuation summary and retained references                  |
| Skills               | Bounded catalog, selected reads, and retained guidance/reread identity |
| Invocation input     | Authored user or authenticated Host input with semantic origin         |

One ordered projection supplies the effective request. A dynamic snapshot can change between
requests without mutating durable authority. Content from retrieval, files, tools, skills, and
summaries cannot grant access, become credentials, or edit the current authority policy. Use
current source ownership and authorization when regenerating an overlay rather than blindly
replaying stale rendered text.

A Host can render a stable product baseline, Workspace instruction and goal text, scope-specific
guidance, and a bounded invocation delta in distinct blocks. OwlSpace Hosted Flow derives those
layers from its current authorized Workspace and delivery context. The Harness handles their
placement and cache needs without interpreting Board, Card, Channel, or Goal fields.

### Operational context and skills

Capture portable working facts separately from their rendering. Keep current notices and
outlines bounded, and refer to inspectable records when a model needs more detail. Skill
discovery exposes a catalog without reading every skill or activating unrelated Environments.
Selected content is read through an authorized source, and its provenance distinguishes it from
a similarly named replacement. A cold start or compaction preserves selected content where
eligible or preserves an actionable identity/reread reference; it must not silently reinterpret
an unavailable or replaced source as the original. A source can require reread under current
authority before previously selected guidance is used.

`ContextBreakdown` reports bounded projected text sizes under the method label
`text_characters_v1`. Separate material categories so consumers can locate major context
contributions without payload dumps. Characters are a diagnostic, not provider tokens, a media
byte count, or a guarantee that a request fits. A projection can be measurable without having
been dispatched or saved.

## Atomic compaction

`CompactionPatch` identifies a target lineage, canonical prefix count and digest, its semantic
dependencies, and a proposed replacement. Capture uses a complete prefix at message and batch
boundaries. Summary generation receives historical content as data and never dispatches its
historical tools. Its own model use follows current admission, budget, and observation policy.

```mermaid
flowchart LR
    P[Canonical prefix and suffix] --> S[Detached basis and summary]
    S --> V{Prefix and dependencies still match?}
    V -->|Yes| A[Atomically replace prefix, preserve suffix]
    V -->|No| R[Retain original history]
    A --> C[Regenerate live context]
```

- Compare the same canonical basis at capture and application. Count alone is insufficient. A
  digest attests to content, not authority. The comparison can exclude independently reconciled
  typed system blocks only under a defined invariant that preserves canonical position and all
  semantic non-system content.
- Verify semantic dependencies, including input provenance, tool-call pairing, live
  result/replay obligations, and required referenced content. A tool batch that straddles the
  candidate cutoff stays entirely in the suffix. Retain unresolved boundaries and authoritative
  execution references without replaying prior tool traffic.
- Keep the suffix exactly once and in original order. Replay semantic inputs from the replaced
  prefix only when required by the summary contract; suffix inputs and pending accepted input
  are not duplicated.
- Preserve compatible stable instruction prefix and cache breakpoints where possible; regenerate
  dynamic overlays, refresh stale discovery and retained runner state, and invalidate provider
  conversation seeds that would bypass the replacement.
- Defer replacement when an active runner holds live tool-catalog dependencies that would be
  invalidated. Recheck the patch basis after it settles. A completed background summary has no
  authority to edit the Run while those dependencies remain live.

Apply all changes as one canonical transition or leave history unchanged. Repeated delivery of
an already applied patch is a no-op for that published frontier. A Host receives the disposition
separately from summary completion and retires a retained compaction result only once it has the
appropriate durable selection evidence. Failure before replacement discards the attempt, not
conversation history.

### Context recovery and item count

A verified native context-window overflow takes the normal compaction path. If the applicable
normal compaction request also exceeds context, recovery can build one bounded, lossy
continuation for the logical recovery scope. An old model's overflow, an estimate, or an
unrelated provider error is insufficient. This path preserves current task identity, pending
inputs, exact deferred boundaries, and retained execution ownership. Quoted historical calls are
data, not dispatchable calls. Prefer the latest semantic input, corrections, and necessary
effect/retrieval references; report any lost history. If a Host preserves a readable transcript
separately, it remains historical evidence and not a checkpoint.

Persist the consumed reconstruction allowance with the replacement, under the same recovery
scope across model attempts and authorized Host takeover. A subsequent verified overflow can try
eligible normal compaction where allowed but cannot trigger another lossy rebuild for that
scope. Report exhaustion when the bounded path fails. A warning and bounded diagnostics identify
recovery explicitly; successful model continuation does not erase the loss.

A provider HTTP 400 for the top-level input-item count is a different request failure. The
request compatibility path can evict stale, replaceable overlays before retrying. Preserve
semantic inputs, authored instructions, complete tool groups, and outstanding obligations. This
changes the request projection, does not start an LLM summary, and does not consume the lossy
context recovery allowance. If permitted trimming does not suffice, surface the provider
rejection under its bounded repair policy.

## Conformance vectors

1. **Stale writer.** Writer A emits a higher sequence after writer B acquires a new epoch.
   Publication rejects A even when its referenced bytes are already present.
2. **Crash before head.** Blob writes finish but head publication does not. A reader still loads
   the prior complete state; orphan collection cannot delete its reachable blobs.
3. **Observation gap.** A public stream disconnects before a producer cut. The Host can still
   receive and publish that cut. A diagnostic pull does not create a newer safe cut.
4. **Fork of externalized child.** Root and inline child receive new Thread identities and empty
   Environment state. Their required content still hydrates; the fork cannot use a copied
   original execution handle.
5. **Interrupt with accepted result.** Restore one answered and one
   accepted-but-not-incorporated call while `never` is selected. Preserve the first, consume the
   second, and issue no fresh external mutation.
6. **Merged request withdrawal.** Remove one tagged input before observation. Keep the
   neighboring input and complete tool returns. Once observed, refuse to present the operation
   as a valid withdrawal.
7. **Authority and cache.** Stable retrieved text remains data after compaction. Updating a
   dynamically sourced Host instruction does not change a historical user part or revive an old
   provider prefix.
8. **Stale patch.** Change one canonical prefix operand or keep an unresolved crossing tool
   batch. The patch cannot partially apply. A valid later patch preserves the full suffix
   exactly once.
9. **Exhaustion across takeover.** Publish a lossy reconstruction, then restore it on a
   successor under the same recovery scope. A repeated overflow cannot trigger a second rebuild.
10. **Input count.** Classify a pre-stream HTTP 400 as input-item count, evict an obsolete
    overlay, and recompute the request without spending a compaction model call.
