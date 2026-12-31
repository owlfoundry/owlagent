# Checkpoints, context, and compaction

The Harness captures a complete continuation at each producer boundary. The Host selects and
publishes the cuts that become durable. Restoration uses those cuts and current authority.

## Producer boundaries and durable selection

| Concern                         | Owner                                          |
| ------------------------------- | ---------------------------------------------- |
| Safe cut and canonical state    | `RunDriver`                                    |
| Candidate delivery to the Host  | `BoundarySink`                                 |
| Selection, publication, and CAS | Host                                           |
| Blob backing, access, and GC    | Host through `StateBlobStore`                  |
| Input incorporation evidence    | `RunDriver`, correlated by Host input identity |
| Execution and effect settlement | Execution owner and effect provider            |

A `CheckpointCandidate` binds a complete frontier to the Host's selected predecessor:

| Candidate field       | Meaning                                                                   |
| --------------------- | ------------------------------------------------------------------------- |
| `cut_id`              | Stable identity of the exact candidate for publication and reconciliation |
| `run_id`              | Run that produced this cut                                                |
| `lineage_id`          | Independently advancing continuation lineage                              |
| `predecessor_cut_id`  | Authorized starting cut, absent for an empty lineage                      |
| `base_revision`       | Host-provided revision at selection                                       |
| `writer_epoch`        | Host-provided publication fence                                           |
| `boundary_seq`        | Sequence scoped to lineage, producing Run and writer epoch                |
| `kind`                | Semantic `BoundaryKind`, not a display status                             |
| `observation_through` | Producer observation watermark captured with the cut                      |
| `state`               | Detached canonical `HarnessState` at the cut                              |
| `incorporated_inputs` | Exact accepted input identities incorporated through the cut              |
| `refs`                | Complete transitive continuation blob closure for `state`                 |

The candidate is immutable. The producer watermark correlates observations with the cut;
it establishes neither delivery nor effect completion.

### Boundary kinds

Each kind records the evidence below in addition to the common state. Only finalized parts enter
canonical history. An explicit obligation describes any work still open at the cut. A suspended
Run exposes its resumable obligations at `Waiting`; any later `Terminal` cut retains them.

| `BoundaryKind`  | Frontier and required evidence                                                                                                                             |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ReadyForModel` | Sealed canonical request, incorporated and pending input identities, compatible definition and next decision                                               |
| `BeforeEffect`  | Prepared target occurrence, proposal and decision, known execution and exact operation correlation before dispatch                                         |
| `Waiting`       | Pending batch, open slots, settled siblings, decisions and accepted feedback, or exact provider origin, continuation token and generation accounting scope |
| `Interrupted`   | Normalized prefix, pending inputs, known replies, open operations and reconciliation or barrier obligations                                                |
| `Terminal`      | Local outcome at capture, cleanup issues, pending input dispositions and references to outstanding work                                                    |

### Delivery policy

`BoundarySink` receives detached cuts independently of public stream delivery. The Host declares
which transitions require acknowledged publication. `latest_candidate()` returns the last emitted
cut for diagnosis; it neither forces a cut nor confirms publication.

| Sink outcome                         | Driver behavior                                                                                        |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------ |
| Acknowledged                         | Proceed past the protected boundary; `BeforeEffect` still requires a separate gate acknowledgement     |
| Optional decline or failure          | Report the disposition and continue under Host policy without claiming persistence                     |
| Required refusal or definite failure | Stop the dependent transition, preserve obligations and report failure                                 |
| Cancellation                         | Stop new work, settle the publication evidence and unwind under the cancellation policy                |
| Timeout or lost acknowledgement      | Treat publication as unknown unless non-commit is proven; block a required transition until reconciled |

If a required acknowledgement cannot be resolved within the deadline, close with the uncertainty
and original cut identity. A required `Terminal` publication failure prevents clean success;
retain any earlier primary failure or cancellation and record the publication issue. The local
[terminal event](03-run-driver-steering-and-recovery.md) reports the resulting disposition once.
A failed save cannot rewrite an emitted candidate or roll back a completed effect.

### Publication and retention

Checkpoints retain canonical media, not detached serving image markers. Resume uses the current
provider file authorization and recreates the serving projection; it cannot use a changed media
projection as the original suspended generation input.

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

Write and verify the state, companions and referenced blobs before publishing the new head.
Check the current writer fence and expected head atomically with selection:

- The first publication compares against the authorized empty head. A successor Run compares
  against its authorized `predecessor_cut_id` and expected revision under the current writer
  epoch. Its sequence starts independently of its predecessor's sequence.
- Within `(lineage_id, run_id, writer_epoch)`, `boundary_seq` strictly increases. A writer may
  advance a verified intermediate head of its own chain using the current expected revision.
  Keep the candidate's captured base and predecessor intact. A delayed lower sequence cannot
  replace a later head.
- An exact identity and payload duplicate is idempotent even after further advancement. Reusing
  a sequence in that scope with different content conflicts. A different writer or predecessor
  requires fresh selection and authorization.

A definite rejection leaves the current head intact. A lost acknowledgement can follow a
successful CAS. Inspect the authoritative head and retained publication evidence for the exact
cut, including an intermediate commit if the head has advanced. Without proof, retain the
unknown disposition. Never repeat an input or effect to recover a publication acknowledgement.

GC traces retained checkpoint closures and in-flight publication pins. Keep blobs and companions
reachable throughout the race. Reclaim only abandoned, unreferenced data.

Hosts can retain multiple cuts for diagnosis or history. Restoring an older cut is a separate
authorized choice; it does not discard newer effect or admission evidence. Pair previously
accepted external input with the chosen frontier using the Host's durable input records and
known incorporation, never by guessing from display text. A lost public stream and a lost
durable candidate are independent failures.

## Portable `HarnessState`

| Member                    | Portable meaning                                                                                               |
| ------------------------- | -------------------------------------------------------------------------------------------------------------- |
| Envelope version          | Outer contract independent of individual payload codecs                                                        |
| Thread ID                 | Stable identity of the canonical history being advanced                                                        |
| Canonical history         | Detached messages, finalized parts, and semantic provenance                                                    |
| Capability states         | Detached values namespaced by stable Capability ID and codec version                                           |
| `environment_states`      | Mount-name keyed, versioned, provider-owned portable target references                                         |
| Inline child state or ref | Detached child continuation and its transitive references                                                      |
| Pending accepted inputs   | Ordered identities and payloads not yet incorporated at the saved frontier                                     |
| Blob refs                 | Closure of required private continuation values                                                                |
| Behavior and obligations  | Compatible definition and output versions, saved batch, target associations, corrections and accepted feedback |
| Execution evidence        | Intent, operation and receipt references, ordering positions and outstanding barriers                          |
| Input lifecycle           | Accepted positions, incorporation identities, withdrawal and replay dispositions                               |
| Generation and usage      | Provider continuation requirements and the [usage snapshot](14-usage-pricing-and-observability.md)             |
| Context recovery          | Compaction receipts and the current recovery scope with consumed reconstruction allowance                      |

The envelope carries portable values and scoped references. Rebind executable code, credentials,
clients, resources and live waiters on restore. The Host retains leases, durable execution records
and admission claims. Environment state identifies a compatible target under new bindings;
mount construction follows current Host configuration.

Required cut evidence can live in the envelope or in immutable Host companion records. Bind each
companion reference to the same cut identity, lineage, version and integrity evidence. Verify
its authorization and contents before using the cut. A missing, mixed or incompatible required
record blocks restoration. Resolve newer admission and effect evidence separately under the
original correlations before allowing fresh dispatch.

Restore creates a new Run with fresh bindings and preserves the Thread identity. It validates
the supported envelope version and required fields before dispatch. Unknown compatible optional
envelope fields and unclaimed Capability namespaces stay opaque and survive round-trips. An
active Capability or provider must validate the version and payload it uses; an incompatible
required payload fails explicitly. Neither missing state nor a parse error generates a silent
replacement identity.

`fork()` allocates a new root Thread and lineage and fresh Thread identities for retained inline
children. Clear `environment_states` throughout the detached tree. A stored child may hydrate
lazily under its new identity. Reauthorize every required blob under the new scope.

Copy only compatible history and state. Closed receipts remain historical content without
execution control. Pending approvals, external requests, accepted but unincorporated inputs and
live provider continuations cannot transfer as executable obligations. Reject a fork that still
requires them; the Host can select an earlier complete frontier or reconcile first. The new
lineage starts with its own writer, accounting scope and admission records.

### `StateBlobStore`

The Host can externalize eligible `BytesValue` payloads and inline child continuation values
into the private checkpoint retention domain. A reference supplies opaque identity and expected
integrity/size evidence; load validates that evidence and current Host authorization before
restoration. Without a store, newly produced values stay inline where supported. A required
unavailable or invalid reference fails restoration; it is never rendered as empty bytes or
replaced with a user-visible object URL.

`StateBlobStore` retains by checkpoint reachability and Host policy. Hydration preserves provider
metadata. [Agent objects](12-memory-objects-and-media.md) have separate retention and permissions.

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

`declared` is the default. A mode governs only an unresolved ordinary call after reconciliation.

| Mode       | Unanswered restored ordinary call                                                     |
| ---------- | ------------------------------------------------------------------------------------- |
| `declared` | Consider fresh dispatch only where the prepared tool declares repetition acceptable   |
| `never`    | Close unresolved calls without fresh dispatch, preserving their known effect evidence |
| `always`   | Consider fresh dispatch without requiring the tool's declaration                      |

Consume recorded results and denials first under every mode. Reconcile admitted executions and
possible mutations with their original owners. Even `always` requires affirmative
[replay eligibility](06-execution-ownership-and-effect-recovery.md), current authorization and a
compatible prepared target. When dispatch is ineligible, close the interrupted slot truthfully
or preserve the exact waiting obligation. A fresh action uses its own operation correlation.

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

`without_input()` constructs a detached successor. It cannot retract an accepted input from a
live driver. The Host controls withdrawal before disclosure:

1. Fence the old writer, stop the affected attempt and establish that the input reached no model,
   summary or derived effect. Refuse on a possible send, unknown observation or conflicting writer.
2. Match exactly one semantic input by `(source, input_id)` in the selected lineage. Reject a
   missing or ambiguous match. Remove that input, its pending and replay entries and its entry in
   the successor's incorporation manifest. Preserve neighboring parts, replies and unrelated state.
3. Remove a now-empty request only when the resulting frontier remains valid. Revalidate the
   complete successor, including ordering, call groups, reference closure and dependent projections.
4. Select the successor with a fenced withdrawal disposition before allowing new dispatch. Keep
   the historical acceptance evidence and suppress later redelivery under that identity.

Failure leaves the selected state unchanged. Resolve an uncertain publication before permitting
either writer to proceed.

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

`ContextBlock` defaults to `BeforeInput`. An `Epilogue` block follows all parts in the trailing
model request. Both positions preserve projection sidecar indices and cache-ephemeral marking;
neither position changes the block's trust or persists it as canonical history.

Resolve trusted placements in declared authority order and use composition order for peers.
Reject incompatible claims to an exclusive position. Keep historical messages and tool groups
in causal order. Retrieved text, tools, skills and summaries stay data at their assigned position.
Regenerate overlays from currently authorized sources. A change before a cache breakpoint
invalidates that breakpoint and its dependent successors, leaving earlier compatible ones usable.

Reserve output capacity first. Drop obsolete overlays, then remove optional material in declared
lowest-priority-first order, dropping later peers first. Recompute the projection after each
reduction. If required material still exceeds the limit, use eligible compaction or fail before
disclosure. Never trim authored instructions, pending inputs or required call groups to fit.

### Operational context and skills

Capture portable working facts separately from their rendering. Keep current notices and
outlines bounded, and refer to inspectable records when a model needs more detail. Skill
discovery exposes a catalog without reading every skill or activating unrelated Environments.
Selected content is read through an authorized source, and its provenance distinguishes it from
a similarly named replacement. A cold start or compaction preserves selected content where
eligible or preserves an actionable identity/reread reference; it must not silently reinterpret
an unavailable or replaced source as the original. A source can require reread under current
authority before previously selected guidance is used.

[`ContextBreakdown`](14-usage-pricing-and-observability.md) reports projected text under
`text_characters_v1` using the accounting categories. Its counts measure characters, independently
of provider tokenization, media sizes and dispatch. Details attribute instruction blocks to their
capability or toolset, Skills to their source, and confirmed memory reads to their mount. A proxy
call attributes its arguments and result to the selected tool. Reasoning text contributes to the
conversation count; replay artifacts do not. The serialized report retains group totals and
admits the largest details in rotation across groups under a 24 KiB bound.

Raster preparation caches the exact bytes produced for matching image content, media type,
geometry, media limits and allowed output formats. A Run retains at most 32 entries and 32 MiB.
Cache hits reuse the prepared bytes; current disclosure and serving policy still apply on each
projection.

### Detached text replay

A Host may opt in to retain a process-local `SettledTextPrefix` from a successful unary Run with
an eligible text request and settled text answer. It omits tool declarations, reasoning, artifacts,
provider linkage and credentials. History containing tools or media does not qualify. The prefix
is not serialized into checkpoints and grants no authority to replay it.

Replay needs a fresh binding for the serving route, independent admission and metering. It sends
one text request with tool choice `none`, without tool execution, run continuation or history
publication. The Host controls disclosure and decides whether to use the returned suggestion.

## Atomic compaction

A `CompactionPatch` carries a lineage-scoped patch ID, prefix count in whole canonical messages,
versioned basis digest, semantic dependencies and replacement. Capture ends on a complete message
and batch boundary. Summary generation treats historical calls as data and runs under independent
model admission, usage and disclosure policy.

An explicit capability prefix fold uses the same settlement, authority, dependency and receipt
checks as a supplied patch. A between-step compaction action uses the Host's summary binding
when configured. Otherwise the driver builds a bounded local excerpt of historical data and
retains the current semantic input and latest reply group. It issues no extra model request.
Without a settled prefix the local action leaves history unchanged.

The digest version identifies the canonical encoding and digest algorithm shared by capture and
application. Compare ordered message and part kinds, exact identities, provenance, values, call
pairings, restricted groups and attachment associations. Preserve absent versus empty fields and
exact text. Verified inline and referenced bytes with the same content identity and length are
equivalent; storage locations and transient request overlays are outside the basis. Include
persistent instruction parts and their positions. A reader must support the recorded version
before it can apply a patch.

```mermaid
flowchart LR
    P[Canonical prefix and suffix] --> S[Detached basis and summary]
    S --> V{Prefix and dependencies still match?}
    V -->|Yes| A[Atomically replace prefix, preserve suffix]
    V -->|No| R[Retain original history]
    A --> C[Regenerate live context]
```

- Recompute the versioned prefix at application.
  A suffix-only append is compatible when the basis and dependencies still match. The digest
  establishes content equality, not authority.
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

| Patch disposition                      | Observable consequence                                                                  |
| -------------------------------------- | --------------------------------------------------------------------------------------- |
| Applied                                | Replace atomically and record patch identity, basis and resulting frontier              |
| Already applied                        | An exact repeated delivery observes the recorded outcome without editing the suffix     |
| Deferred                               | Preserve the proposal while a live catalog dependency blocks replacement; recheck later |
| Stale                                  | A prefix or dependency changed; retain history and require a fresh basis                |
| Rejected                               | Conflicting patch ID, unknown digest version or invalid replacement; retain history     |
| Failed or cancelled before application | Keep the original history and report the cause                                          |

After a successful history swap the driver emits `HistoryReplaced` and resets loop detection.
When a local budget check triggers compaction, rebuild the request against the new history,
including request-local edits addressed by canonical indices. The old indices are invalid.

The driver reports application separately from summary completion. The Host retains the
correlation and disposition through publication or retry, and retires a retained result only
with durable selection evidence. Losing the acknowledgement requires checking the selected
frontier and original patch receipt before applying again.

### Manual compaction

`ManualCompaction` selects a clean completed cut and requires fresh restore and writer authority,
a `BoundarySink`, and a metered summary binding or operator. It makes one summary attempt over
an eligible verified prefix, optionally with Host-provided summary guidance. The protected
suffix and incorporated input identities are retained. The action does not create a user turn,
publish an assistant reply, or fall back to lossy recovery. Failure does not publish a
replacement; success requires confirmation of one closed terminal cut. An unknown publication
is reconciled by its original cut identity rather than by repeating the operation.

### Background summaries

A Host can bind a detached `CompactionTarget` through a `CompactionOperator`. The target resolves
independently under the Run's route and egress authority. Each summary has its own `Compaction`
generation admission and usage contribution. After a text step at or above 90% of the effective
context limit, the operator may capture one closed prefix and start a background summary. Before
the next projection, install a completed result only if its prefix and dependencies still match.
At 95% or higher the next projection waits for an in-flight summary within the Run's deadline.
Concurrent suffixes, accepted steering and the display history retain their own ordering.
Stopping a Run cancels outstanding compaction without waiting for the provider; retain any
unresolved admission evidence for reconciliation.

### Context recovery and item count

A verified native context-window overflow starts a recovery scope for the current lineage and
blocked primary decision. Try normal compaction first. If no closed prefix exists, the summary
request also exceeds context, or the primary still overflows after a successful summary, build
one bounded, lossy continuation for that scope. An overflow from a
superseded route, an estimate or an unrelated provider error cannot trigger it.

The scope follows the decision through retries, route changes and Host takeover. Close it when
that decision advances through accepted generation or the Host definitively abandons it. A later
independent decision gets its own scope.

Mark admitted task and steering inputs on their canonical parts. The mechanical rebuild performs
no generation. It reserves the warning, retained evidence reference and resumption instructions,
then budgets for in-flight executions and steering newer than the latest task. When task
provenance is missing, keep eligible steering regardless of position. Reserve space for the
preceding assistant reply and recent evidence before clipping a large latest task. Spend any
remaining space on older task pairs. Present the chosen excerpts in chronological order. The default
budget is 24,000 characters, with a minimum of 2,048 and the patch's separate UTF-8 byte ceiling.
With `ContextRecoveryOptions`, a Host can choose the character budget and opt into a private retained text file with lines of at most 1,000 characters. Preserve
pending inputs, explicit deferred boundaries and execution ownership. Quoted historical calls
remain data. Report lost history independently of the recovery request.

Persist the consumed reconstruction allowance with the replacement, under the same recovery
scope across model attempts and authorized Host takeover. A subsequent verified overflow after
the lossy rebuild reports `context_recovery_exhausted`. A warning and bounded diagnostics identify
recovery explicitly; successful model continuation does not erase the loss.

A confirmed pre-stream HTTP 400 for top-level input-item count uses the single
[exact request repair](04-models-providers-and-output.md#exact-request-repair) allowance. Evict
only sent overlays explicitly marked stale and replaceable, from lowest priority to highest and
from latest to earliest within a priority. Count the remaining items after provider lowering.
Preserve required instructions, semantic inputs, complete tool groups and outstanding obligations.
Obtain fresh generation admission only for an effective change. If no safe change satisfies a
known limit, propagate the rejection. This path uses neither a summary nor the lossy budget.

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
11. **Sequence reset.** Continue from Run A's cut 90 with Run B's cut 1 under an authorized
    successor fence. Accept it, then accept B's cut 3. Reject B's delayed cut 2 and any changed
    payload under cut 3. An exact duplicate leaves the head unchanged.
12. **Lost acknowledgement.** Commit cut 4, lose its reply and advance to cut 5 under the same
    writer. Recover cut 4's publication from exact retained evidence without rolling back cut 5.
13. **Missing companion.** Drop the feedback record required by a `Waiting` cut. Restoration
    stops before any sibling dispatch. A failed required `BeforeEffect` save never opens the gate.
14. **Prefix equivalence.** Externalize the same verified bytes and append a complete suffix.
    Apply the original patch once. Replaying its identity leaves the suffix unchanged; changing
    a covered decision or provider attachment makes the patch stale.
15. **Withdrawal race.** If the old writer may already have disclosed the input, refuse removal.
    Otherwise select the validated successor and its withdrawal record together; no queue retry
    can insert the removed input again.
