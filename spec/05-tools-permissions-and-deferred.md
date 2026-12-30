# Tools, permissions, and deferred work

A `Toolset` contributes the tools available to one Agent step.
The Harness resolves a single immutable `PreparedSurface` and uses it for advertisement, discovery,
policy, execution, and settlement of that step's calls.
The actual target keeps its identity and execution constraints through every presentation.

## Tool kinds and identity

| Kind                    | Execution owner                                 | Model-facing settlement                                     |
| ----------------------- | ----------------------------------------------- | ----------------------------------------------------------- |
| Local function          | Registered Toolset or its bound execution owner | Result, safe failure, corrective reply or permitted receipt |
| Approval-gated function | Same local owner after a valid decision         | Denial, approved execution result or pending approval       |
| External tool           | Authorized client or Host integration           | Correlated external result or pending request               |
| Provider-native tool    | Serving provider                                | Provider-native activity group                              |
| Output tool             | Agent output contract                           | Candidate disposition                                       |
| Discovery control       | Harness presentation                            | Bounded directory result or forwarded invocation            |

`ToolIdentity` names a registered target for policy and routing.
Managed tools keep their stable `tool_id`. Other local tools use `tool/<source-id>/<original-name>`
or, for local MCP, `mcp/<source-id>/<original-name>`.
Encode each nonempty segment separately from its exact UTF-8 bytes. Preserve ASCII letters,
digits and `-._~`; encode every other byte as `%` plus two uppercase hex digits. Thus `/`, `%`
and `*` become `%2F`, `%25` and `%2A`. Compare canonical strings without decoding separators,
case folding or Unicode normalization. MCP requires a stable source ID. An unnamed ordinary
source uses `native`.

A display rename, group, or provider prefix preserves identity.
The trusted registration supplies policy metadata, ownership, and effect declarations.
Arguments, server descriptions, and client metadata cannot set those fields.
Two effective targets cannot share a policy identity or an ambiguous model-facing name.

[Canonical history](01-messages-content-and-history.md) gives the model call a `CallKey`.
A forwarded invocation also records the actual target call and its stable identity.
A direct call has the same model and target invocation. A proxy allocates distinct target correlation.
Every result retains the association needed to settle the original model call.

## Preparing a step

Each bound Toolset prepares its candidates against the same step context.
A candidate declares its name, description, input contract, kind, source, and applicable policy metadata.
It can supply a return schema, scoped instructions, scheduling requirements, and execution constraints.
A Toolset cannot depend on an incomplete view of siblings prepared earlier in the same step.

`ToolSurface` resolves all candidates before exposing a `PreparedSurface`:

1. Collect current declarations from the bound sources, including capabilities activated for this step.
2. Apply trusted declaration overrides, then run `ToolsetLayer` transforms over the combined inventory.
3. Remove declaratively deferred candidates when the Run lacks deferred support.
4. Validate the surviving ownership metadata, identities, and supersession relations.
5. Resolve supersession from the complete surviving candidate set.
6. Apply direct, proxy, and supported native discovery presentations.
7. Build any [CodeAct catalog](13-mcp-codeact-and-connectors.md) from this effective inventory.
8. Check final names, schemas, controls, policy support and output declarations.

Freeze the source and target mapping behind each advertised schema until that step ends.
Current grants or a disconnect can still stop dispatch. Prepare a new surface for the next step.

Static registrations, `BoundToolset` contributions and local MCP catalogs share one `Inventory`.
Each `TargetHandle` addresses a retained registration in this preparation only. A layer can filter,
prefix, rename, set metadata, group tools, select deferred loading, add a return schema, restrict
visibility or require approval. Removing a target invalidates its handle for later layers. These
operations preserve the original owner, canonical identity and handler. `ToolAdapter` validates
owned arguments into an invocation that the driver dispatches behind the same effect gate as a
typed function. The Host supplies transport leases. `EmbeddedHost::allow_local` authorizes a dynamic
local handler by owner and original name before presentation changes; it grants no remote authority.

### Definition authority

`DefinitionAuthority` orders `None`, `User`, `Operator`. A source sets the ceiling; each layer can
only lower it. This controls which definitions the model can see as callable schemas independently
of permission to execute. Direct declarations and `ToolSearch` preserve a separate description.

Only Operator definitions can use direct, grouped, Live or CodeAct routes. Lower-authority local
functions appear as untrusted data next to one framework-defined `definition_gate`. Its closed
arguments are `tool_name` and `args_json`. Decode exactly one JSON object with unique keys and
resolve the visible name against the frozen gated directory. The target follows ordinary validation,
review, approval and effect admission. Neither a wrapper nor approval feedback can replace its
arguments. Resume compares the issuing name, authority and contract against the newly bound target
before accepting feedback. A changed route needs a new proposal.

The driver reserves one `tool_calls` unit per ordinary call, including nested tool callbacks. A gate
and its target reserve two units atomically before dispatch. Checkpoints retain the count; resuming
an approved occurrence spends no second reservation. Correction limits remain independent.

### Deferred support and supersession

`defer` means the tool needs a pending-work path, independently of discovery or wait release.
Remove unsupported declarations and their guidance before discovery. For dynamic requests:

| Scope                                                   | Unresolved request                                                                   |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| Run supporting deferral                                 | Preserve a pending approval or external request                                      |
| Run without deferral                                    | Deny a dynamic approval; fail a dynamic external request                             |
| [Inline child](08-delegation-and-external-acp.md)       | Disable suspension; unexpected child deferral becomes a bounded child failure        |
| [Nested CodeAct call](13-mcp-codeact-and-connectors.md) | Resolve inline or fail the callback; the interpreter cannot suspend for a later turn |

A managed function can declare `superseded_by_tool_ids` with exact managed target IDs.
The resolution set contains all eligible managed functions after deferred filtering and before supersession.
A candidate is omitted when any declared replacement is in that set.
Every candidate uses the same set, independent of iteration order.

- A missing replacement has no effect. An unsupported deferred replacement cannot hide a usable function.
- A self-reference, duplicate managed ID, or cycle among present declarations fails preparation.
- For A replaced by B and B replaced by C, all three present leave only C.
- External, provider-native, output, and unmanaged tools neither declare nor satisfy these relations.
- A later denial or health failure never restores a superseded route in the same step.

Supersession cannot hide an ambiguous registration. Omit guidance tied to a removed function.

## ToolSearch

A proxy `ToolSearch` surface exposes stable controls over grouped members.
Ungrouped tools remain direct. Grouping changes presentation without creating another execution registry.
A selected source retains its original capability lifecycle, instructions, credentials, and Run binding.

| Default control    | Purpose                                                   |
| ------------------ | --------------------------------------------------------- |
| `list_tool_groups` | Enumerate available groups and counts                     |
| `list_tools`       | Page through members in canonical name order              |
| `discover_tools`   | Search the current directory, optionally within one group |
| `describe_tool`    | Inspect an eligible definition or a physical JSON Pointer |
| `call_tool`        | Forward one invocation by group, local name and arguments |

Control names are distinct tool identifiers. Schemas, descriptions, and generated instructions contain no
inventory-dependent enum, group description, or member list.
Discovery returns data; it never promotes discovered schemas into later requests.
A surface with no surviving members contributes no controls or guidance.

### Names and scope

A group identifier matches `[A-Za-z][A-Za-z0-9_-]{0,31}` and excludes `__`.
Its description contains non-whitespace text and at most 512 characters.
Several sources can share a group with one consistent description and distinct local names.
Each `(group, local_name)` belongs to one discovery scope.

The canonical grouped name replaces every underscore in the group with `_u`, appends `__`,
and appends the unchanged local name. Outer provider prefixing follows this transformation.
For example, `(a_, b)` becomes `a_u__b`, while `(a, _b)` becomes `a___b`.
The effective directory supplies the inverse mapping; callers need not guess a split point.

Reject overlap, nested groups, duplicate pairs, conflicting descriptions and control collisions.
A partial group selection leaves unselected tools direct.
A configured group cannot activate an absent source or import a parent's tool inventory.
Search, listing, description, dispatch, and deferred feedback all use the same scoped directory.

### Discovery and forwarding

Apply the group filter first. Rank exact local or canonical names ahead of keyword matches.
Within a rank, sort by canonical grouped name in ascending UTF-8 byte order. A blank query
browses all eligible entries in that order.

A page identifies the prepared directory, query, filter and representation. Its zero-based
offset counts entries in that result, not bytes. Report total matches and the next unreturned
offset or exhaustion. The end offset yields an empty final page. Reject negative, out-of-range
or stale offsets; a changed directory requires a fresh query. Return bounded summaries or whole
definitions. If the next definition cannot fit even on an empty page, report a size error.

`describe_tool(group, name)` returns a complete eligible definition when it fits. Its optional
`pointer` follows strict RFC 6901 over the physical JSON, including `/schema/properties/...`
and `/guidance/0`; it never resolves a reference. If the selected object or array does not fit,
return an index of child pointers. If a selected string does not fit, return a text page whose
`offset` counts Unicode scalar values. Follow `next_offset` with the returned `scope`; the scope
selects the frozen directory, target, pointer and kind of page. The compact JSON response,
including framing and escapes, fits 32 KiB or the smaller callback allowance. A page that cannot
advance fails with a size error.

Render summaries and definitions from a redacted copy before selecting any pointer. Preserve
schema property and definition names. Hide authority-bearing literals in local definitions
reachable through references from sensitive schema nodes, including transitive references.
The redactor reads only the supplied schema document, hiding literal values through nested
schemas and redacting Bearer values in text. Dispatch uses the original prepared schema.

A well-formed miss invites rediscovery in the current scope without dispatch or a target retry
charge. Malformed control input follows ordinary correction rules.

`call_tool` resolves a single target and invokes the normal pipeline with its original identity.
The proxy envelope and the target have distinct argument contracts and usage attribution.
The envelope is sequential in a model batch. At top level only the target enters the execution
runtime. Inside CodeAct the outer runner retains ownership. The target keeps its own sequencing,
approval, timeout, output policy and retry accounting. A target error maps to the outer call
without a second correction charge.

A provider's native tool search can coexist for a disjoint ungrouped inventory.
A grouped member cannot simultaneously be directly callable or advertised through native search.
Native discovery of a local function still routes through the local pipeline.
Provider-executed tools, output declarations, runner tools, and discovery controls cannot be proxy members.
A grouped MCP target requires a local binding, never an implicit provider-native fallback.

## Fixed execution pipeline

```mermaid
flowchart TD
    S[PreparedSurface] --> P[Permissions and review]
    P -->|admissible input| V[Validation]
    P -->|deny| R[Reply without dispatch]
    P -->|wait| A[Pending approval]
    A -->|decision| P
    V -->|effective values covered| O[ObjectRef substitution]
    V -->|changed authority required| A
    V -->|invalid| R
    O --> D[Dispatch]
    O -->|inaccessible| R
    D --> F[Output policy]
    F --> C[Correlated reply]
    D -->|external result needed| E[Pending external request]
    E -->|validated feedback| F
```

The Harness enforces this order for direct functions and actual local targets reached through wrappers.
An extension can contribute checks within a stage, never bypass a mandatory stage.
Native tools and [output declarations](04-models-providers-and-output.md) have separate settlement paths.
An external declaration reaches an external request boundary without a local function invocation.
A stage with no applicable transformation passes its input through; an external declaration alone
never requests server-side object expansion. A terminal external result still passes through output policy.

### Permissions and review

Resolve the real target from the bounded envelope, declared schema, requested arguments and
passive scope facts. An undecodable envelope cannot identify a dispatch. Deny before custom
validation, resource preparation or object reads. Once policy permits preparation, obtain the
minimum authorized target evidence needed for review, such as an incarnation, frame identity,
object digest and size. Metadata checks precede approval where required; privileged object bytes
remain unavailable until final coverage succeeds.

`ToolPermissions` selects exactly one rule, in order:

1. Exact, case-sensitive canonical identity.
2. Longest namespace prefix ending in `.*` or `/*`. Match the literal separator and a nonempty
   descendant on the encoded identity. A wildcard is special only in the rule's final position.
3. Global `*`, then the configured default.

`inherit` selects source policy directly, skipping broader rules. Ordinary local tools default to
`allow`. Resource grants and mandatory tool checks still apply.

| Mode     | Front-gate behavior                                                 |
| -------- | ------------------------------------------------------------------- |
| `allow`  | Continue without an added permission prompt                         |
| `deny`   | Return a denial without execution                                   |
| `ask`    | Require a correlated approval for the operation                     |
| `review` | Obtain the selected assessment and apply the configured risk policy |

Installing a reviewer alone leaves the selected mode unchanged. For local MCP, match the
original unprefixed native name in its canonical source identity. Apply the
[MCP annotation rules](13-mcp-codeact-and-connectors.md) only for inherited defaults under
explicit Host policy. A concrete permission rule wins. Blocking external tools support admission
or denial; incompatible local review or approval modes fail preparation.

A Host can supply a code-first `ToolReviewer` or a model-backed `ModelToolReviewer`. The former
returns a `Risk` and supplies a policy revision for deferred comparison. The policy decides the consequence.
The request carries the actual identity, redacted arguments, schema, relevant task context,
source correlation, and bounded prior evidence. It excludes credential values, private reasoning,
raw unrelated history, live handles, and object bytes unavailable before authorization.
A nested call inherits the issuing response's provenance, independent of concurrently completing calls.

An assessment supplies ordered risk (`low`, `medium`, `high`, `extra_high`) and an optional bounded reason.
Review policy selects the most specific matching rule, using the same identity precedence as permissions.
Omitted fields inherit global settings. Risk at or above the threshold triggers denial or approval.
A lower assessment adds no restriction. A reviewer cannot override a denial or approve its own request.
A required reviewer that fails, times out, or cannot assess the complete required input follows the declared
failure policy without silently approving the operation. Reviewer inference has its own usage attribution.

Previous assessments are context for review. A new approval requires a correlated decision
from an authorized party.

### Validation and effective arguments

The pipeline keeps the original model call, requested target arguments, approved overrides,
and final execution values distinguishable. It validates one effective argument set per proposed invocation.
A proxy's envelope validation does not validate the target's arguments.

1. Apply only an authorized override to the target arguments, leaving the original model call intact.
2. Validate the proposed set once with the target's schema and typed conversion rules.
3. Check the resulting values against the exact permission, review, and approval scope.
4. Require fresh authorization for any uncovered change before substitution or dispatch.

Validation is side-effect-free with respect to the operation and performs no privileged object read.
A default, coercion, alias resolution, or rewrite that changes the target, command, resource scope,
object selection, or other reviewed meaning cannot inherit approval for the earlier value.
A semantic no-op can retain its evidence. A changed proposal receives a new decision or denial.
The final coverage check uses the validated values without invoking a transforming validator twice.

Freeze the original model arguments and the proposal produced by `wrap_validate` separately.
Resume matches the original call and route, then rechecks the frozen proposal under current
policy without repeating a stateful transformation. A new authorized override passes through
`wrap_validate` before local validation; the claim preserves the transformed override. A definition
gate rejects overrides and argument changes.

An override requires current policy checks even when attached to a positive decision.
When review depends on a value available only after conversion, the front gate reserves that decision
and the coverage check obtains the assessment on the final proposal before any privileged read.
A failure returns a bounded correction or denial under the relevant retry budget.
A tool cannot bypass validation by claiming the arguments were already checked by a Model or client.

### ObjectRef substitution

Only declared substitutable fields can resolve an `ObjectRef`.
The effective operation must first pass permission, approval, review, validation, and reference-scope checks.
The object owner then authorizes the specific read and verifies availability and applicable size limits.
A text string outside a declared field remains text.

Substitution preserves the approved object identity and the expected value type.
A missing or denied object stops dispatch. Partial resolution never invokes a function with missing values.
Interpreting bytes as an unreviewed command or destination requires separate authority.
[Object and media access](12-memory-objects-and-media.md) owns transport, lifetime, and disclosure policy.

### Dispatch and sequencing

Recheck cancellation, remaining budgets, target authority and ownership at dispatch. A managed
effect crosses the [before-effect gate](06-execution-ownership-and-effect-recovery.md#before-effect-gate).
Invoke the selected Toolset once for the admitted execution and record known evidence.

Independent calls can run concurrently. A sequential call waits for earlier applicable work,
runs without later calls crossing it, and releases the barrier at its defined settlement boundary.
Releasing a foreground wait does not waive an execution owner's sequencing constraint.
The driver emits the complete reply group in model emission order.

Cancellation before dispatch prevents the operation. After possible dispatch it can leave effects unknown.
A lost reply, timeout, or failed conversion never implies permission to repeat the operation.
[Execution ownership](06-execution-ownership-and-effect-recovery.md) defines receipts, retained work,
reconciliation, and the evidence required for safe replay.

### Output policy

Apply the target's return contract, disclosure policy and size limits before admitting content.
It preserves typed status, authorized attachments, and known execution identity.
A large value follows its declared rejection, bounded presentation, or object-admission policy.
A truncated preview identifies the omission; it cannot pose as a complete structured value.

A tool-reported failure differs from failure to deliver its result.
A policy rejection after execution records the execution disposition and a safe explanation.
A retained receipt names the owner and the pending work, without claiming a successful effect.
Late evidence belongs to that execution and cannot create a second reply for the same closed call.

## DeferredToolRequests

A supported Run can suspend with `DeferredToolRequests` and matching continuation state.
The request batch separates pending approvals from pending external results.
A dynamically deferred function keeps its local target identity while awaiting an external result.
A fully resolved inline decision needs no suspended Run.

The authoritative suspended result and its required Host publication identify the actionable
batch. An interrupt observation alone cannot authorize external execution. For each open request,
retain the following evidence in the cut or a verified companion record:

| Association        | Required evidence                                                                                          |
| ------------------ | ---------------------------------------------------------------------------------------------------------- |
| Batch and slot     | Lineage, response, batch and request IDs, pending category and original model `CallKey`                    |
| Model presentation | Original name, arguments and proxy envelope when present                                                   |
| Actual invocation  | Scoped target occurrence, stable identity, source and version, route, kind and target binding              |
| Compatibility      | Input and output schemas, validator and policy identity or equivalent compatibility evidence               |
| Decision           | Requested and normalized proposal, authorized overrides, decision scope, expiry and receipt when available |
| Execution          | Known owner, execution and operation correlations, intent and outcome receipts                             |

Keep completed siblings, corrections and unresolved output candidates with the batch. A direct
call and a forwarded call can coexist. Feedback addresses the specific pending target; its reply
closes the original model slot without changing the proxy envelope.

### Three independent decisions

| Fact                | Question answered                                                            | Insufficient for                                    |
| ------------------- | ---------------------------------------------------------------------------- | --------------------------------------------------- |
| `ReplayEligibility` | Can this operation safely enter dispatch under the recorded effect evidence? | Human permission or proof of completion             |
| `ApprovalDecision`  | Did the authorized decision maker permit this exact proposal?                | Replay safety, current resource authority or result |
| `ExternalResult`    | What did the external owner report for this pending request?                 | Permission to invoke a local function               |

The execution owner determines replay eligibility. A denial closes the original approval slot
without dispatch. An eligible approval re-enters current policy: reuse the authorized decision
for the same covered proposal rather than asking again. A changed proposal, target or policy
requiring new coverage gets a fresh request identity or a denial. Approval cannot make an
uncertain mutation replayable. An external result closes the original slot through output policy
without invoking the local target or proxy again.

A decision is valid only for its recorded scope and lifetime. Cancellation closes that pending
request; expiry prevents acceptance of a positive answer. Late feedback cannot reopen it. For
already dispatched work, cancellation and actual effects remain separate recorded facts.

- [Environment mutations](09-environments-and-operations.md#target-bound-approval) bind to the
  exact reviewed target and operands. Across Runs, require verified durable continuity and fresh
  authority or obtain a new decision.
- [Browser actions](11-multi-browser-and-live-desktop.md) use inline review while volatile
  references remain valid, or fresh observation and a newly reviewed proposal after suspension.

### DeferredToolResume

A deferred continuation starts a new Run with fresh bindings and the selected predecessor.
The Host submits complete typed feedback for that pending batch. Validate the whole submission
before applying a single reply or dispatching an approved sibling:

1. Match the lineage, originating response, batch and request identities, open slots and target
   associations. Reject duplicate, missing, overlapping, wrong-kind, foreign or settled entries.
2. Compare each affected target with its retained declaration evidence. Require compatible
   source, route, kind, schema, validation, policy and result semantics. An unrelated directory
   change is harmless; a same-named replacement without compatibility evidence fails preflight.
3. Validate current decision authority, scope, expiry, external responder, result schema, size
   and attachment limits. Reject malformed or oversized submissions as a unit. Preserve evidence
   of external work: a rejected payload does not authorize another execution.
4. Check replay eligibility for proposed dispatch. Accept the complete feedback once under the
   Host's fenced batch claim, then settle each entry through its own path.

A failed preflight leaves every slot unchanged. An unsupported format requires migration of the
complete association. A durable Host compares the predecessor and open batch in one claim or
equivalent atomic transition. Concurrent contenders cannot both consume it. On a lost reply,
resolve the original claim and accepted payload: an identical submission observes its prior
result; a conflict fails. Unresolved ownership blocks replacement dispatch.

`Deny` and `DenyWithReason` both settle the original call as denied without dispatch.
`DenyWithReason` accepts nonblank UTF-8 text up to 4,096 bytes. The text is untrusted
content of the correlated tool return, not a user message or the machine-readable denial code.

After acceptance, execute approved work under the
[effect gate](06-execution-ownership-and-effect-recovery.md#before-effect-gate).
A later failure preserves every consumed decision, sibling result and operation record. Resume
from those facts. Complete [mixed output settlement](04-models-providers-and-output.md#mixed-batch-settlement)
before preparing another primary request.

### Client turns and interrupts

| Host interaction                      | [AG-UI projection](15-ag-ui-stream-protocol-and-display.md) | Follow-up                                              |
| ------------------------------------- | ----------------------------------------------------------- | ------------------------------------------------------ |
| Ordinary frontend tool turn           | `RUN_FINISHED` with `success`                               | Correlated result in the next `RunAgentInput.messages` |
| Suspended approval or external result | `RUN_FINISHED` with `interrupt`                             | One `RunAgentInput.resume` entry per interrupt ID      |

A `DeferredToolRequests` batch follows the interrupt path. A mixed batch of approvals and
blocking external results preserves both categories and every completed sibling. `resolved`
carries typed feedback for verification; it grants no permission by itself. Expired interrupts
accept only `cancelled`.

Ordinary frontend turns and true interrupts require distinct terminal outcomes. Arrange separate
turns or choose blocking external delivery before admission. Reject an inseparable mix under
[turn mapping](15-ag-ui-stream-protocol-and-display.md#turn-mapping-and-preflight) without
reclassifying a call or discarding its original obligation.

## UserInteractionCapability

`UserInteractionCapability` supports structured questions with blocking and asynchronous delivery.
Both forms validate question text, choices, selection rules, and optional free-form answers.
Whitespace normalization precedes nonblank and uniqueness checks for question text and option labels.
An invalid question reaches the Model as a correction, never the Host as pending work.

| Tool                      | Admission                                        | Result                                                    |
| ------------------------- | ------------------------------------------------ | --------------------------------------------------------- |
| `ask_user_question`       | Blocking external question with deferred support | Correlated answer or explicit failure before continuation |
| `ask_user_question_async` | Host accepts a pending external execution        | Receipt now; answer or terminal disposition later         |

A blocking question occupies the original call slot until answered or otherwise settled.
An asynchronous question requires a bound execution runtime and a Host record before receipt delivery.
The Run can continue independent work. An unanswered preference remains unknown.
A later answer cannot supply permission for a different tool or overwrite the receipt in history.

## ClientToolsCapability

`ClientToolsCapability` binds declarative client Toolsets under an explicitly enabled capability.
The definition supplies defaults and an override policy. An absent attachment keeps those defaults.
A permitted Run attachment replaces the complete list; an empty list clears it.
An attachment without the capability or with overrides disabled fails binding.

The effective list is fixed for the Run. A child requires its own enabled definition and authorized binding.
Client declarations contain stable source IDs, names, descriptions, object schemas, delivery mode,
and bounded public metadata. They carry no executable handler, credential, or trusted policy claim.

Blocking client tools create pending external requests.
The external executor validates arguments and applies its own authorization before effects.
An asynchronous declaration uses a managed admission function and the Host's external execution record.
Both modes retain the original client source and name behind any grouped presentation.
Neither a control event nor a receipt establishes client completion.

Asynchronous declarations require their own execution binding. [Delegation](08-delegation-and-external-acp.md)
controls child eligibility.

## Conformance vectors

1. **Pruning.** A is superseded by deferred B in a Run without deferred support.
   A survives. With support, B hides A even if a later call to B is denied.
2. **Proxy stability.** Adding a grouped member changes directory results but no control schema.
   `(a_, b)` and `(a, _b)` route to distinct targets; a missing group dispatches nothing.
3. **Early denial.** A denied tool receives a valid object reference.
   Neither the custom validator nor the object reader runs.
4. **Changed arguments.** Validation expands a default into a different destination.
   The earlier review cannot authorize it; no object read or dispatch precedes renewed coverage.
5. **Deferred association.** A proxy approval and a client result share a batch.
   A wrong-category submission applies neither. Valid feedback dispatches only the eligible approved target.
6. **Unknown effect.** A user approves again after a mutation lost its reply.
   The operation remains blocked until the execution owner establishes replay eligibility.
7. **Target change.** A new Run remounts an alias to another resource.
   The old mutation approval cannot transfer, even with the same visible name and schema.
8. **Async question.** The Host records a pending question and returns a receipt.
   A later answer supplies new evidence without changing the receipt or approving a separate operation.
9. **Rejected output.** A mutation completes but its return exceeds the permitted size.
   The result reports the rejection and preserves completion evidence without redispatch.
10. **Resume race.** Two workers submit the same feedback. Only one claim admits execution.
    Lose its acknowledgement and reconcile the claim; a conflicting answer cannot replace it.
11. **Mixed interrupt.** Answer an external request and cancel an expired approval. Reject a
    `resolved` entry for the expired ID. Valid feedback closes each original slot once.
12. **Directory and identity.** A source segment containing `/` remains one encoded segment.
    Equal-ranked results page in canonical order. Reject an offset from an incompatible surface.
13. **External preflight.** Supply a malformed or oversized external result alongside an approved
    mutation. Keep the external effect evidence and dispatch no sibling until feedback is valid.
