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
A managed tool keeps its stable `tool_id`. Other local tools derive identity from the stable source and original name.
Ordinary source identities use `tool/<source-id>/<original-name>`; local MCP uses `mcp/<source-id>/<original-name>`.
Each variable segment is independently percent-encoded so a separator cannot change the namespace.
MCP requires a stable source ID. An unnamed ordinary source uses `native`.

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
2. Apply trusted declaration overrides and determine the effective `defer` property.
3. Remove declaratively deferred candidates when the Run lacks deferred support.
4. Validate the surviving ownership metadata, identities, and supersession relations.
5. Resolve supersession from the complete surviving candidate set.
6. Apply direct, proxy, and supported native discovery presentations.
7. Build any [CodeAct catalog](13-mcp-codeact-and-connectors.md) from this effective inventory.
8. Check final names, schemas, control collisions, policy support, and output declarations; freeze the surface.

The surface retains the exact source binding and target mapping behind each visible route.
The Model sees only the advertised schema projection.
A changed credential, revoked resource, or disconnected server can still stop dispatch.
A new source or renamed tool cannot enter an already advertised step.
A subsequent step prepares a fresh surface.

### Deferred support and supersession

`defer` describes a declaration that needs a supported pending-work path.
It is independent of lazy schema discovery and foreground wait release.
When unsupported, the Harness removes such tools and their now-inapplicable guidance before discovery.
A dynamically requested approval then resolves to denial; a dynamic external deferral resolves to failure.
The driver can continue with those replies without inventing a suspended Run.

A managed function can declare `superseded_by_tool_ids` with exact managed target IDs.
The resolution set contains all eligible managed functions after deferred filtering and before supersession.
A candidate is omitted when any declared replacement is in that set.
Every candidate uses the same set, independent of iteration order.

- A missing replacement has no effect. An unsupported deferred replacement cannot hide a usable function.
- A self-reference, duplicate managed ID, or cycle among present declarations fails preparation.
- For A replaced by B and B replaced by C, all three present leave only C.
- External, provider-native, output, and unmanaged tools neither declare nor satisfy these relations.
- A later denial or health failure never restores a superseded route in the same step.

Supersession simplifies a prepared inventory. It cannot resolve a name collision or choose a more permissive fallback.
Guidance specific to an omitted function disappears with it.

## ToolSearch

A proxy `ToolSearch` surface exposes stable controls over grouped members.
Ungrouped tools remain direct. Grouping changes presentation without creating another execution registry.
A selected source retains its original capability lifecycle, instructions, credentials, and Run binding.

| Default control    | Purpose                                                   |
| ------------------ | --------------------------------------------------------- |
| `list_tool_groups` | Enumerate available groups and counts                     |
| `list_tools`       | Page through members in canonical name order              |
| `discover_tools`   | Search the current directory, optionally within one group |
| `describe_tool`    | Return one complete eligible definition and its guidance  |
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

Overlapping selections, nested groups, duplicate pairs, conflicting descriptions, or control collisions fail preparation.
A partial group selection leaves unselected tools direct.
A configured group cannot activate an absent source or import a parent's tool inventory.
Search, listing, description, dispatch, and deferred feedback all use the same scoped directory.

### Discovery and forwarding

Discovery ranks exact local or canonical names first, then keyword matches with deterministic tie-breaking.
An explicit group filter applies before matching. A blank query browses the directory.
A page reports its representation, entries, total matches, and next offset or exhaustion.
Summary results omit full schemas. Full results contain complete definitions within the response budget.
An oversized definition produces an explicit size error instead of a truncated executable schema.

A well-formed miss reports unavailability and invites rediscovery on that surface.
It discloses no other surface's inventory, dispatches no target, and consumes no target retry allowance.
Malformed control input follows ordinary correction rules.

`call_tool` resolves a single target and invokes the normal pipeline with its original identity.
The proxy envelope and the target have distinct argument contracts and usage attribution.
The envelope is sequential in a model batch. Only the actual target enters the execution runtime.
It keeps its own sequencing, approval, timeout, output policy, and retry accounting.
A target error maps back to the outer call without spending a second correction allowance for the envelope.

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
    V -->|effective values covered| O[ObjectRef substitution]
    V -->|changed authority required| A
    V -->|invalid| R
    O --> D[Dispatch]
    O -->|inaccessible| R
    D --> F[Output policy]
    F --> C[Correlated reply]
    D -->|external result needed| E[Pending external request]
```

The Harness enforces this order for direct functions and actual local targets reached through wrappers.
An extension can contribute checks within a stage, never bypass a mandatory stage.
Provider-native tools and [output declarations](04-models-providers-and-output.md) follow their own settlement paths.
An external declaration reaches an external request boundary without a local function invocation.
A stage with no applicable transformation passes its input through; an external declaration alone
never requests server-side object expansion. A terminal external result still passes through output policy.

### Permissions and review

The front gate resolves the target and checks the relevant execution and disclosure permissions.
It uses the bounded call envelope, declared schema, requested arguments, and available passive scope facts.
A deny precedes custom argument validation, resource reads, object substitution, and dispatch.
A syntactically undecodable envelope cannot identify an executable invocation.

`ToolPermissions` selects exactly one rule: exact identity, longest matching namespace prefix ending in `.*` or `/*`,
then `*`, then the configured default. `inherit` resolves the tool's declared default.
The ordinary local default is `allow`. Resource grants and obligatory tool checks still apply.

| Mode     | Front-gate behavior                                                 |
| -------- | ------------------------------------------------------------------- |
| `allow`  | Continue without an added permission prompt                         |
| `deny`   | Return a denial without execution                                   |
| `ask`    | Require a correlated approval for the operation                     |
| `review` | Obtain the selected assessment and apply the configured risk policy |

Installing a reviewer alone does not select `review`.
MCP annotations influence inherited defaults only under explicit Host policy;
they never override a concrete permission rule or supply a resource grant.
Blocking external tools support admission or denial, not local execution review or local approval modes.
An incompatible declaration fails preparation.

A `ToolReviewer` assesses risk. The policy decides the consequence.
The request carries the actual identity, redacted arguments, schema, relevant task context,
source correlation, and bounded prior evidence. It excludes credential values, private reasoning,
raw unrelated history, live handles, and object bytes unavailable before authorization.
A nested call inherits the issuing response's provenance, independent of concurrently completing calls.

The assessment supplies an ordered risk level (`low`, `medium`, `high`, `extra_high`) and an optional bounded reason.
Review policy selects the most specific matching rule, using the same identity precedence as permissions.
Omitted fields inherit the global threshold and action. Risk at or above the threshold triggers denial or approval.
A lower assessment adds no restriction. A reviewer cannot override a denial or approve its own request.
A required reviewer that fails, times out, or cannot assess the complete required input follows the declared
failure policy without silently approving the operation. Reviewer inference has its own usage attribution.

Previous review facts can inform a later assessment. They never serve as the current approval.
The Harness distinguishes a policy recommendation, a confirmed human decision, a dispatch observation,
and an actual tool result. A string saying “approved” establishes none of them.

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

An override is a new proposal for policy purposes. It passes current checks even when attached to a positive decision.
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
A replacement that would reinterpret bytes as an unreviewed command or destination requires separate authority.
[Object and media access](12-memory-objects-and-media.md) owns transport, lifetime, and disclosure policy.

### Dispatch and sequencing

The dispatch boundary checks cancellation, remaining budgets, current target authority, and ownership.
A permission decision can become stale before the effect. The resource owner enforces the final operation grant.
The Harness invokes the selected Toolset once for the admitted execution and records known dispatch evidence.

Independent calls can run concurrently. A sequential call waits for earlier applicable work,
runs without later calls crossing it, and releases the barrier at its defined settlement boundary.
Releasing a foreground wait does not waive an execution owner's sequencing constraint.
The driver emits the complete reply group in model emission order.

Cancellation before dispatch prevents the operation. After possible dispatch it can leave effects unknown.
A lost reply, timeout, or failed conversion never implies permission to repeat the operation.
[Execution ownership](06-execution-ownership-and-effect-recovery.md) defines receipts, retained work,
reconciliation, and the evidence required for safe replay.

### Output policy

The Harness applies the target's return contract, disclosure policy, and size limits before admitting result content.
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
A function can defer dynamically; its original local target identity survives even when it awaits an external result.
A fully resolved inline decision needs no suspended Run.

Each entry preserves these associations:

- The canonical model `CallKey`, original name, and original arguments.
- The actual target call, target correlation, stable identity, kind, and source route.
- The requested operation, effective proposal where available, and required target-binding evidence.
- The pending category and the review or execution facts needed to interpret it.

A direct invocation and a forwarded invocation can coexist in one batch.
Host decisions and results identify the pending target within that batch.
History replies always close the original model slot. A target override never rewrites the proxy envelope.
A provider call string alone cannot identify a pending operation across responses.

An interrupt event can notify a Host. The authoritative suspended result and applicable Host publication
establish the pending request available for action. A partial stream cannot authorize external execution.
Completed siblings remain settled while the Host collects outstanding feedback.

### Three independent decisions

| Fact                | Question answered                                                            | Insufficient for                                    |
| ------------------- | ---------------------------------------------------------------------------- | --------------------------------------------------- |
| `ReplayEligibility` | Can this operation safely enter dispatch under the recorded effect evidence? | Human permission or proof of completion             |
| `ApprovalDecision`  | Did the authorized decision maker permit this exact proposal?                | Replay safety, current resource authority or result |
| `ExternalResult`    | What did the external owner report for this pending request?                 | Permission to invoke a local function               |

The execution owner establishes replay eligibility from effect evidence.
A positive approval cannot make an uncertain mutation replayable.
A denied approval settles that slot without dispatch. An approved, eligible local call re-enters current policy.
An external result settles the corresponding obligation without calling the target or proxy again.

Mutating Environment approval binds to the reviewed target, not merely its alias.
Within a Run, the target incarnation must still match.
Across Runs, a compatible stable target and fresh resource authorization are required.
A remounted alias cannot inherit the old grant.
[Environment operations](09-environments-and-operations.md) define route and target evidence.

A volatile browser page reference cannot survive suspension as authority for a later action.
An action requiring it uses inline review while valid or a fresh observation and a newly reviewed proposal.
[Browser scope](11-multi-browser-and-live-desktop.md) owns reference invalidation and human handback.

### DeferredToolResume

A deferred continuation starts a new Run with fresh bindings, the selected predecessor,
the authoritative pending batch, and the complete typed feedback for that batch.
The driver performs a whole-submission preflight before applying a result or dispatching approved work.

1. Match the originating response, open slots, original calls, target associations, and pending categories.
2. Reject duplicate, unknown, overlapping, missing, wrong-kind, or already settled feedback.
3. Compare the retained surface identity and required declarations with the newly prepared targets.
4. Check target scope, decision authority, operation eligibility, and external-result shape as applicable.
5. Accept the consistent feedback set once, then settle each obligation through its proper path.

A failed preflight changes no slot and dispatches no approved sibling.
The Host retains the authoritative surface or equivalent identity evidence where a name cannot prove compatibility.
A missing or changed target cannot be replaced by a same-named implementation.
An unsupported pending format needs explicit migration preserving the full association.

Acceptance of feedback is atomic; execution of several approved calls is not a transaction.
A later failure preserves every recorded result and effect.
Recovery uses the existing evidence before deciding what can still execute.
The driver prepares subsequent steps normally once the old batch closes.

## UserInteraction

`UserInteraction` supports structured questions with blocking and asynchronous delivery.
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

## ClientTools

`ClientTools` binds declarative client Toolsets under an explicitly enabled capability.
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

A Host without deferred support omits blocking declarations.
An asynchronous declaration requires its own execution binding and cannot stand in for an unsupported approval.
[Delegation](08-delegation-and-external-acp.md) governs inline children and externally operated Runs.

## Conformance Vectors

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
