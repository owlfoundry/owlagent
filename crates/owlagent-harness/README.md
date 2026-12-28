# owlagent-harness

The embeddable, process-local agent execution and coordination layer.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.

Build a reusable `Agent<D, O>` with `Agent::builder` or `AgentBuilder::new`. The builder freezes
instructions, model selection, output, cost policy, and the capability graph. `String` output defaults
to text. Other output types require one explicit contract.
Use `Agent::definition` for the type-erased view of the same contracts.

`RunBindings` supplies a Run's identity and live Host authority. For a typed Agent,
pass application dependencies with `agent.run(input).deps(value)`.
`RunConfiguration` records effective limits after intersecting definition, Host, parent,
and Run restrictions. Capability callbacks receive only their owner's state, scratch,
and declared resources. Enable the `testing` feature for `testing::TestRunContext`, which exercises
binding, entry, exit, and delivery without starting a model or dispatching a tool.

Await `agent.run(input).host(bindings)` for the result or call `.stream()` on that bound
invocation for events. Use `.embedded(host)` for a fresh, single-process Run.
The erased `AgentDefinition` exposes `stream_erased` and `run_erased` for Hosts that supply
dependencies in `RunBindings`. Stream creation binds synchronously; the first
poll starts execution on the current Tokio runtime. A drained stream emits one terminal item
with the outcome, `public_history`, per-Run `usage`, unresolved `pending_usage`, and an accepted output on completion. Collection
returns `StreamTruncated` only when it cannot receive that terminal. Dropping the owning
stream requests cancellation. Retain `usage_recovery()` before polling to inspect accounting
and cleanup after abandoning a stream.

Bind a `UsageDeltaReporter` or `UsageSnapshotReporter` for direct Host accounting; delta reporting takes
precedence when both are present. The driver reports locally recorded usage before its display
observation and retains unconfirmed evidence for reconciliation. A post-run session is offered
only on terminal delivery. Use `testing::TestHost` for in-memory admissions, holds and usage
reporting with the model crate's deterministic fixtures.

## OpenTelemetry

Enable `otel` to configure traces and metrics through `AgentBuilder::otel`. Both signals
are off by default and use only the providers passed in `otel::OtelConfig`. Production Hosts
must use non-blocking telemetry callbacks and bounded batch export. The Host owns the SDK,
sampling and exporter lifecycle; the harness uses only the OpenTelemetry API.

Capture is structure-only until the Host opts into individual sources in `otel::CapturePolicy`.
Use `RunBindings::with_otel_parent` for explicit parenting and `with_otel_content_limit` to
narrow content on a Run. An inline child inherits its delegating tool span. For an async child,
pass the `Delegate::otel_link` or `Resume::otel_link` from the operator request to
`RunBindings::with_otel_link` to start a new trace with a link. Link context is process-local;
keep it out of serialized plans and checkpoints.

## Subagents and ACP

Add a `subagents::ChildEdge` to `AgentBuilder::subagent_edge` to freeze a named child definition,
context projection, compatibility revisions, authority selector, and limit ceiling. Bind
`InlineHost` to expose foreground `delegate` and `resume_subagent`. The Host supplies fresh
credentials and authority; the harness narrows the child to explicitly borrowed environment
mounts and browser scopes. Inline approval resolves within the turn. A completed child result
includes an opaque reference to a complete nested frontier; the parent checkpoint owns durability.

Bind a `SubagentOperator` to expose independent Host-managed children. Plan admission and
completion are separate. The Host owns durable admission keys, child checkpoints, scheduling,
writer fences, and delivery. Parent cancellation and observation handoff do not stop accepted
children. Uncertain admission is reconciled against the original call identity.

The optional `acp` feature exposes the ACP v1 `Client` over a Host-supplied duplex stream or
Unix stdio. Use `open` to negotiate a fresh or retained session, and drain observations while
polling `prompt`. Bind callbacks and a prepared tool bridge to the specific prompt; extension
methods require an agreed profile. Always call `close` explicitly and retain the client if
cleanup remains outstanding. A failed prompt drain retires the connection. The stream-protocol
crate projects ACP observations for display without granting callback authority or revaluing
external usage.

## Steering and model recovery

Clone `RunStream::steering()` before the first poll to retain a `SteeringHandle`.
Submit a stable input key and submission ID with `Queued`, `BestEffortPreempt`, or
`StrictPreempt`. The returned receipt fixes the acceptance position and handoff action;
it does not confirm delivery to a model. Strict preemption requires a bound runtime and
waits for an eligible handoff. Best-effort can queue instead. The readiness budget covers
the whole offer, including hydration. The synchronous `before_accept` guard must not
perform I/O or re-enter the Harness.

After losing an acknowledgement, query `delivery` with the original source and submission
ID. Do not assign a new ID to bypass an uncertain result. `pending_inputs` remains available
after settlement, even without a checkpoint sink. A runtime release relinquishes only the
foreground wait and does not cancel the retained operation.

`RunBindings::with_model_recovery` opts into bounded, jittered recovery of primary model
failures. Output-token exhaustion requires separate opt-in. A typed transient cause is not
proof that a request was never dispatched. The driver only repeats a request with positive
non-dispatch evidence; otherwise it needs a safe fresh projection or the Host's verification
of the exact generation and its native effects. Unresolved evidence remains available for
reconciliation instead of authorizing a new dispatch.

## Checkpoint and restore

Bind a `BoundarySink`, `PublicationSelection`, and stable `CheckpointCompatibility` to
publish immutable candidates with a Host writer. Configure required acknowledgements by
`BoundaryKind` in `HostConfiguration`. The sink owns compare-and-swap and must distinguish
proof that a cut was not committed from an uncertain result. Retain `stream.checkpoint()`
(or use `result.checkpoint`) for sealed candidates and their individual publication status.
A candidate without a Host receipt is not proof of a durable commit. A sink requires stable
compatibility keys; a custom pricing policy also needs a revision to publish a resumable
provider suspension.

Bind a Run-level `StateBlobStore` for private byte dependencies. Without it, new private
values can be inline unless the Host requires external storage. Existing references must be
loaded and verified; an externalization failure never falls back to inline data. Diagnostics
without a sink leave new bytes inline unless external storage is required. Forced external
local diagnostics retire replaced pins. A Host can inspect `local_pin_cuts()` and release
remaining local pins with `retire_local()` without affecting durable or uncertain offers.

Use `agent.resume(request).host(bindings)` with a Host-selected cut, a successor writer,
and a live `RestoreAuthority`. Await the result or call `.stream()` for events.
Terminal cuts require pending or new input to start another model step. Supply accepted input newer than the cut as verified
`RestoreRequest::pending` evidence, not as new input. The original submission remains
queryable after hydration and delivery.

`CheckpointCandidate::without_input` creates a detached successor. It cannot remove live
input. The Host must prove the input was unobserved and atomically recheck that proof and
its writer fence through `BoundarySink::claim_withdrawal`. A lost acknowledgement is
reconciled on the same successor; it is not permission to try another cut or submit the
withdrawn input again.

Provider suspension requires `RestoreRequest::resume_usage` and authoritative reattachment
of the original hold. Any queued input waits until the next legal request; the continued
generation does not admit a new call. Ordinary interrupted calls close in original reply order
after reconciliation. Previously stored replies and retained receipts take priority, and an
unrecoverable result becomes an interrupted reply without replaying the operation. Child
continuations remain outside this driver. Environment state restores only against Host-bound
mounts, after cut authorization and blob hydration.

## Execution ownership

A Host binds one `ThreadOrdering` for the Thread and an `EffectGate` for prepared operations.
The driver selects the exact `BeforeEffect` cut before asking the gate for a single-use
permission. A required cut must have a confirmed Host receipt. The target checks the live
permission, ownership lease, and cancellation at dispatch. A lost acknowledgement triggers
lookup of the original correlation, not a fresh dispatch.

Without a `ToolExecutionRuntime`, the Run owns the target scope and drains it on cancellation.
A bound runtime can accept transferable work, with an execution lease independent of the Run's
checkpoint writer. Its `release_or_result` operation selects one foreground reply. A retained
receipt satisfies the foreground wait; the Thread's explicit barriers still wait for the
original completion. `RunResult::execution_obligations` distinguishes retained work,
uncertain admission, and unowned effects. The Host can resolve or explicitly release a blocked
dependency without granting replay permission.

## Environments

Build a `MountCatalog` from Host-selected `EnvironmentMount` values, then pass it to
`RunBindings::bind_mounts`. The call returns the bound Run configuration and a separate
`EnvironmentController` for live mount, replacement, unmount and default selection. Register
`EnvironmentCapability` to expose available operations and a request-local workspace outline. Other
Capabilities receive a view only when they declare an Environment resource. An empty catalog
supports model-only Runs.

Absolute logical operands use the deepest component match across the entire catalog. The
matching alias, cwd and process reference must agree. Relative operands use the selected cwd.
Only an initial catalog with one mount gets an implicit default. Borrowed views require exact
mount IDs and their own default and action ceiling; hidden routes still shadow their parents.
Replacement retires the original incarnation, even under the same alias, and does not expand
borrowed views.

An admitted use opens the selected provider through one shared readiness flight. Requests waiting
on approval and requests denied in review leave it unopened. Shell review uses the failure policy
unless the Host supplies a safe command projection through `EnvironmentCapability`. Workspace outline
revisions reflect the visible targets and capabilities, not hidden catalog changes.

The effect gate and `BeforeEffect`
checkpoint receive the resolved target, generation and both roles of a copy. The effect permit
pins those routes together before native I/O. A deferred approval can resume only with matching
stable evidence and explicit Host continuity through `BoundarySink::deferred_environment_continuity`.
The Run snapshots validated provider-owned portable data in `HarnessState.environments` before
closing executions. Providers export inline payloads with declared blob references; the existing
checkpoint store can seal those payloads. A borrowed view does not export its parent's state.

`LocalEnvironmentSource` provides bounded Files and Shell using the Host process account. The Host supplies
an absolute native shell executable and its argument prefix. Restrictive egress settings reject
mounts that expose unrestricted local Shell. File operations check path components for symbolic
links and Windows reparse points; the Host must prevent concurrent untrusted changes to the
native directory layout. Logical routing is not an OS sandbox. `LocalEnvironmentSource` does not offer Ports,
Computer, process discovery or a provider-enforced hard deadline.

Without a runtime owner, an unfinished command returns a Run-local `process-*` reference.
Every borrowed Run has its own references and releases them on exit without closing the parent
execution. Process observations use non-consuming stdout and stderr byte offsets. A transferred
command instead returns the existing runtime's `exec-*` receipt. Accepted commands can pass
the effect gate after normal Run closure, but a changed route or revoked grant still blocks
dispatch. If the command inherits provider cleanup, the runtime waits for it within its cleanup
budget. The effect gate retains the native result separately from cleanup failures, which the
Host can drain through `EnvironmentController::take_cleanup_issues`.

`LocalEnvironmentSource` explicitly kills and reaps its direct child when stopped, and drains each stream
under a bounded deadline. Direct
child exit, stream EOF and process-tree cleanup are separate facts; descendant cleanup is
unverified.

### Envd execution

Enable `envd` and bind `environment::envd::EnvdEnvironmentSource` as an `EnvironmentSource`. Construct it with
`EnvdConfig` and a Host preparation callback that returns access to the configured EIP v1 Device.
The source opens and recovers Sessions for authorized mounts. The Host owns Device provisioning,
access, and recovery reference mapping.

### Existing Docker containers and E2B sandboxes

Enable `docker` or `e2b` independently in `owlagent-harness` or `owlagent`. Pass a
`DockerEnvironmentSource` or `E2bEnvironmentSource` to your environment mount. Supply the
Host-authorized full target ID, namespace, and generation before opening the mount:

| Source                                         | Namespace                  | Generation inputs                                    |
| ---------------------------------------------- | -------------------------- | ---------------------------------------------------- |
| `environment::docker::DockerEnvironmentSource` | Docker Engine `/info` `ID` | Container `State.StartedAt` and immutable `Image` ID |
| `environment::e2b::E2bEnvironmentSource`       | Sandbox `domain`           | Sandbox `startedAt` and `templateID`                 |

Use each source's `generation` function to normalize and combine its inputs. Docker connects
through Engine HTTP(S) v1.47, a Unix socket on Unix, or a named pipe on Windows. Use plaintext
HTTP only on trusted endpoints. E2B needs explicit trusted API and guest origins and a project API
key. Its sandbox must be running and explicitly report `lifecycle.autoResume: false`.

Configure an absolute POSIX root and cwd, plus at least one of a shell or file helper. Supply `NativeShell` to enable foreground Shell under
the target's existing user. Supply the absolute path of a trusted Python 3 executable to enable
Files and Copy; Shell alone does not require Python. File queries use bounded pages and literal
search; no-clobber moves require Linux `renameat2(RENAME_NOREPLACE)` support. Keep the scoped
directory layout under trusted ownership during file operations. The providers offer unrestricted
Shell egress, no hard execution deadline and no process handles. A transport timeout stops waiting;
it does not establish that the remote process stopped.

The adapters recheck the exact target before dispatch and do not allocate, start, resume, or stop
targets. Neither upstream start RPC has an atomic expected-generation precondition. The Host
must prevent concurrent restart or replacement during the authorization window. If a dispatched
operation loses terminal evidence or later detects target drift, a possible mutation is reported
as `UnknownEffect` and is not retried.

## Browsers

Enable the independent `browser` feature and register `BrowserCapability` with the
Harness. Bind a Host-built `BrowserCatalog` through `RunBindings::with_browsers`. A
`BrowserBinding` selects a `BrowserScope` on an explicit `Arc<BrowserRuntime>`. Reuse that
`Arc` only when aliases should share a physical browser and its human-control gate. A
single key is the implicit default; with multiple keys specify a default or select a key
on each call. Tool preparation and context projection do not open a browser connection.

`WebSocketBrowserSource` connects to a Host-authorized Chromium CDP endpoint. Implement
`BrowserSource` and `CdpTransport` for a different ordered JSON carrier. With `envd` enabled
as well, `browser::EnvdBrowserSource` bridges a Host-authorized EIP v1 CDP tunnel to the same runtime. The Host owns
endpoint trust, browser lifetime, and any native viewer. Call `BrowserRuntime::takeover`
and await the closed automation gate before allowing human input. Revoke viewer input
before calling `handback`. A tool can opt in to a bounded, interruptible handback wait if
its binding allows one; otherwise it returns immediately without dispatch.

Owned scopes close only their own tabs. A global scope can see borrowed tabs and owns
any tabs it creates. `BrowserScope::delegate` creates a narrower child scope without
transferring cleanup ownership. Run completion drops the Run's references, not the Host
scope. Use `BrowserScope::close` for actual cleanup. Element and screenshot handles
returned by a tool are first usable by the next model attempt and are not portable.

File inputs require a Host file policy. Browser-host paths must be authorized for the
receiving origin. Staged object mode validates export metadata before approval and reads
the bytes only after authorization. The Host retains the staging lease after possible
CDP dispatch, even when the reply is lost. Use `BrowserScope::release_upload` after
confirmed consumption or explicit revocation. Download reports contain activity metadata,
not browser-host file access.

See [Multi-browser and live desktop](https://github.com/owlfoundry/owlagent/blob/main/spec/11-multi-browser-and-live-desktop.md) for
the tool and authority contracts. Run the explicit native browser gate with:

```sh
OWLAGENT_CHROMIUM=/path/to/chromium cargo test --locked --no-default-features \
  -p owlagent-harness --features browser chromium_observe_act_and_retire_references -- --ignored
```

## Live Desktop

Enable `realtime` for Live Desktop over a duplex model session. Use the same adapter in
`ModelBinding::from_realtime` and `Agent::live` or `Agent::resume_live`. Set input and output
options on `LiveRunBuilder` before calling `.host(bindings)`. The Host supplies the display
share and authorized Environment input route. Browser bindings and desktop grants are separate.
The facade combination `realtime,stream-protocol` projects `OverlaySnapshot` values to
`owlagent.desktop.overlay` AG-UI `CUSTOM` events. Use `owlagent-stream-protocol` downstream for AG-UI 1.0 observation and resumable display
folding. The Harness runs and publishes checkpoints independently of display.

## MCP, CodeAct, and Host providers

Enable `mcp` for `McpCapability` and bind an `McpHost` to discover and invoke tools under the selected account. Enable `codeact` for `CodeActCapability` and supply a `CodeActRuntime` for restricted execution and admitted callbacks. The base `web` and `connector` modules expose Host provider interfaces. See the [integration guide](https://owlagent-docs.owlfoundry.org/guide/tools-and-connectors) for bindings and settlement.

## Model tools and structured output

Register a static `Tool<D>` with `AgentBuilder::tool`, or contribute a fresh set from a
`BoundToolset::prepare` using the current `RunView`. `ToolsetLayer` can filter registrations,
change their presentation, or reduce definition authority. Register the provider schema with a
typed local decoder and a handler. The decoder returns typed operands
and their effective JSON, including defaults, for authorization and checkpoint evidence. Tool
identity comes from the original source and name (or the managed ID); presentation can rename or
group a tool without changing its identity.

Each model request freezes the applicable targets, instructions, and output declarations. Direct
tools appear in that request. Grouped tools are exposed through five fixed controls to list,
discover, describe, or call a member. A directory cursor can cross requests while its directory
and query stay unchanged. The `call_tool` envelope stays in model history; the resolved member
owns permission, retry accounting, and effect evidence.

`ToolPermissions` chooses the target's permission before decoding. For `Review` decisions, bind a
`ModelToolReviewer` with `with_model_reviewer` to run an isolated generation on the authorized
unary model route, subject to normal usage limits and reporting. For code-based or external
review, bind a `ToolReviewer` with `with_tool_reviewer`. This option also works with realtime-only
bindings. If decoding changes the approved semantics, the driver checks effective coverage again
before dispatch.

Object export is opt-in per target and restricted to declared string slots and the owner's
`ObjectExport` binding. The driver checks catalog identity, export authorization, and the compact
argument byte budget before requesting a permit. It reads and verifies each referenced object at
most once per call, after a valid permit and before dispatch. Base64 is substituted only at the
handler boundary, after a final export authorization check; history and checkpoints retain
references and effect evidence.

Use `OutputSchema::Tools` for a structured answer. The driver settles function calls
in the same response before judging the first emitted output call, then closes each slot in
emission order. A function correction or blocking failure suppresses the output. A selected
output gets an acknowledgement in history; the typed value is delivered as the Run result.

## Deferred tools and external execution

Enable deferral with `HostConfiguration::deferred_tools_supported` and
`RunOverrides::deferred_tools = Some(true)`, and bind a checkpoint sink, compatible selection,
and restore authority. Inline children cannot suspend for deferred work. Runs without deferral
prune declaratively deferred targets; a dynamic approval or external request settles safely
without dispatch. `Tool::defer_when` classifies a local proposal before admission without I/O.

After the Host confirms the `Waiting` cut, a suspended `RunResult` exposes a
`DeferredToolRequests` batch. Approval arguments use the tool's trusted redactor; external
arguments are private unless the trusted `ExternalContract` supplies an explicit public
projection. The Host can read the exact private proposal in the checkpoint. Output candidates
wait with the batch, along with any completed siblings and their original receipts.

Resume with the exact selected cut and `RestoreRequest::deferred`. Send one typed answer,
approval decision, denial, or cancellation for every open request. An expired request accepts
only cancellation. The Harness checks the complete batch and affected routes before attempting
the Host claim. The sink's claim must atomically compare head, revision, writer epoch, and open
batch, verify current authority and replay evidence, and persist the exact normalized accepted
feedback. An observed duplicate receipt conveys no execution authority. On lost acknowledgement,
reconcile the original candidate. A fenced successor can take over an accepted cut without
resubmitting feedback. Usage starts fresh by default, or transfers under the claim when the Host
explicitly resumes it.

Use a trusted semantic version for deferred local implementations and for external validation
and projection. Implement `BoundarySink::deferred_incarnation` with evidence of the current
actual binding, not the display name. Approval is scoped permission, independent of replay
eligibility and any external result. Only an eligible approval may enter the normal effect
gate again. The permit rechecks current authority and expiry before any object payload read
and at dispatch. An external result fills the original slot through output policy; it never
invokes the local target. An approval cannot authorize local dispatch if the tool classifies
the approved arguments as an external request. When the group closes, an eligible output can complete the Run
without a new model generation.

Add `UserInteractionCapability` for structured questions and `ClientToolsCapability` for data-only client tools.
`UserInteractionCapability::new()` registers `ask_user_question` and `ask_user_question_async`;
use `.with_async(false)` to expose only the blocking tool without an execution runtime.
Return choices or multiline free text as `ExternalResult::Answer`.
`ClientToolsInput` replaces the full default list when overrides are enabled; an empty list
clears it. The Host's versioned `ExternalContract` validates arguments and return values
against the declaration. Blocking external targets occupy original call slots. Asynchronous
external targets require `ToolExecutionRuntime::supports_external` and return an immutable
receipt after Host admission. There is no transferred local task or completion barrier.
The runtime owns one terminal answer-or-cancel transition; a late answer cannot overwrite
the receipt in history, and closing the runtime leaves accepted external records intact.

## Request context, compaction, and forks

Bind `RequestContext` with `RunBindings::with_request_context` to capture a request-local view.
Bound Capabilities contribute through `BoundCapability::context`; the Harness assigns
instruction ownership from the bound contributor. Trusted blocks declare placement, cache stability, and
retention. Workspace outlines, file excerpts, working state, handoff, memory, and Skills render
as data. They do not become instructions or accumulate in the canonical history. A budget can
use a Host token estimator with an output reservation, or an independent character limit.

A `SkillSource` exposes authorized catalog metadata separately from selected reads. Bind an
exact `SkillSelection` for each selected source, ID, and revision or digest. Checkpoints retain
those references so a successor can reread the same resource with current authorization. A
similarly named resource cannot substitute for a denied, missing, or changed selection.

To compact a detached frontier, capture a `CompactionPatch` from a checkpoint and pass it on
`RestoreRequest::compaction`. `RunUse::ApplyCompaction` controls application. The
Harness compares a versioned verified prefix and its covered obligations, preserves the current
suffix, and records the installed frontier and patch basis in an idempotent receipt. A live
catalog dependency matched to the Thread's ordering state defers the proposal until the exact
runner has settled. Reconcile a lost cut acknowledgement using the original cut and patch receipt.

For independently routed background summaries, bind a `CompactionOperator` with a
`CompactionTarget`, model admission, and a usage reporter. Set the per-summary timeout on the operator. `RunUse::CompactionSummary` authorizes the dedicated text-only generation;
its usage is reported separately from primary generations. A verified primary and summary
window overflow can consume one lossy reconstruction for the blocked decision. The replacement
and allowance share a cut; a bound sink must acknowledge the lossy `ReadyForModel` boundary
before the next primary send. An exact provider input-count repair is a separate single retry
within the original attempt.

Allocate a `ForkTarget`, select its new writer, and call `CheckpointCandidate::fork` with scoped
source and target blob stores. The returned candidate is detached; the Host publishes it. Forks
retain complete history and supported passive children, reauthorize required blobs, and clear
Environments and live execution, writer, and accounting control throughout the tree. A
Capability codec whose payload embeds private locators supplies a `ForkNamespaceRebind` for its
explicit reference mappings. Finished release and effect receipts remain historical data only.
For an accepted asynchronous external request, supply `ForkStores::verify_external_settlement`
to verify that the original request was answered or cancelled. Acceptance alone leaves the fork
blocked.
