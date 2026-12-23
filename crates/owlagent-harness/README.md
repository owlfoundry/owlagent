# owlagent-harness

The embeddable, process-local agent execution and coordination layer.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.

Build a reusable `Agent<D, O>` with `Agent::builder` or `HarnessBuilder::new`. The builder freezes
instructions, model selection, output, cost policy, and the capability graph. `String` output defaults
to text. Other output types require one explicit contract.
Use `Agent::definition` for the type-erased view of the same contracts.

`RunBindings` supplies a Run's identity, dependencies, and live Host authority.
`RunConfiguration` records effective limits after intersecting definition, Host, parent,
and Run restrictions. Capability callbacks receive only their owner's state, scratch,
and declared resources. Enable the `testing` feature for `testing::TestRunContext`, which exercises
binding, entry, exit, and delivery without starting a model or dispatching a tool.

Start a fresh Run with `Agent::stream` or `Agent::run`. Both use the same driver and output
contract. The erased `AgentDefinition` exposes `stream_erased` and `run_erased` for Hosts
that supply dependencies in `RunBindings`. Stream creation binds synchronously; the first
poll starts execution on the current Tokio runtime. A drained stream emits one terminal item
with the outcome, public history, local usage, and an accepted output on completion. Collection
returns `StreamTruncated` only when it cannot receive that terminal. Dropping the owning
stream requests cancellation. Retain `usage_recovery()` before polling to inspect accounting
and cleanup after abandoning a stream.

Bind a `UsageDeltaReporter` or `UsageReporter` for direct Host accounting; delta reporting takes
precedence when both are present. The driver reports locally recorded usage before its display
observation and retains unconfirmed evidence for reconciliation. A post-run session is offered
only on terminal delivery. Use `testing::TestHost` for in-memory admissions, holds and usage
reporting with the model crate's deterministic fixtures.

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

Use `Agent::stream_from` or `Agent::run_from` (or the erased equivalents) with a Host-selected
cut, a successor writer, and a live `RestoreAuthority`. Completed cuts require a new input.
Provider suspension requires `RestoreRequest::resume_usage` and authoritative reattachment
of the original hold. Any queued input waits until the next legal request; the continued
generation does not admit a new call. Ordinary interrupted calls close in original reply order
after reconciliation. Previously stored replies and retained receipts take priority, and an
unrecoverable result becomes an interrupted reply without replaying the operation. Deferred
batches, child continuations, and Environment restoration remain outside this driver.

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
original completion. `HarnessRunResult::execution_obligations` distinguishes retained work,
uncertain admission, and unowned effects. The Host can resolve or explicitly release a blocked
dependency without granting replay permission.

## Model tools and structured output

Register a static `Tool<D>` with `HarnessBuilder::tool`, or contribute a fresh set from a
Capability's `prepare_tools` callback using its entered `AgentContext` and immutable step facts. Register
the provider schema with a typed local decoder and a handler. The decoder returns typed operands
and their effective JSON, including defaults, for authorization and checkpoint evidence. Tool
identity comes from the original source and name (or the managed ID); presentation can rename or
group a tool without changing its identity.

Each model request freezes the applicable targets, instructions, and output declarations. Direct
tools appear in that request. Grouped tools are exposed through five fixed controls to list,
discover, describe, or call a member. A directory cursor can cross requests while its directory
and query stay unchanged. The `call_tool` envelope stays in model history; the resolved member
owns permission, retry accounting, and effect evidence.

`ToolPermissions` chooses the target's permission before decoding. A Host can bind a
`ToolReviewer` for inline `Review` decisions using the authorized model route. Review runs on
isolated input with its own generation and normal usage limits and reporting. If decoding changes
the approved semantics, the driver checks effective coverage again before dispatch. Deferred
execution is not yet supported: a Run override that enables it is rejected, declarative deferrals
are pruned, and unresolved approval or external waits settle as safe results.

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
