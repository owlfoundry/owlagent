# owlagent-harness

The embeddable, process-local agent execution and coordination layer.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.

Build a reusable `Agent<D, O>` with `HarnessBuilder`. The builder freezes instructions,
model selection rules, one output contract, one cost policy, and an ordered capability graph.
Use `Agent::definition` for the type-erased view of the same contracts.

`RunBindings` supplies a Run's identity, dependencies, and live Host authority.
`RunConfiguration` records effective limits after intersecting definition, Host, parent,
and Run restrictions. Capability callbacks receive only their owner's state, scratch,
and declared resources. Use `testing::TestRunContext` to exercise binding, entry, exit,
and delivery without starting a model or dispatching a tool.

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
generation does not admit a new call. Live tools and deferred batch/effect recovery are not
available in this driver.
