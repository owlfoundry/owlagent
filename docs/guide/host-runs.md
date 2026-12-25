---
title: Host runs, steering, and checkpoint recovery
description: Bind authority, publish Run checkpoints, and recover work safely through OwlAgent's Host interfaces.
---

# Host runs

**Feature:** Base. Supply `RunIdentity`, `ModelBinding`, a current-authority callback and a cancellation token to `RunBindings::new`. Bind per-owner resources with `with_input` or the dedicated binding method. Use `run` to collect a result or drain `stream` to the root terminal. The [quickstart](./getting-started) shows both entry points.

## Admit input and tool work

- Send Immediate Steering through the active Run's steering handle. An accepted input is recorded at the admission boundary and may take effect in a later request. The `before_accept` guard is synchronous; use it for the last Host policy check, without I/O. Queued input and current-turn steering have distinct settlement paths.
- Describe tool permission with `ToolPermissions`; use the approval or reviewer binding for the decisions you want to handle in-line. For deferred approval, persist the request and match resumed feedback to the exact published cut, frontier and request. Confirm the resulting tool disposition separately from the decision.
- Bind `ThreadOrdering` to the same Thread and `EffectGate` to the exact authorized operation. Bind `ToolExecutionRuntime` when a Tool may outlive the coordinating Run. A receipt transfers or proves ownership; use original-owner evidence to settle a retained effect, including an unknown outcome.

## Publish and restore

1. Capture `PublicationSelection` for the selected history and writer epoch. Bind a `BoundarySink`, compatible definition/output revisions via `CheckpointCompatibility`, and a private `StateBlobStore` via `with_checkpoint_store`.
2. Compare the cut to the current writer and frontier in one Host transaction. Commit it and return `PublicationReceipt::for_cut`. Reconcile an ambiguous write using its original cut identity and keep referenced bytes pinned while the outcome is open.
3. Start a successor with `stream_from` or `run_from`, a `RestoreRequest`, a current `RestoreAuthority`, and bindings for the successor. Reattach or reconcile admitted work before authorizing another dispatch. Observe the committed boundary and the outcome separately.

```mermaid
flowchart LR
    Input[Admitted input] --> Driver[Run driver]
    Driver --> Cut[Checkpoint candidate]
    Cut --> Sink[Host boundary sink]
    Sink --> Head[Committed cut and receipt]
    Head --> Successor[Authorized successor Run]
```

## Compact history deliberately

Install a `CompactionBinding` to build a compacted history at an eligible frontier. Commit the replacement against its `CompactionBasis`: the same captured scope and dependencies must still hold. Preserve retained effect evidence and required context; the Host can reject stale replacements and observe compaction as its own publication. Display continuations have a [separate journal](./stream-and-display).
