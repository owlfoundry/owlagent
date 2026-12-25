---
title: Host runs, steering, and checkpoint recovery
description: Bind authority, publish Run checkpoints, and recover work safely through OwlAgent's Host interfaces.
---

# Host runs

Accept another instruction while a run is active, then resume from a committed checkpoint. No optional features are required. Start with [RunBindings](./getting-started), a private `StateBlobStore`, and a host implementation of `BoundarySink`.

## Admit input to a running agent

Capture the history scope, writer epoch, and base revision in `selection`. Supply the definition and output revisions in `compatibility`. Keep polling the stream in the run task while a separate input task calls `submit` with a `SteeringAdmission` and `SteeringOptions`.

```rust
let bindings = bindings
    .with_boundary_sink(sink)
    .with_publication_selection(selection)
    .with_checkpoint_compatibility(compatibility)
    .with_checkpoint_store(store);
let stream = agent.stream((), input, bindings, Default::default());
let steering = stream.steering();

// In the input task, while the run task drains `stream`:
let receipt = steering.submit(offer, options, before_accept).await?;
```

`before_accept` is the final synchronous policy check. It may reject the offer; it must not perform I/O or reenter the run. A receipt records admission. Look for delivery evidence before telling the user which model request saw the input.

## Commit a cut and continue

In `BoundarySink::publish`, check the current writer, selection, and frontier in the same transaction that stores the cut. Return `Publication::Committed(PublicationReceipt::for_cut(&cut, revision))` only after that revision commits. If the response is lost, use `BoundarySink::reconcile` on the original cut and retain its referenced blobs.

```mermaid The host commits a candidate before authorizing a successor.
flowchart TD
    C[Candidate] --> S[Host transaction]
    S --> R[Receipt]
    R --> N[Successor]
```

For a committed cut that can accept new input, prepare fresh `successor` bindings with compatible storage and a new writer selection. Supply current `RestoreAuthority`:

```rust
use owlagent::harness::checkpoint::RestoreRequest;

let mut request = RestoreRequest::new(committed_cut);
request.input = Some(next_input);
let bindings = successor.with_restore_authority(restore_authority);
let result = agent.run_from((), request, bindings, Default::default()).await?;
```

::: danger An uncertain tool effect
An approval permits work; it does not establish completion. Reconcile with the original `ToolExecutionRuntime` and `EffectGate` before dispatching again. Keep deferred feedback tied to the exact published request and frontier.
:::

Compare the [complete sink implementation](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs). Next: [test the prepared model request](./models-and-testing).
