---
title: Host runs, steering, and checkpoint recovery
description: Bind authority, publish Run checkpoints, and recover work safely through OwlAgent's Host interfaces.
---

# Host runs

Accept another instruction while a run is active, then resume from a committed checkpoint. No optional features are required. Start with [RunBindings](./getting-started), a private `StateBlobStore`, and a host implementation of `BoundarySink`.

## Bind authority and resources

Start with `RunBindings::new` from the [multi-tenant example](./getting-started). Supply the thread's ordering coordinator and an effect gate that tracks tool claims and outcomes. Use a stable request ID for host-side deduplication:

```rust
use owlagent::RunInput;

let input = RunInput::keyed_text("api", request_id, prompt);
let bindings = bindings
    .replace_host_configuration(tenant_policy)
    .with_execution_guards(ordering, gate);
```

`replace_host_configuration` replaces the entire host policy, including budgets and admission requirements. Set `HostConfiguration::require_generation_admission` to require the gate supplied by `with_generation_admission`. Use `restrict_host_limits` to narrow limits alone. For capabilities with typed inputs, call `bindings.with_capability_input(&capability, input)` as in [MCP and CodeAct](./tools-and-connectors).

## Admit input to a running agent

Capture the history scope, writer epoch, and base revision in `selection`. Supply the definition and output revisions in `compatibility`. Keep polling the stream in the run task while a separate input task calls `submit` with a `SteeringAdmission` and `SteeringOptions`.

```rust
use owlagent::CheckpointBinding;

let bindings = bindings.with_checkpoint(CheckpointBinding::new(selection, compatibility, sink, store));
let stream = agent.run(input).host(bindings).stream();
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

let request = RestoreRequest::new(committed_cut).with_input(next_input);
let bindings = successor.with_restore_authority(restore_authority);
let result = agent.resume(request).host(bindings).await?;
```

Call `result.into_output()` for a completed value. A suspended, failed, cancelled, or output-less run returns `IntoOutputError`. Inspect `result().view()` on that error to distinguish deferred tools from provider suspension, then use `into_result()` to recover usage and continuation evidence.

::: danger An uncertain tool effect
An approval permits work; it does not establish completion. Reconcile with the original `ToolExecutionRuntime` and `EffectGate` before dispatching again. Keep deferred feedback tied to the exact published request and frontier.
:::

Compare the [complete sink implementation](https://github.com/owlfoundry/owlagent/blob/main/crates/owlagent/tests/hosted_flow.rs). Next: [test the prepared model request](./models-and-testing).
