---
title: Manage long agent runs with background compaction
description: Bind a separate summarizer, preserve the active task and handle context limits without treating display history as a checkpoint.
---

# Context and compaction

Bind a separate summarization target for long Runs. The driver can condense a settled prefix in the background while preserving the active task, pending work, and the visible transcript.

## Bind a summarization target

Give the summarizer a Host-approved model route. Its generation uses independent admission and usage accounting. Bind it on Runs that may outgrow the serving model's effective context limit.

```rust
use owlagent::{CompactionOperator, CompactionTarget, ModelBinding, RunBindings};
use std::time::Duration;

fn compaction<'a>(host: RunBindings<'a>, summarizer: ModelBinding<'a>) -> RunBindings<'a> {
    host.with_compaction_operator(CompactionOperator::new(
        CompactionTarget::new(summarizer),
        Duration::from_secs(15),
    ))
}
```

## Know when the driver applies a summary

For text Runs, the driver can start one background summary at 90% of the effective context limit. At 95% it waits for an in-flight summary within the Run deadline. The driver installs the result before a later projection only if the captured prefix and its dependencies still match. Live Runs can also compact accumulated confirmed text and tool payloads.

The Host publishes the resulting execution continuation through its normal [checkpoint binding](./host-runs). Keep the [display continuation](./stream-and-display) separate so users can still see the original conversation.

## Recover from a provider context limit

When the serving provider confirms a context overflow and normal compaction also exceeds context, the driver can reconstruct a bounded continuation once for that blocked decision. `ContextRecoveryOptions` sets its character budget and can point to a private directory for retained history evidence. Preserve that directory under Host access controls. Pending input, deferred boundaries, and execution ownership survive recovery; historical tool text remains evidence for reconciliation.
