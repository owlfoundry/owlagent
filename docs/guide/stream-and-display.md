---
title: AG-UI 1.0 streams and resumable DisplayFold
description: Journal processed OwlAgent observations and restore a stable display from an authorized cut and its strict suffix.
---

# Stream and display

Rebuild a viewer's tool progress after reconnecting without running the tool twice. Enable `stream-protocol`. Supply a `DisplayIdentity`, a replay-stable `AguiEventProcessor` for this audience, and a host journal. The example uses `futures-util` to drain a text agent's stream.

## Project before storing

```rust
use futures_util::StreamExt;
use owlagent::stream_protocol::HarnessAguiStreamObserver;

let mut observer = HarnessAguiStreamObserver::new(
    display.thread.clone(), display.run.clone(),
).with_processor(audience);
let mut stream = agent.stream((), input, bindings, Default::default());
let (mut frames, mut calls) = (Vec::new(), Vec::new());
while let Some(item) = stream.next().await {
    let batch = observer.observe(&item)?;
    frames.extend(batch.durable);
    calls.extend(batch.associations);
}
observer.finish()?;
```

The vectors illustrate collection in memory. In a service, number each processed durable frame consecutively and persist its `FrameCorrelation` alongside it. Match `ToolCallStart` by tool call ID to the corresponding association. One observation may produce several frames; a source watermark cannot serve as their journal number. Deliver transient events only to live viewers.

```mermaid The observer filters for one audience before frames enter that audience's journal.
flowchart TD
    S[Run stream] --> A[Audience processor]
    A --> J[Durable journal]
    A --> L[Live only]
    J --> F[DisplayFold]
```

## Display structured tool dispositions

Read `metadata["owlagent.tool_outcome"]` on AG-UI `TOOL_CALL_RESULT` events. The field carries the disposition independently of the display text. `DisplayFold` projects it on the tool-call item:

| Tool disposition                                   | `owlagent.tool_outcome` | `ItemStatus` | `data.result_outcome` |
| -------------------------------------------------- | ----------------------- | ------------ | --------------------- |
| `Denied`: permission, review, or approval declined | `denied`                | `Failed`     | `denied`              |
| `Skipped`: the call did not run                    | `skipped`               | `Completed`  | `skipped`             |

Use both status and disposition to label a skipped call separately from a successful call. A later messages snapshot can replace the reply's content; the accepted disposition survives and a contradictory value is rejected. Full replay, snapshot recovery, and `StreamConsumer::messages()` agree on the disposition.

## Resume strictly after the snapshot

Use a `DisplayFold` that has applied the first `n` durable frames, numbered from 1. Save `prefix.snapshot()` with the journal watermark. On reconnect, reconstruct `expected: ResumeExpected` from trusted host data: identity, watermark, matching frame and correlation if retained, time, and content availability. Here `suffix` contains `(u64, Event, FrameCorrelation)` tuples starting at `n + 1`.

```rust
use owlagent::stream_protocol::display::{DisplayFold, FramePosition};

let snapshot = prefix.snapshot();
let mut restored = DisplayFold::new(display.clone());
restored.resume(snapshot, expected)?;
for (position, frame, correlation) in suffix {
    restored.apply(FramePosition::Durable(position), frame, &correlation)?;
}
```

Compare `restored.items()` to an uninterrupted fold. IDs, ordinals, status, and content should match even when a tool was in progress at the cut. Reject a mismatched audience, producer incarnation, processor version, or retention version. Never derive the expected identity from the submitted snapshot.

For deferred work in a successor run, use `with_prior_calls` to carry unanswered associations. `realtime` and `acp` add optional projections. Next: [restore execution from a host checkpoint](./host-runs).
