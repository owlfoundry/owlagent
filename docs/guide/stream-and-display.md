---
title: AG-UI streams and resumable displays in Rust
description: Project OwlAgent run events by audience, journal durable frames, and restore a display after reconnecting.
---

# Stream and display

Use the `stream-protocol` feature to turn a Run into AG-UI 1.0 events for a chat or tool-progress UI. The Harness executes, `AguiObserver` projects and filters its events, and `DisplayFold` reduces the projected stream to display items and patches. The Host owns viewer authorization, durable storage, and delivery over its chosen transport.

## Project events before delivery

Use `AguiObserver::single_run` to show just the root Run. Use `AguiObserver::run_tree` when the audience should also see inline descendants. Install an `AguiEventProcessor` before observing the first event. Its policy should stay stable for the life of a journal: make visibility decisions per entity and use the content hooks to redact values that may be rendered.

The following example uses `futures-util` and receives a processor for the audience. The callbacks stand in for Host storage and delivery. Run the drain loop in a Host-owned task and keep it alive when an individual viewer disconnects. The task holds the `RunStream`; dropping it requests cancellation. `finish()` checks that the stream included a root terminal event.

```rust
use futures_util::StreamExt;
use owlagent::stream_protocol::{
    AguiEventProcessor, AguiObserver,
    correlation::CallAssociation,
    display::{DisplayIdentity, FrameCorrelation},
    wire::Event,
};
use owlagent::{Agent, RunBindings, RunInput};

type Failure = Box<dyn std::error::Error + Send + Sync>;

async fn drain(
    agent: &Agent,
    input: RunInput,
    bindings: RunBindings<'_>,
    display: &DisplayIdentity,
    audience: impl AguiEventProcessor + Send + Sync + 'static,
    mut append_batch: impl FnMut(
        Vec<(Event, FrameCorrelation)>,
        Vec<CallAssociation>,
    ) -> Result<(), Failure>,
    mut send_live: impl FnMut(Event),
) -> Result<(), Failure> {
    let mut observer = AguiObserver::run_tree(display.thread.clone(), display.run.clone())
        .with_processor(audience);
    let mut stream = agent.run(input).host(bindings).stream();
    while let Some(source_event) = stream.next().await {
        let batch = observer.observe(&source_event)?;
        let rows = batch
            .durable
            .into_iter()
            .map(|frame| {
                let call = match &frame {
                    Event::ToolCallStart { tool_call_id, .. } => batch
                        .associations
                        .iter()
                        .find(|entry| entry.tool_call_id == *tool_call_id)
                        .cloned(),
                    _ => None,
                };
                (
                    frame,
                    FrameCorrelation {
                        call,
                        ..Default::default()
                    },
                )
            })
            .collect();
        append_batch(rows, batch.associations)?;
        for event in batch.transient {
            send_live(event);
        }
    }
    observer.finish()?;
    Ok(())
}
```

`append_batch` is an application boundary: assign each durable frame the next contiguous position, initially `1`, and commit its event, correlation, and association records in one transaction. Release durable frames to viewers after commit. The snippet pairs ordinary tool openers with their `CallAssociation`; for fragments attach correlation to the completing slice, and use empty correlation on intermediate slices. Retain the source Run and call key as well as the wire call ID. The full `FrameCorrelation` can also carry a request key or scoped content references when your application uses them.

`batch.watermark` is a **source** event sequence. A single source event can produce several durable frames, each with its own **journal** position. Use journal positions for display replay.

`observe` advances the sequence before `append_batch` runs. Keep the pending batch inside `append_batch` while reconciling an uncertain commit and return `Ok` once the write is confirmed. Returning `Err` ends the loop and drops the stream; the observer cannot replay that source event.

Forward transient frames to viewers as best-effort updates. Examples are tool progress, browser human-control notices, and desktop overlays. If the fold consumes them, call `apply(FramePosition::Transient, event, &FrameCorrelation::default())`. Keep transient frames out of history and base the reconnect cut on the durable position.

```mermaid
flowchart LR
    R[Host-owned Run stream] --> A[Audience processor]
    A --> J[Durable journal]
    A --> L[Live updates]
    J --> F[Display fold and snapshots]
    F --> V[Viewer]
    L --> V
```

## Render tool dispositions

`TOOL_CALL_RESULT.metadata["owlagent.tool_outcome"]` carries a structured disposition. `DisplayFold` projects it to `data["result_outcome"]` on the tool item.

| Metadata  | Display `ItemStatus` | Suggested label                       |
| --------- | -------------------- | ------------------------------------- |
| `denied`  | `Failed`             | Denied by policy, review, or approval |
| `skipped` | `Completed`          | Skipped                               |

Read the structured field when labeling a completed item. A later messages snapshot may update rendered content while the accepted disposition stays attached to the call.

## Restore a viewer after a disconnect

Keep a `DisplayFold` per authorized view. Apply committed frames as `FramePosition::Durable(n)`; each successful application can return a patch. Save `prefix.snapshot()` at a known committed position, paired with that exact journal cut. `DisplayIdentity` binds the cut to the Thread, Run, producer incarnation, audience, processor version, and retention version.

On reconnect, look up the authorized view and its checkpoint in Host storage. Supply that identity and the stored watermark independently of the snapshot payload. The content validator should resolve the reference under the current audience and retention policy. This example starts with the first position after the saved cut.

```rust
use owlagent::stream_protocol::{
    display::{
        ContentAvailability, ContentRef, DisplayError, DisplayFold, DisplayIdentity,
        DisplaySnapshot, FrameCorrelation, FramePosition, ResumeExpected,
    },
    wire::{Event, Timestamp},
};

fn reconnect(
    identity: &DisplayIdentity,
    committed_position: Option<u64>,
    snapshot: DisplaySnapshot,
    now: Timestamp,
    content: &dyn Fn(&ContentRef) -> ContentAvailability,
    suffix: impl IntoIterator<Item = (u64, Event, FrameCorrelation)>,
) -> Result<DisplayFold, DisplayError> {
    let mut restored = DisplayFold::from_snapshot(
        snapshot,
        ResumeExpected {
            identity,
            watermark: committed_position,
            watermark_frame: None,
            now,
            content,
        },
    )?;
    for (position, event, correlation) in suffix {
        restored.apply(FramePosition::Durable(position), event, &correlation)?;
    }
    Ok(restored)
}
```

Read the suffix starting at `n + 1` (or `1` for an empty cut), catch up to the last committed position, then attach the viewer to new committed frames without a gap. `DisplayFold` checks continuity. If identity, evidence, or required content validation fails, obtain a fresh compatible cut or rebuild from the authorized journal. Optional unavailable content can be shown as an unavailable attachment. If a transport deliberately redelivers the watermark, supply the original event and correlation as `watermark_frame` so the fold can check exact redelivery against its bounded evidence.

For a long-lived display, call `DisplayFold::export_paged_snapshot` to share immutable sealed pages across exports and copy only the revisable tail. Persist the `PagedDisplaySnapshot` with its audience and journal cut; restore it with `DisplayFold::from_paged_snapshot` and the same `ResumeExpected` checks. Use `SealedDisplayPage::verify()` to check the range, digest and content manifest of an individual page. The complete cut still needs validation. A transport can use `into_snapshot` when it needs the flat representation.

## Continue an execution across Runs

Viewer reconnect uses `DisplayFold::resume`; deferred execution continues through [`Agent::resume`](./host-runs) with fresh Host bindings. Keep the Host's pending approval and input state alongside its execution record and reconnect that UI separately. A normal frontend tool turn supplies its messages through `RunAgentInput.messages`; a provider-only wait continues through the Host's provider integration.

To link a successor's display to an unanswered tool call, look up the associations already published to the same audience. Pass them to `AguiObserver::with_prior_calls` before the first observation so the result uses the original wire call ID. When a fresh successor fold receives the inherited result without a new opener, attach the original `FrameCorrelation.call` and the original published name in `FrameCorrelation.prior_call_name` at that result's journal position. The execution binding continues to carry the Host's actual tool authorization.

For SSE delivery and approval recovery, see the [multi-tenant service](./app-hosted-service).
