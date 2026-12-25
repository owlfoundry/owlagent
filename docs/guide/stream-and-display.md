---
title: AG-UI 1.0 streams and resumable DisplayFold
description: Journal processed OwlAgent observations and restore a stable display from an authorized cut and its strict suffix.
---

# Stream and display

**Feature:** `stream-protocol`; add `acp` or `realtime` for their projections. The Host drains `Agent::stream` into `HarnessAguiStreamObserver::observe` and calls `finish` after the root terminal. For a single Run without descendants, `HarnessAguiObserver` is also available. Attach an `AguiEventProcessor` before observation to enforce audience visibility and redact allowed fields.

## Journal visible frames and associations

Give each processed durable frame its own contiguous journal number, even when one observation produces several frames. Persist each tool association beside its corresponding frame. Send transient events only to live viewers. The source watermark describes the Harness observations represented by the batch, while your journal number describes one delivered frame.

```mermaid
flowchart LR
    Run[Harness stream] --> Project[AG-UI observer and audience processor]
    Project --> Journal[Durable frames and associations]
    Project --> Live[Live transient delivery]
    Journal --> Fold[DisplayFold]
    Fold --> Items[Items and ordered patches]
```

## Resume one audience's display

1. Start `DisplayFold::new` with a `DisplayIdentity` covering the Thread, Run, producer incarnation, audience, processor version and retention policy. Apply numbered frames with `FramePosition::Durable` and their `FrameCorrelation`. The fold produces ordered `ItemPatch` changes with stable identities and ordinals.
2. Persist `snapshot()` and its journal watermark. On reconnect, create a fold for the same identity and call `resume(snapshot, expected)`. Use `ResumeExpected` from the Host's retained journal and content policy, not from values copied out of the supplied snapshot.
3. Feed only frames after the cut. The `full_host` fixture snapshots while a tool item is in progress and tests exact equality with an uninterrupted fold, including IDs, ordinals, status and content. Display recovery does not reexecute the Run.

For a new Run restoring deferred execution, pass prior unanswered associations with `with_prior_calls` so the audience sees the original tool IDs. Publish `PendingInteractions` separately as a full Host replacement, and route feedback to the MCP owner. The [execution checkpoint](./host-runs) remains independent of the display snapshot.
