# owlagent-stream-protocol

Process-local AG-UI 1.0 wire types, stream validation, public Harness projection, and detached incremental display.

- Use `AguiObserver::single_run` for one Run or `AguiObserver::run_tree` for a Run and its inline descendants. Feed the ordered Harness stream into `observe` and use the returned associations to correlate tool calls by occurrence rather than provider label.
- Journal each audience's published call associations with the durable frames. When restoring a deferred Harness cut in a new Run, pass the prior unanswered associations to `with_prior_calls` before observing. A previously published call keeps its ID; an output first displayed at settlement receives an ID with its result.
- Install an `AguiEventProcessor` for the target audience before observing events. Persist or replay the returned durable frames, and deliver transient frames only to connected viewers. Assign one contiguous journal position to each returned durable frame, including every frame of a multi-frame batch. A source watermark is not a display watermark.
- Use `StreamConsumer` to validate and normalize incoming frames. Use `CustomEventAssembler` to reassemble custom fragments on the receiving side before processing their payloads. A terminal frame returns its Run’s incomplete assembly gaps alongside the frame; call `finish(producer, run)` when the host ends that scope without a terminal frame.
- Use `display::DisplayFold` with the numbered visible frames and their same-position correlations. It emits ordered `ItemPatch` changes for an `ItemList` replica. Deliver transients without a durable position.
- Persist `DisplayFold::snapshot()` only within its audience/producer/policy scope. On reconnect, pass the detached cut and the Host’s expected scope, journal watermark and reference validator to `resume`; continue strictly after the cut. Supply `PendingInteractions` separately as a full Host replacement; send feedback to the MCP owner.
- For long displays, `DisplayFold::export_paged_snapshot` shares sealed prefix pages and copies the active tail. Validate the paged snapshot and its audience and journal cut in `DisplayFold::from_paged_snapshot`.
- Enable `acp` to project external prompts or `realtime` to project Realtime transcripts and live overlay snapshots.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
