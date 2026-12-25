# owlagent-stream-protocol

Process-local AG-UI 1.0 wire types, stream validation, and public Harness observation projection.

- Use `HarnessAguiObserver` for one Run or `HarnessAguiStreamObserver` for a Run and its inline descendants. Feed the ordered Harness stream into `observe` and use the returned associations to correlate tool calls by occurrence rather than provider label.
- Journal each audience's published call associations with the durable frames. When restoring a deferred Harness cut in a new Run, pass the prior unanswered associations to `with_prior_calls` before observing. A previously published call keeps its ID; an output first displayed at settlement receives an ID with its result.
- Install an `AguiEventProcessor` for the target audience before observing events. Persist or replay the returned durable frames, and deliver transient frames only to connected viewers. Advance a durable position only when the batch supplies a watermark.
- Use `StreamConsumer` to validate and normalize incoming frames. Use `CustomEventAssembler` to reassemble custom fragments on the receiving side before processing their payloads. A terminal frame returns its Run’s incomplete assembly gaps alongside the frame; call `finish(producer, run)` when the host ends that scope without a terminal frame.
- Enable `acp` to project external prompts or `realtime` to project Realtime transcripts and live overlay snapshots.

See the [OwlAgent architecture](https://github.com/owlfoundry/owlagent/blob/main/spec/00-architecture-and-crate-boundaries.md) for crate ownership and implementation scope.
