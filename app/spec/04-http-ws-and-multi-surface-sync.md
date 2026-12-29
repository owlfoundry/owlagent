# HTTP, WebSocket and multi-surface synchronization

`owlagent-protocol` owns serialized DTOs and the [OpenAPI snapshot](openapi.json). Regenerate with `UPDATE_OPENAPI=1 cargo test --manifest-path app/Cargo.toml -p owlagent-protocol published_snapshot_matches_contract`. CI compares the deterministic export. `/api/v1/openapi.json` serves the same document. Paths below are relative to `/api/v1`.

## Thread and Run admission

`POST /threads` returns `201` after committing metadata and configuration together. A lost acknowledgement does not authorize a second creation. Metadata and configuration updates compare independent versions. Clearing context fences the selected head; forking creates a separate SDK history scope and selected cut. Stage raw attachments up to 10 MiB each. Retrieval checks Thread ownership and returns `Cache-Control: no-store`.

`POST /threads/{id}/runs` returns `202` with the admitted Run. The daemon binds one configuration snapshot and checks restore compatibility before advancing the writer epoch. The active writer, optional configuration patch and matching draft consumption commit together. A disconnected client leaves the supervisor in charge of draining the SDK stream. A cancellation acknowledgement records a request; read Run status for the outcome.

`GET /selectors` includes the default Agent’s model, per-Agent model defaults, the provider name of each configured model and the initial environment profile. A Thread’s explicit model selection takes precedence over its Agent’s default.

`GET /runs?active=true` returns the open Run slots, including waiting approvals. Without the filter, the most recent 200 segments include historical decisions. A predecessor can retain `waiting_approval` in history after its open slot moves to a successor.

An approval targets the waiting Run, selected cut and approval revision. The first eligible response reserves a successor and returns `200`; a competing response receives `409`. Each continuation has a new Run ID, writer epoch and display fold. The SDK claims the deferred batch at publication, before dispatching approved effects. Cancelling a pending batch supplies cancellation feedback and stops at the next resumable model boundary.

On restart the daemon reopens an unclaimed waiting slot. It resumes an armed handoff only from its selected cut and original composition, preserving accepted decisions and effect evidence. A missing binding leaves the handoff ready. Execution state, working state and usage come from the retained SDK records, selected checkpoint and Run results, respectively.

## Realtime contract

Authenticate `GET /realtime/ws` at upgrade with a bearer key or a [same-origin session](01-daemon-lifecycle-and-security.md#http-authority). Query credentials are invalid. An optional first `auth` message can confirm the key on an already authorized connection. Use named `subscribe` and `unsubscribe` messages to multiplex summary and focused Thread channels.

```mermaid
sequenceDiagram
    Client->>Daemon: subscribe focus, optional after cursor
    Daemon->>Hub: attach before snapshot
    Daemon-->>Client: snapshot or durable suffix, approval state, then ready
    Hub-->>Client: committed AG-UI event, patch and resume cursor
    Client->>Daemon: approval with expected cut and revision
    Daemon-->>Client: successor admitted or conflict
```

- `summary.open` establishes the current cursor. `summary.invalidation` identifies a resource to refetch. A reconnect can replay the last 256 invalidations within one instance.
- `focus.snapshot` carries the Thread, active Run and latest display head. The daemon attaches the receiver and samples the head on the same writer queue as post-commit publication. A matching `after` cursor replaces the snapshot with the complete suffix through the sampled watermark. `focus.approval_state` refreshes pending decisions independently of the display position. Live delivery follows `focus.ready`. Run admission publishes the running state with an empty pending list, so other surfaces retire the previous decision before the next model response.
- `focus.frame` carries an [SDK display observation](../../spec/15-ag-ui-stream-protocol-and-display.md) and patch. Durable positions start at one per Run. When a Run starts with text, the daemon folds the full input as a user message after `RUN_STARTED`. Each accepted steering observation adds its own user message at that position in the stream. Inputs above the SDK inline field limit span consecutive user messages. An approval continuation starts without a new prompt. Text starts carry explicit roles. A transient observation leaves the resume position unchanged. The replay journal retains the last 1,024 durable positions per Run. A focus cursor binds instance, Thread, Run and position.
- `summary.reset` or `focus.reset` ends that subscription on a cursor mismatch, retention gap or lag. Subscribe again without a cursor and refetch current state. Projection failure resets affected observers without changing the SDK outcome.

`GET /threads/{id}/display` reads page references and the unsealed suffix at one watermark. Fetch each referenced 64-item page by its SDK digest at `/threads/{id}/display/pages/{digest}`. Verified pages use `Cache-Control: private, max-age=31536000, immutable`. A changed page gets a new digest. `view=conversation` resolves pages into each Run’s `items`. On its newest window, `context_percent` measures the selected checkpoint’s last primary input token count against the model context limit. Missing measurements or limits produce `null`.

## Shared composer drafts

WebUI and Desktop use `thread:{id}` or `new:{key}` scopes. `PUT`, `DELETE` and `draft.update` compare the base revision. An accepted edit publishes `draft.changed`. `GET /drafts` lists nonempty drafts; `GET /drafts/{scope_key}` also returns the empty revision left by deletion or consumption. After a conflict, read the current revision before retrying. The terminal owns its input buffer.

A send or steering submission may specify `consume_draft_revision`. Steering uses `queued` or `best_effort_preempt`. Retry the identical submission ID and payload to recover an acknowledgement. The daemon serializes competing edits around SDK admission, then commits the steering receipt and draft tombstone together. Startup reconciles interrupted receipts against checkpoint admission evidence. Admission alone does not prove the input reached a model.
