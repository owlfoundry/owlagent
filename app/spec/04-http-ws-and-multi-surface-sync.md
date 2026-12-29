# HTTP, WebSocket and multi-surface synchronization

`owlagent-protocol` owns serialized DTOs and the [OpenAPI snapshot](openapi.json). Regenerate with `UPDATE_OPENAPI=1 cargo test --manifest-path app/Cargo.toml -p owlagent-protocol published_snapshot_matches_contract`. CI compares the deterministic export. `/api/v1/openapi.json` serves the same document. Paths below are relative to `/api/v1`.

## Thread and Run admission

`POST /threads` returns `201` after committing metadata and configuration together. A lost acknowledgement does not authorize a second creation. Metadata and configuration updates compare independent versions. Clearing context fences the selected head; forking creates a separate SDK history scope and selected cut. Stage raw attachments up to 10 MiB each. Retrieval checks Thread ownership and returns `Cache-Control: no-store`.

`POST /threads/{id}/runs` returns `202` with the admitted Run. The daemon binds one configuration snapshot and checks restore compatibility before advancing the writer epoch. The active writer, optional configuration patch and matching draft consumption commit together. A disconnected client leaves the supervisor in charge of draining the SDK stream. A cancellation acknowledgement records a request; read Run status for the outcome.

`GET /selectors` includes Native and ACP Agents, per-Agent model defaults, model presets, provider IDs and the initial environment profile. A Thread’s explicit model selection takes precedence over its Native Agent’s default. At a quiet Native boundary with no deferred invocation, unresolved history evidence, unresolved primary request or pending native tool, the host can select a rebind cut that advances the writer fence and drops the incompatible provider response ID. Switching between Native and ACP on nonempty history returns `409`.

`GET /runs?active=true` returns the open Run slots, including waiting approvals. Without the filter, the most recent 200 segments include historical decisions. A predecessor can retain `waiting_approval` in history after its open slot moves to a successor. A client can reserve a Run ID with `X-OwlAgent-Run-Id` on start, approval and cancellation requests. After an uncertain response, query that ID with `GET /runs?run_id=…`; lookup waits for pending admission of that ID. A live peer decision or cancellation may instead act on the current Run and create no successor.

An approval targets the waiting Run, selected cut and approval revision. The first eligible response reserves a successor and returns `200`; a competing response receives `409`. Each continuation has a new Run ID, writer epoch and display fold. The SDK claims the deferred batch at publication, before dispatching approved effects. Cancelling a pending batch supplies cancellation feedback and stops at the next resumable model boundary without requiring the bound account to be available. Approval and recovery retain the checkpoint route. A new generation can use a healthy account from the same pool after a verified pre-dispatch refusal; unresolved provider evidence stays bound to its original route.

On restart the daemon reopens an unclaimed waiting slot. It resumes an armed handoff only from its selected cut and original composition, preserving accepted decisions and effect evidence. A missing binding leaves the handoff ready. Execution state, working state and usage come from the retained SDK records, selected checkpoint and Run results, respectively.

### ACP agents and child executions

[Inbound ACP](08-inbound-acp.md) is a separate client of the daemon. The workspace and peer setup endpoints bind the daemon-side scope; stdio does not store an independent execution history. A cancel receipt may include the Native Run that closes a waiting checkpoint. Observe that exact successor before treating cancellation as settled.

ACP Runtime uses SDK `Client` and `AcpRunStream`. The daemon binds the peer's session to the Thread and launch configuration; an idle process can be reused while its configuration generation is current. `GET /acp/presets` reports supported launch presets, and `POST /agents/{id}/acp/probe` opens a disposable peer session. `GET` and `PUT /threads/{id}/acp/options` read the option inventory and compare the option revision before applying overrides. Authentication and option application use the peer protocol, not a Native model route. ACP accepts local environment profiles only. A Thread configuration update that would invalidate an existing peer association returns `409`, including a configuration patch sent with a Run; clear context before changing the launch configuration. MCP server selection does not change the ACP peer association. ACP environment values expand `${VAR}` references except those prefixed with `OWLAGENT_`.

ACP permission requests use the same approvals endpoint and their live request revision. Unlike a deferred Native approval, accepting a live ACP request continues the existing Run. ACP steering acknowledges the SDK wire operation, not delivery to a model. It returns the peer acknowledgement instead of a Native queue position; the daemon projects acknowledged steering text into the Run transcript. ACP session events feed the same display fold as Native Run observations. For configured peers the local ACP bridge exposes supported owner tools over the negotiated ACP carrier or a loopback HTTP carrier. The bridge binds authority to a live prompt and denies calls outside it. It does not grant a Native Run mount to a standalone ACP peer.

Inline Native subagents borrow a scoped parent binding. Async subagents run in app-owned child Threads using the configured Native or ACP runtime, with a separate Run slot and approvals. A Native child without an explicit model inherits the parent Run’s resolved selection; a linked resume retains the child Thread’s captured selection. `GET /threads/{id}/subagents` returns direct child Thread IDs. The SDK delegate, inspect, wait and cancel operations target the child execution identity, not the parent's current Run. A linked Native resume selects the exact resumable child cut. ACP child executions do not claim a Native resume cut or Native steering receipt.

## Thread collaboration

`PATCH /api/v1/threads/{id}` updates `role` and `auto_followup`. An idle, Project-bound ordinary Thread can become a Coordinator. A Coordinator can become ordinary once its own Run and its Workers have settled. Workers can see and message themselves and their owner; Coordinators can see and message themselves and their owned Workers. Ordinary Threads can see and message independent roots. Child executions are outside this surface.

Native tools and ACP Host tool calls share one in-process ThreadBus. A Coordinator can create a Worker in its own Project or create an independent ordinary Thread with neutral attribution. `send_thread_message` accepts a durable `task` or `report`. The mailbox serializes delivery per Thread: a live Native Run can accept task and report steering; busy ACP and approval waits leave rows pending. An idle Thread consumes pending rows in one Run. With `auto_followup: false`, lifecycle-only work stays pending until explicitly drained or included in a user turn. A completed Worker Run that reported to its Coordinator does not produce another wake. Other terminal outcomes coalesce into an undelivered lifecycle row.

Clean settlement triggers a drain. A planned restart wakes eligible Threads; after unplanned recovery pending rows remain queued unless the Thread has an active Goal. `POST /api/v1/threads/{id}/mailbox/drain` requests delivery and returns the admitted Run ID when there is a new Run. Thread detail exposes `pending_mailbox_count`. The next user input also consumes pending rows.

`GET /api/v1/inbox` returns Inbox items and the unread count. `POST /api/v1/inbox/{item_id}/read` and `POST /api/v1/inbox/read-all` mark items read. `POST /api/v1/threads/{id}/inbox` publishes an item. A newly published item emits a `summary.invalidation` with `kind: inbox` and brief metadata; clients fetch the Inbox for authoritative state. `GET`, `POST` and `DELETE /api/v1/threads/{id}/links` list, add or remove Thread resource links. Eligible turns receive concise Inbox, link and role context.

### Goal and prompt recovery

`StartRun.mode` accepts `normal` and `goal`. `max_iterations` limits the Goal's turns. Goal state appears on the Run and Thread. At a completed outer Run boundary the daemon admits a verification turn as needed, or records verified, blocked or unverified stop. A Coordinator Goal waits for active Workers before verifying. A user turn or explicit mailbox drain can continue a waiting Goal without spending a verification iteration. Clearing context removes the active Goal from the Thread and preserves its historical Run record. After recovery a restored Goal audits retained progress before repeating work. Outside Goal mode an automatic Run can finish without a visible response using Native `finish_silently` or the ACP `[FINISH_SILENTLY]` marker.

`retryable_run_id` identifies the latest eligible authored Run. `POST /api/v1/threads/{id}/runs/{run_id}/retry` admits its saved input with a new Run ID when it failed or was cancelled before dispatch and the head still matches. Invalid configuration is not eligible. `DisplayWindow.history_revision` changes on context clear or history rewrite; its `turns` contain Run ID, ordinal and authored input excerpt for navigation.

### Side chat

`POST /api/v1/threads/{id}/side` streams `text`, `done`, `cancelled` or `failed` records as SSE. `POST /api/v1/threads/{id}/side/cancel` cancels the active answer. Supply the same unique UUID `request_id` on both requests to cancel only that side request, including while admission is pending. `DELETE /api/v1/threads/{id}/side` discards its history. Side turns are ephemeral, expire after 30 idle minutes, and can run alongside the main Thread. Native answers use the last saved history through a tool-free model. ACP uses a separate connection without Host tools or callbacks. It forks an eligible idle saved session when supported. An ineligible or refused fork uses a fresh peer with a bounded visible-history seed and the saved options. Only root-session text contributes to the side answer or ACP completion markers.

## MCP servers and interactions

`GET /mcp` lists configured servers. `POST /mcp/{id}/probe` checks the transport and catalog without starting a Thread Run. A server uses stdio or Streamable HTTP. With `protocol: auto`, discovery prefers `2026-07-28` and can cache a negotiated legacy `2025-*` protocol for the same server configuration. `eager` exposes eligible tools directly; `lazy` exposes a group through discovery. CodeAct excludes MCP tools by default; `inline` permits eligible non-releasing tools. OAuth uses the [private credential store](03-oauth-and-credential-stores.md#mcp-oauth).

`GET /projects/{id}/mcp` lists project-local `.mcp.json` servers and their current trust state. `POST /projects/{id}/mcp/{server_id}/trust` authorizes the submitted digest for that Project and server; `DELETE` revokes it. Editing the file invalidates the previous digest. Untrusted declarations are not launched.

The daemon publishes SDK-verified forms and URL prompts as `pending_interactions`. `POST /threads/{id}/interactions/{interaction_id}/respond` accepts one owner response for the exact live scope. Answers are not stored in SQLite. A retained SEP-2663 task can request input after its originating Run ends. Its SDK execution lease remains live in the daemon; the journal binds the remote task to that same execution, operation and server binding. Restart marks unfinished local supervision lost instead of replaying the tool call or issuing a new lease. A retained Native `ask_user_question_async` is distinct: an owner can submit a structured answer to its original Thread and execution through `/threads/{id}/executions/{exec_id}/respond` after a restart, while the question is still pending.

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
- `focus.snapshot` carries the Thread, active Run and latest display head. The daemon attaches the receiver and samples the head on the same writer queue as post-commit publication. A matching `after` cursor replaces the snapshot with the complete suffix through the sampled watermark. `focus.approval_state` refreshes pending decisions independently of the display position. Live delivery follows `focus.ready`. Run admission retires the previous Run approval batch before the next model response. Retained MCP interactions remain visible independently of whether the Thread has an active Run.
- `focus.frame` carries an [SDK display observation](../../spec/15-ag-ui-stream-protocol-and-display.md) and patch. ACP events enter the same durable display projection. Durable positions start at one per Run. When a Run starts with text, the daemon folds the full input as a user message after `RUN_STARTED`. Each accepted steering observation adds its own user message at that position in the stream. Inputs above the SDK inline field limit span consecutive user messages. An approval continuation starts without a new prompt. Text starts carry explicit roles. A transient observation leaves the resume position unchanged. The replay journal retains the last 1,024 durable positions per Run. A focus cursor binds instance, Thread, Run and position.
- `summary.reset` or `focus.reset` ends that subscription on a cursor mismatch, retention gap or lag. Subscribe again without a cursor and refetch current state. Projection failure resets affected observers without changing the SDK outcome.

`GET /threads/{id}/display` reads page references and the unsealed suffix at one watermark. Fetch each referenced 64-item page by its SDK digest at `/threads/{id}/display/pages/{digest}`. Verified pages use `Cache-Control: private, max-age=31536000, immutable`. A changed page gets a new digest. `view=conversation` resolves pages into each Run’s `items`. On its newest window, `context_percent` measures the selected checkpoint’s last primary input token count against the model context limit. Missing measurements or limits produce `null`.

## Shared composer drafts

WebUI and Desktop use `thread:{id}` or `new:{key}` scopes. `PUT`, `DELETE` and `draft.update` compare the base revision. An accepted edit publishes `draft.changed`. `GET /drafts` lists nonempty drafts; `GET /drafts/{scope_key}` also returns the empty revision left by deletion or consumption. After a conflict, read the current revision before retrying. The terminal owns its input buffer.

A send or steering submission may specify `consume_draft_revision`. Steering uses `queued` or `best_effort_preempt`. Retry the identical submission ID and payload to recover an acknowledgement. The daemon serializes competing edits around SDK admission, then commits the steering receipt and draft tombstone together. Startup reconciles interrupted receipts against checkpoint admission evidence. Admission alone does not prove the input reached a model.
