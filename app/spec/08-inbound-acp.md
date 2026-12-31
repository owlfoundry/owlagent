# Inbound ACP

`owlagent acp [--agent <id>] [--unattended]` serves ACP v1 over newline-delimited UTF-8 JSON-RPC on stdin and stdout. Diagnostics go to stderr. Use the regular CLI options to select a local or remote daemon. The server uses the daemon's HTTP and realtime APIs; a stdio connection does not own the daemon or run a second model engine. Closing the transport cancels and settles only the turns it started.

## Sessions and scope

An ACP session ID is the ID of an ordinary root Thread with local workspace roots. Coordinators, Workers, asynchronous children, and Threads bound to remote environment profiles are outside this surface. The daemon canonicalizes the required workspace directory and up to 64 additional directories. It rejects an ambiguous Project match. Agent selection takes the explicit session option, then `--agent`, then the matched Project default, then the global default. An External ACP agent requires the local Full Control profile. The frontend never elevates the environment to run a peer.

The Thread retains its workspace roots. A reopened session keeps the saved `cwd` and may override additional directories for that connection. The daemon mounts those roots for Native runs, negotiates them with an External ACP peer, and preserves the effective roots and daemon ancestry when a Native Run admits an asynchronous child. The optional nonempty system prompt append belongs to the connection, not the Thread's configuration. An External peer that cannot accept a requested setup extension fails setup rather than silently ignoring it. Authentication status reads local configuration and credential state, without connecting to a provider or starting a peer.

Load validates and opens the session before replaying the visible root display in order. Resume attaches without replay. List filters by `cwd` and archive state and returns a continuation cursor. List omits active Threads, including Threads waiting for approval; load and resume do not take over a pending approval. Close detaches without deleting history. Configuration mutations are idle and version-fenced. A Native fork restores the selected checkpoint in a new Thread. External fork requires a peer-confirmed, distinct session ID; it does not silently create an unrelated peer session. The daemon passes a bounded ancestry of data-root identities to launched peers and rejects recursive attachment.

## Turns and interaction

Prompt accepts text, links, embedded resources and supported images. Binary input crosses the daemon attachment boundary: at most eight attachments, 10 MiB each and 20 MiB total. The frontend subscribes to the focused Thread before Run admission and projects root messages, tool calls, and plans. A tool call keeps its identity across an approval successor and across replay. Busy prompts are rejected rather than queued. Missing observation frames or a failed Run produce a JSON-RPC error, not a successful stop reason.

Permissions and negotiated elicitations use daemon fences. Native permission decisions may move the prompt to a successor Run; External ACP decisions resolve the active peer callback. Unattended mode refuses interactive waits. Cancel, request cancellation, session close, and EOF latch cancellation, stop the owned Run, and wait for settlement. Request cancellation uses `$/cancel_request` with `requestId`; the server also cancels unanswered permission and elicitation callbacks when it stops waiting for them. Output backpressure leaves the input control path active. Steering accepts either `prompt` or the OwlAgent peer field `content`, and returns `outcome` with the matching compatibility field `status`. An uncertain write is not retried.

`/status`, `/clear`, `/goal` and `/btw` use the daemon's Thread, context, Goal and side-chat operations. Goal mode applies to the next regular prompt and returns the connection to normal. The prompt owns every verification iteration and its interactions on the same Focus connection. Each advance names the exact completed predecessor and the daemon applies its normal Goal rules. The prompt settles at Goal completion or cancellation; unattended mode refuses interactions in every iteration. If the connection is lost, the daemon cancels the live iteration or stops the Goal at its completed head. Side answers do not enter the root history. Where notices are negotiated, pending mailbox results generate a notice and await the next user prompt rather than starting an unowned Run.

## Outbound ACP Host tools

The outbound peer receives permission-checked `owlagent-host` tools and guidance for the captured Run policy. Auto mode makes the four retained execution controls available. Eligible Host callbacks can return a canonical receipt after the foreground wait and continue after the peer prompt ends. The carrier acknowledges each request's receipt or result only after its own response is written; repeating a peer call ID does not acknowledge a different request.

Steering and prompt exit revoke prior-generation approval and interaction offers. A retained Host execution or an independently supervised MCP task keeps its own lifetime. On an idle completion wake the prompt receives `a13n.steering-source: tool_execution` and `execution_ids` metadata; the displayed activity is separate from user authorship. When `tools.enable_codeact` is configured, `run_code` and `run_program` share the [Thread CodeAct store](05-codeact-monty-worker.md).

## Outbound ACP accounting and File Memory

The daemon admits File Memory view, grep, create, edit, append, move and delete through the outbound peer's tool boundary. It uses the SDK detached File Memory session to build declarations and check file observations. A write is accepted only for the current Run writer and ACP session. An anchored receipt prevents an uncertain write from being replayed. Fresh sessions, runtime switches and compaction invalidate the previous memory cursors.

ACP session usage updates contribute monotonic token and cost deltas to the daily ledger. The ACP `used` field continues to describe context occupation; a context reset is not a negative accounting contribution.
