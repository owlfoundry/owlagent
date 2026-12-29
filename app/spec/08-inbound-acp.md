# Inbound ACP

`owlagent acp [--agent <id>] [--unattended]` serves ACP v1 over newline-delimited UTF-8 JSON-RPC on stdin and stdout. Diagnostics go to stderr. Use the regular CLI options to select a local or remote daemon. The server uses the daemon's HTTP and realtime APIs; a stdio connection does not own the daemon or run a second model engine. Closing the transport cancels and settles only the turns it started.

## Sessions and scope

An ACP session ID is the ID of an ordinary root Thread. Coordinators, Workers and asynchronous children do not participate. The daemon canonicalizes the required workspace directory and up to 64 additional directories. It rejects an ambiguous Project match. Agent selection takes the explicit session option, then `--agent`, then the matched Project default, then the global default. An External ACP agent requires the local Full Control profile. The frontend never elevates the environment to run a peer.

The Thread retains its workspace roots. A reopened session keeps the saved `cwd` and may override additional directories for that connection. The daemon mounts those roots for Native runs and negotiates them with an External ACP peer. The optional nonempty system prompt append belongs to the connection, not the Thread's configuration. An External peer that cannot accept a requested setup extension fails setup rather than silently ignoring it. Authentication status reads local configuration and credential state, without connecting to a provider or starting a peer.

Load replays the visible root display in order before responding. Resume attaches without replay. List filters by `cwd` and archive state and returns a continuation cursor. Close detaches without deleting history. Configuration mutations are idle and version-fenced. A Native fork restores the selected checkpoint in a new Thread. External fork requires a peer-confirmed, distinct session ID; it does not silently create an unrelated peer session. The daemon passes a bounded ancestry of data-root identities to launched peers and rejects recursive attachment.

## Turns and interaction

Prompt accepts text, links, embedded resources and supported images. Binary input crosses the daemon attachment boundary: at most eight attachments, 10 MiB each and 20 MiB total. The frontend subscribes to the focused Thread before Run admission and projects the root output and tool events. Busy prompts are rejected rather than queued. Missing observation frames or a failed Run produce a JSON-RPC error, not a successful stop reason.

Permissions and negotiated elicitations use daemon fences. Native permission decisions may move the prompt to a successor Run; External ACP decisions resolve the active peer callback. Unattended mode refuses interactive waits. Cancel, request cancellation, session close and EOF latch cancellation, stop the owned Run and wait for settlement. An active steering acknowledgement reports what the daemon confirmed; an uncertain write is not retried.

`/status`, `/clear`, `/goal` and `/btw` use the daemon's Thread, context, Goal and side-chat operations. Goal mode applies to the next regular prompt and returns the connection to normal. Side answers do not enter the root history. Where notices are negotiated, pending mailbox results generate a notice and await the next user prompt rather than starting an unowned Run.
