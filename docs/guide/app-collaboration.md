---
title: Sessions, Goals, multi-agent collaboration, and drafts
description: Run Native and ACP agents, configure automatic tool handoff, edit active Goals, coordinate Workers, schedule runs, and sync CRDT drafts in OwlAgent.
---

# Sessions, Goals, and multi-agent collaboration

OwlAgent unifies Native Rust runs, Outbound ACP peers, Inbound ACP editors, and Inbound Management MCP behind one daemon and one durable `ThreadBus`. Conversations, tool executions, Goals, mailboxes, and composer drafts survive surface disconnects and restarts.

```mermaid Shared daemon coordinating Native runs, ACP peers, Inbound ACP, and Management MCP.
flowchart TD
    TUI[TUI & WebUI] --> Bus[Daemon · ThreadBus & SQLite WAL]
    InACP[Inbound ACP · owlagent acp] --> Bus
    InMCP[Inbound Management MCP · /api/v1/automation/mcp] --> Bus
    Sched[Schedules & thread_bot] --> Bus
    Bus --> Native[Native Harness Runs]
    Bus --> OutACP[Outbound ACP Peers · owlagent-host bridge]
    Bus --> Workers[Cross-Project Coordinators & Workers]
```

## Native agents, Outbound ACP, and Inbound ACP

Every agent entry in `agents` declares either a `native` or `acp` runtime (providing a command or ACP preset selects `acp` automatically). Native subagents reference entries in the same catalog; built-in `default`, `explorer`, `executor`, and `code-reviewer` definitions fill absent entries based on `defaults.builtin_subagents`.

```bash
owlagent agents list
owlagent agents probe <agent_id>

# Preview and apply subagent imports from Claude Code, Cursor, Codex, or Markdown
owlagent import subagents --product claude-code --scope user
owlagent import subagents --product claude-code --scope user --apply <preview_digest>

# Install Git skill content plugins (.agents/plugins/marketplace.yaml)
owlagent plugin install <git_url>
owlagent plugin list
```

### Outbound ACP bridge

When a Thread runs an Outbound ACP peer, the daemon reuses idle peer sessions across matching configuration generations and bridges supported owner tools over the `owlagent-host` carrier (including File Memory, `run_code`/`run_program` when CodeAct is enabled, and live approval brokers). ACP session usage contributes monotonic token and cost deltas to the UTC usage ledger.

### Inbound ACP for editors (`owlagent acp`)

Editors and external ACP clients connect to the shared daemon over newline-delimited UTF-8 JSON-RPC on stdio:

```bash
owlagent acp
owlagent acp --agent <agent_id> --unattended
```

- An Inbound ACP session maps to an ordinary root Thread with local workspace roots (canonicalized `cwd` plus up to 64 additional directories).
- Supports `load` (with ordered display replay), `resume`, `list` (filtered by `cwd` and archive state), `close`, Native/External fork, attachments (up to 8 files, 10 MiB each / 20 MiB total), steering, `$/cancel_request`, and `/status`, `/clear`, `/goal`, and `/btw`.
- Closing the stdio transport cancels and settles only the turns started by that connection, leaving the daemon intact. The daemon passes data-root ancestry to launched peers and blocks recursive self-attachment.

## Automatic Host tool handoff

Configure long-running Host tool behavior in `owlagent.yaml`:

```yaml
tools:
  execution:
    mode: auto              # auto (default) or inline
    foreground_wait_seconds: 5  # 1–60 seconds (default: 5)
```

Each Run captures both settings in its resolved composition:

- In `auto` mode, transferable Host tools hand off to the retained execution runtime after the foreground wait expires, returning a canonical handoff receipt so the turn can proceed or settle cleanly.
- In `inline` mode, transferable tools stay in the originating request (process-backed Shell retains a finite foreground wait in both modes).
- Native runs and Outbound ACP peers in `auto` mode (`owlagent-host` bridge; `inline` ACP runs omit them) expose the four retained execution controls — `tool_execution_info`, `tool_execution_wait`, `tool_execution_result`, and `tool_execution_cancel` — scoped to the Thread lineage. Completion after handoff can wake an idle Thread and renders as activity alongside the conversation.

## Editable Goals (`/goal`, `goal.md`, `Save & notify`)

Start a Goal when a task requires iterative verification across multiple outer turns:

```bash
owlagent run --goal --max-iterations 10 "Migrate all endpoints to v2 and verify tests"
```

In the TUI or WebUI, stage `/goal` in the composer before sending. The daemon owns Goal state on the Run and projects the current objective atomically to `goal.md` in the Thread files (or supplies inline text when no readable mount exists):

- At each completed outer Run boundary, the daemon admits a verification turn or settles the Goal as verified, blocked, or unverified.
- A Coordinator Goal waits for active Workers to settle before running verification.
- **Live revision editing:** Open the Goal panel from the WebUI status bar or the TUI Goal screen to revise the objective mid-flight (`PATCH /api/v1/threads/{id}/goal`, revision-fenced). **Save** updates the objective quietly for the next eligible boundary; **Save & notify** wakes a waiting Coordinator immediately. Concurrent edits surface the committed revision without discarding your local draft.
- The Goal status reports the daemon's authoritative decision separately from the agent's transcript marker; only markers emitted for the delivered revision count toward completion.

## Cross-Project Coordinator and Worker collaboration

Thread **kind** (`root`, `async_child`, `bot`, `computer`) is independent of **role** (`ordinary`, `coordinator`, `worker`). Promote any idle Project-bound root Thread to a Coordinator and spawn Workers within its Project:

```bash
owlagent threads coordinate <thread_id> --role coordinator
owlagent threads drain <thread_id>
owlagent inbox list
owlagent inbox read-all
```

| Capability                | Scope and delivery contract                                                                                                                                                                                                |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Discovery & messaging** | Ordinary roots and Coordinators can list, inspect, and message independent roots across Projects (and projectless); Workers can inspect themselves and their owning Coordinator, and message only their owning Coordinator |
| **Durable mailbox**       | Serialized per-Thread FIFO batches up to 16 rows / 512 KiB; queue budget of 128 pending rows or 2 MiB per Thread (`429 mailbox_full`); live Native Runs accept steering while busy ACP and approval waits queue cleanly    |
| **Worker lifecycle**      | Terminal Worker outcomes coalesce into lifecycle notifications; clean settlement triggers automatic drain when `auto_followup` is enabled                                                                                  |
| **Inbox & links**         | Owner Inbox splits `needs_human` and `updates` with `open` / `done` states and unread counts; Thread links record Host `worktree` paths and `url` references (with cached public GitHub/GitLab issue/PR status)            |

## Side Chat (`/btw`)

Ask a quick question in context without disturbing the main Run, conversation history, or unsent composer draft:

- Enter `/btw <question>` in the TUI (or open the Side Chat panel in the WebUI) on any unarchived ordinary root, Coordinator, or Worker (Native or Outbound ACP).
- Native Side Chat pins the main model request and cache affinity, clears provider response IDs, and sends a read-only turn with no tool loop. ACP Side Chat opens a separate connection without Host tools and forks an eligible idle session when supported.
- Use `/new [question]` in the side panel to start a fresh side conversation, `Ctrl+Y` to copy the answer, and `Esc` to dismiss. Ephemeral side history expires after 30 idle minutes.

## Instance-level Schedules and `thread_bot`

### Schedules

Create recurring or one-time runs targeting an existing Thread or generating an isolated root Thread:

- **Triggers:** 5-field numeric Vixie cron with an IANA timezone, fixed interval (`>= 60` seconds), or a single timestamp.
- **Limits:** Up to 50 enabled Schedules per instance and 10 per target or creating Thread. Default retention keeps 20 occurrences (`webui.schedules.retention_limit`, 1–500).
- **CLI & Agent access:** Manage schedules with `owlagent schedules list|get|create|update|delete|preview|run-now|occurrences`. Owner-interactive ordinary roots, Coordinators, and `thread_bot` also expose `manage_schedules` across Native and Outbound ACP (agent-created intervals require a run or expiry bound).

### Personal assistant (`thread_bot`)

Enable `webui.bot.enabled: true` to activate the reserved `thread_bot` assistant:

- Uses a private `bot/` workspace beside `owlagent.yaml` (`bot/AGENTS.md` for workspace context and `bot/HEARTBEAT.md` for periodic heartbeats) plus Global and Bot File Memory.
- Runs configurable heartbeat (`interval_seconds`, default `3600`) and inbox (`inbox_interval_seconds`, default `60`) loops, coalescing up to 32 inbound envelopes (60 KiB) per dispatch.
- Control via WebUI (`/bot`) or `owlagent bot status|messages|send|pause|resume|heartbeat|notes`.

## Inbound Management MCP

External automation clients and agents can operate the daemon over stateless Streamable HTTP JSON-RPC at `POST /api/v1/automation/mcp` (alias `/api/automation/mcp`):

- Authenticates with the owner Bearer API key (or explicit loopback skip-permissions); Guest credentials receive `403` and browser cookies alone receive `401`.
- Negotiates MCP protocol revisions `2026-07-28`, `2025-11-25`, `2025-06-18`, and `2025-03-26`, exposing **26 owner tools** (Projects, Threads, Runs, collaboration, Inbox, File Memory, Schedules, Bot, diagnostics) and read-only `owlagent://` resources.
- With modern protocol and SEP-2663 tasks enabled, `create_thread` and `send_thread_message` can return a durable task keyed by the admitted Run ID; `wait_run`, `manage_run`, and `respond_to_run` coordinate approvals and interactions on any protocol revision.
- Test or script calls locally with `owlagent automation-rpc <request.json>`.

## Shared CRDT drafts and Pending Prompt recovery

### Multi-surface CRDT drafts

TUI and WebUI share one Yjs Sync v1 draft room per scope over `/api/v1/ws/drafts/{scope_key}` (`thread:{id}`, `new:{project_id}`, or `new:` for Personal):

- Uses UTF-16 offsets, up to 256K characters, and up to 8 live inline attachment tokens (10 MiB per attachment).
- Sending or steering freezes the captured state and deletes only the submitted operations on commit, preserving concurrent edits from another window.
- When `input_prediction.enabled` is set, the daemon generates next-turn suggestions on an empty idle composer; press `Tab` to accept or `Esc` to dismiss.

### Pending Prompt recovery

On a WebUI Send, the daemon commits the `preparing` Run, draft consumption, and a bounded `thread_pending_prompt` record together. If an accepted prompt fails or is cancelled before reaching selected history:

- The timeline offers **Restore to composer** with the full authored text, attachments, mode, and skills.
- When replay is safe (matching head and continuation, no dispatched effects), Owners can trigger **Retry** directly in the UI (`POST /api/v1/threads/{id}/pending-prompt/retry`) or via `owlagent threads retry <thread_id> <run_id>` without disturbing the current composer draft.

Next: explore Host Docks, Live Computer, segmented dictation, and Guest sharing in [Host controls, Live Computer, dictation, and sharing](./app-host-and-sharing).
