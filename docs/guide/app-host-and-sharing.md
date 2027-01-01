---
title: Host controls, Live Computer, dictation, and scoped sharing
description: Use the six workbench Dock panels, Live Computer, MCP OAuth and separate-origin MCP Apps, Codex segmented dictation, and revocable Guest shares.
---

# Host controls, Live Computer, dictation, and sharing

OwlAgent separates **Owner Host controls** from **Guest Scoped Sharing**. Owners get direct workspace files, Git, PTY terminals, browser takeover, Live Computer, MCP Apps, and full dictation; Guests see only sanitized conversation views within their granted Thread or Project scope.

```mermaid Authority split between Owner Host surfaces and Scoped Guest sharing.
flowchart TD
    Owner[Owner Session · API Key / Cookie] --> Docks[6 Dock Panels · Work, Files, Git, Terminal, Browser, Context]
    Owner --> Computer[Live Computer · /computer]
    Owner --> Apps[Separate-Origin MCP Apps Sandbox]
    Guest[Guest Session · /api/v1/guest/share_id/session] --> Sanitized[Sanitized Thread or Project View]
    Guest -. Prompt grant only .-> PromptIO[Send, Steer, Content Draft, Scoped Dictation]
```

## Workbench Dock panels and Live Computer

Open the right-hand Dock in any WebUI conversation with `⌘/Ctrl+B` or jump straight to panels `1`–`6` with `⌘/Ctrl+1–6`. Middle-clicking an active Dock tab hides the panel while preserving its open file buffer.

| Panel | Name                 | Capabilities                                                                                                                                                                                                      |
| ----- | -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `1`   | **Work**             | Inspect Run tasks and notes, manage Thread `worktree` and `url` links, and view cached public GitHub/GitLab issue and PR status                                                                                   |
| `2`   | **Host files**       | Browse and edit authorized Project roots, Thread roots, and worktree links with atomic revision checks, file transfers, and a built-in **Image Annotation Canvas** (draw, export PNG, or attach directly to chat) |
| `3`   | **Git changes**      | Inspect `staged`, `unstaged`, `untracked`, and `committed` diffs and run revision-fenced stage, unstage, commit, and discard actions                                                                              |
| `4`   | **Terminal**         | Host PTY shells with a bounded replay window, passive observer vs. active controller input epochs, and close confirmation for running shells                                                                      |
| `5`   | **Browser**          | Passive JPEG screencast over CDP with five-minute sliding takeover leases, `renew`, clean handback, and `browser_notify_on_handback` mailbox events                                                               |
| `6`   | **Context & shares** | Inspect token breakdown by context group, subagents, retained executions, and create, downgrade, or revoke Scoped Shares                                                                                          |

Any installed ESM plugin declaring the `dock-panel` slot appears as an additional tab after panel `6`.

### Browser takeover and handback

Configure `browser.mode` as `auto` (launches local Chromium lazily on first use, overridable via `browser.executable`), `external_cdp` (`browser.cdp_url` + optional `browser.auth`, TLS required for network hosts), or `disabled`. Connected Envd Devices with browser slots also register automatically.

When an agent hits a login screen or manual step, click **Take over** in the Browser Dock to claim exclusive input for a five-minute sliding lease. Clicking **Hand back** (or disconnecting/expiring) revokes the lease, releases held inputs, and delivers a mailbox notification to any Thread registered with `browser_notify_on_handback` (including an optional owner note).

### Live Computer (`/computer`)

Open **Computer** from the WebUI sidebar when `computer.enabled` and a realtime model are configured:

- **Guide mode** streams display frames and renders visual overlays (points, boxes, ellipses, arrows, labels, virtual cursor) without sending native input.
- **Control mode** enables authorized desktop interaction; clicking **Yield** returns to Guide immediately.
- Text input is the default and audio output is opt-in (the WebUI keeps the microphone off on this surface).
- Live Computer uses the reserved `thread_computer` checkpoint head with `<config_dir>/computer/AGENTS.md`, its own `memory/computer` store, and optional background summarization via `computer.compaction_model`.

### Disabling Host computer sharing (`--no-share-computer`)

Start `owlagent server --no-share-computer` to disable Host files, transfers, Git, PTY, Host browser, local computer-use tools, and Live Computer independently of normal agent Runs. Daemon credentials, SQLite state, CAS snapshots, and blob storage (`auth/`, `blobs/`, `memory/`, `objects/`, `cas/`, `threads/`, `state.db`) remain excluded from file and Git surfaces at all times.

## MCP OAuth, Project trust, and MCP Apps sandbox

### Delayed MCP OAuth and Project `.mcp.json` trust

Configure stdio or Streamable HTTP MCP servers in `owlagent.yaml` (or `mcp/`). HTTP servers support explicit OAuth discovery (Protected Resource Metadata, Dynamic Client Registration, and PKCE) with tokens stored privately in `auth/mcp_oauth/<server_id>.json`:

```bash
owlagent mcp list
owlagent mcp probe <server_id>
owlagent mcp login <server_id>
owlagent mcp logout <server_id>

# Review and pin a project-local .mcp.json declaration by its SHA-256 preview digest
owlagent mcp trust <project_id> <server_id> --sha256 <digest>
```

Project-local `.mcp.json` servers never launch until the Owner trusts the exact preview digest bound to the canonical Project root; changing the declaration or root requires a fresh trust approval.

### Separate-origin MCP Apps sandbox

Enable `webui.mcp_apps` with an explicit allowlist of MCP server IDs to render `ui://` interactive tool outputs directly in a Thread:

- Each App loads inside an opaque `credentialless` iframe (`sandbox="allow-scripts allow-same-origin"`, `referrerPolicy="no-referrer"`) served from a **separate, credential-free origin** (a dedicated loopback listener locally, or a distinct HTTPS `public_url` on a separate hostname behind a credential-free reverse proxy for remote deployments).
- Only explicit JSON-RPC bridge messages cross the iframe boundary. Tool calls, messages, composer context attachment, and external links require explicit per-request Owner approval (**Allow once** / **Deny**).

## Segmented dictation

Configure speech-to-text in `owlagent.yaml` without creating Runs or persisting audio or transcript history:

```yaml
dictation:
  backend: auto         # auto, model, codex, or openai_transcribe
  model: null           # optional explicit transcription route
  cleanup_model: null   # optional post-processing cleanup route
  context_words: 2000   # 0–10000 nearby draft/context word budget
```

- **WebUI microphone dictation:** With the **Codex** backend selected, pause detection splits speech into bounded PCM16 WAV clips submitted to `/api/v1/dictation/chunk` (up to two concurrent recognitions). The ordered preview stays private to the recording tab and supports retrying failed clips. Clicking **Stop** or **Add to chat** runs `/api/v1/dictation/finalize` once for optional cleanup (with bounded workspace terminology up to 7,168 bytes) and replaces the selection captured when recording started. If cleanup fails, the raw transcript remains available to edit.
- **CLI dictation:** Transcribe a local PCM16 WAV file (up to 10 MiB) directly with `owlagent dictation <pcm16.wav> [--locale <lang>]`.

## Scoped Sharing and Guest isolation

Create time-bounded or open-ended share links for a single Thread (including its asynchronous children and, for a Coordinator, its Workers) or an entire Project from the **Context & shares** Dock panel or `POST /api/v1/shares` (`lifetime_hours`: `1`, `24`, `168`, or `null`; default `24`). Sharing is disabled when `--dangerously-skip-permissions` is active.

The private share link (`/share/<share_id>#key=<secret>`) exchanges the fragment key at `/api/v1/guest/<share_id>/session` for a scoped `HttpOnly; SameSite=Strict` guest cookie.

| Surface or capability                                         | Owner | Prompt Guest         | View Guest |
| ------------------------------------------------------------- | ----- | -------------------- | ---------- |
| Read sanitized messages, download attachments, inspect Runs   | Yes   | Yes                  | Yes        |
| Send prompts, steer, and edit content-only shared draft       | Yes   | Yes                  | No         |
| Dictation (scoped to shared Thread/Project, no host context)  | Yes   | Yes                  | No         |
| Raw tool payloads, credentials, File Memory, Side Chat        | Yes   | No                   | No         |
| Host files, Git, PTY, Browser, Live Computer, Bot, Schedules  | Yes   | No                   | No         |
| ESM plugins, custom themes, MCP Apps, runtime diagnostics     | Yes   | No                   | No         |

### Real-time downgrade and revocation

- Toggle a share between **View** and **Prompt** (`PATCH /api/v1/shares/{share_id}`) without rotating its link key, or click **Revoke** (`DELETE /api/v1/shares/{share_id}`).
- Moving a root Thread to another Project clears its input prediction and re-evaluates live Project shares immediately.
- The daemon enforces permission and scope on every write transaction, WebSocket event, and bounded five-second guest lease. Downgraded or revoked Guests lose live access immediately while previously admitted Runs finish cleanly.

Next: extend the owner WebUI with zero-build modules in [ESM plugins (DeskBot) and themes](./app-plugins-and-themes).
