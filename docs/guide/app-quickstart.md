---
title: Install OwlAgent, zero-config startup, and daily workbench
description: Install the single-binary OwlAgent application, complete zero-config setup in the TUI or embedded WebUI, and pool five OAuth subscription providers.
---

# Install, zero-config startup, and workbench

The `owlagent` application packages a shared local daemon, SQLite WAL persistence, an interactive terminal UI (TUI), an embedded Brotli-precompressed WebUI (`en` and `zh-CN`), an isolated Monty CodeAct worker, and Inbound ACP/MCP servers into one BSD-3-Clause executable designed within a 50 MiB Linux/macOS (60 MiB Windows) stripped budget.

```mermaid Single executable serving CLI, TUI, WebUI, Inbound ACP/MCP, and isolated CodeAct execution.
flowchart TD
    TUI[TUI & CLI] --> Daemon[Local Daemon · HTTP/WS]
    WebUI[Embedded Brotli WebUI] --> Daemon
    Editors[ACP Editors & MCP Clients] --> Daemon
    Daemon --> SDK[OwlAgent Rust SDK]
    Daemon --> DB[(SQLite WAL & CAS)]
    Daemon -. framed stdio .-> Worker[CodeAct worker · Monty]
```

## Install the single binary

Bootstrap scripts download the native x86-64 or ARM64 archive from the OwlFoundry R2 mirror (`https://dl.owlfoundry.org/owlagent/vX.Y.Z/`) and fall back automatically to GitHub Releases. Starting with `v0.4.1`, the root Rust SDK crates and the `owlagent` single binary ship together under one unified `vX.Y.Z` tag and GitHub Release; GitHub automatic discovery checks for `SHA256SUMS` so earlier SDK-only releases (`v0.1.0`–`v0.3.0`) are skipped cleanly. Each installer verifies the archive against `SHA256SUMS`, runs `--version` and `__codeact-worker --self-test` on the staged executable, and promotes it into place (one atomic `rename` on POSIX; on Windows, moving the existing `owlagent.exe` aside before moving the staged file in, restoring the previous binary if promotion fails).

::: code-group

```bash [Linux / macOS]
curl -fsSL https://dl.owlfoundry.org/owlagent/install.sh | sh
```

```powershell [Windows (PowerShell)]
irm https://dl.owlfoundry.org/owlagent/install.ps1 | iex
```

:::

The POSIX installer places the binary in `~/.local/bin/owlagent` and the Windows installer places it in `%LOCALAPPDATA%\OwlAgent\bin\owlagent.exe`. Pass installer flags when you need a specific source, pinned release tag, or directory:

| Option (POSIX / PowerShell) | Purpose                                                                 |
| --------------------------- | ----------------------------------------------------------------------- |
| `--source` / `-Source`      | Select `auto` (default), `mirror`, or `github`                          |
| `--version` / `-Version`    | Pin an exact unified release tag such as `v0.4.1` (supports prerelease) |
| `--bin-dir` / `-BinDir`     | Override the destination bin directory                                  |

Supported release targets cover Linux (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`), macOS (`x86_64-apple-darwin`, `aarch64-apple-darwin`), and Windows (`x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc`). After initial installation, use [`owlagent update`](./app-operations-and-upgrades) for Ed25519-signed, transactionally recoverable upgrades.

## Zero-config startup and `/setup`

OwlAgent boots without a pre-existing configuration file. Launching any local client starts a single user-owned daemon on `127.0.0.1:0` (protected by `daemon.lock` and discovered via mode-`0600` `runtime.json`) and generates a fresh 256-bit loopback API key automatically.

```bash
# 1. Start the interactive TUI (auto-spawns the local daemon)
owlagent

# 2. Or print the local WebUI sign-in URL (contains the live daemon Owner API key in its fragment)
owlagent webui

# 3. Run a foreground server on 127.0.0.1:7420 when you prefer explicit supervision
owlagent server
```

Opening the URL printed by `owlagent webui` verifies the fragment against the daemon's active Owner API key, issues a seven-day `HttpOnly; SameSite=Lax` browser session cookie, and strips the fragment from browser history. Because that fragment carries the live Owner API key without consuming or rotating it, treat the printed URL as a secret credential rather than a single-use link. Visit `/setup` in the WebUI to complete the three-step onboarding wizard:

1. **Accounts & keys** — sign in to a subscription provider or store an API key reference.
2. **Choose defaults** — write your default model, agent, and workspace settings into `owlagent.yaml`.
3. **Open workbench** — confirm the effective default model and start chatting.

### Configuration and data layout

OwlAgent resolves its configuration path from `--config`, then `OWLAGENT_CONFIG`, then `~/.owlagent/owlagent.yaml`. Data lives at `--data-root`, then `OWLAGENT_DATA_ROOT`, then `data/` beside the configuration file (`0700` on Unix).

- Split large declarations into sibling directories (`providers/`, `subscription_groups/`, `agents/`, `mcp/`, `projects/`, `devices/`) where filenames supply IDs, and place global skills under `skills/<name>/SKILL.md`.
- Add an optional sibling `AGENTS.md` for global instructions.
- Every edit is read twice around validation to guard against concurrent writes and stored as an immutable generation in `cas/generations/<sha256>.json`. Invalid edits leave the last accepted configuration active and expose diagnostics via `owlagent config validate` and `/settings/diagnostics`.

## Five-provider OAuth pools and weighted groups

Credentials live under the private `auth/` directory (inside the `0700` data root) as mode-`0600` files (`api_keys.json`, `oauth_accounts.json`, `oauth/<account_id>.json`), separate from YAML, SQLite, and Run history. The daemon owns one SDK `RotationOwner` per provider and account.

| Provider           | Implicit prefix  | Login flows (`--flow`)             | Notes                                                                    |
| ------------------ | ---------------- | ---------------------------------- | ------------------------------------------------------------------------ |
| **Codex**          | `codex/`         | `device-code`, `loopback`, `paste` | Supports `owlagent auth import codex`, weighted groups, and live quotas  |
| **ChatGPT**        | `chatgpt/`       | `loopback`, `paste`                | Public-client PKCE; kept independent from Codex                          |
| **Copilot**        | `copilot/`       | `device-code`                      | Live quota cache (10 min); optional shared Copilot CLI read-only binding |
| **Grok**           | `grok/`          | `device-code`, `loopback`, `paste` | Supports `owlagent auth import grok` and weighted groups                 |
| **Google AI Plan** | `google_ai_plan/`| `loopback`, `paste`                | Requires `--client-id` and `--client-secret-ref`                         |

Manage API keys and subscription accounts from either the WebUI (`/settings/accounts`) or the CLI:

```bash
# Store a static API key for the implicit `openai` provider (reads from hidden terminal prompt or stdin)
# A custom key name such as `openai_main` requires `auth: { key_ref: openai_main }` on a provider entry
owlagent auth key set openai

# Sign in to subscription providers
owlagent auth login codex
owlagent auth login copilot
owlagent auth login google-ai-plan --client-id <id> --client-secret-ref google_oauth_secret

# Adopt an existing local Codex or Grok CLI credential once (read-only copy)
owlagent auth import codex

# Inspect, pause, or resume pool members without logging out
owlagent auth list
owlagent auth pause <account_id>
owlagent auth resume <account_id>
```

### Pool routing and `subscription_groups`

A subscription provider supports `strategy: ordered` (prefer the first healthy account) or `strategy: round_robin` (rotate new Threads while keeping a healthy assignment sticky per Thread), plus `cooldown_seconds`. A `429` places the account in cooldown and a `401` marks it reauth-required; the SDK switches to a healthy fallback automatically on pre-dispatch failures.

For finer routing on **Codex** and **Grok**, define a named `subscription_groups` entry with 1–256 accounts, integer weights from 1 to 1000, `strategy: ordered | weighted`, `allow_credits` (default `false`), and `cooldown_seconds` (default `60`). Included or unknown quota takes precedence over credit-backed accounts, and routing stays strictly within the chosen group.

```yaml
subscription_groups:
  codex-team:
    provider: codex
    strategy: weighted
    allow_credits: false
    cooldown_seconds: 60
    accounts:
      - account: codex_primary   # account ID from `owlagent auth list`
        weight: 3
      - account: codex_secondary
        weight: 1

models:
  coding:
    route: codex/gpt-5.4
    subscription_group: codex-team
```

Automatic prompt caching (`auto_prompt_cache`) defaults to on, applying Anthropic five-minute cache breakpoints and OpenAI-family automatic cache keys at the adapter boundary. OpenAI Responses presets also support explicit `prompt_cache.retained` (`in_memory` or `24h`).

If you use GitHub Copilot CLI on the same machine, the Owner can bind an account from `$COPILOT_HOME/config.json` (or `~/.copilot/config.json`) when its sibling `settings.json` sets `storeTokenPlaintext: true`. OwlAgent reads that grant on demand without copying the token into its own store.

## Daily workbench: TUI, CLI, and embedded WebUI

Every surface attaches to the same daemon over `/api/v1` and `/api/v1/realtime/ws`, sharing live Thread state, approvals, and CRDT composer drafts. Leaving the terminal keeps the daemon and any active Runs alive.

### Interactive TUI shortcuts

| Shortcut                                  | Action                                                                   |
| ----------------------------------------- | ------------------------------------------------------------------------ |
| `Ctrl+T`, `Ctrl+P`, `Ctrl+B`              | Switch Thread, switch Project, toggle sidebar                            |
| `Ctrl+K`, `/`, `@`                        | Command palette, slash commands, local workspace path completion         |
| `Enter`, `Alt+Enter` / `Ctrl+J`           | Send or steer, insert newline (`Shift+Enter` on enhanced keyboards)      |
| `Ctrl+O`, `Ctrl+Y`                        | Toggle tool/reasoning blocks in latest turn, copy reply via OSC 52       |
| `Ctrl+G`, `Ctrl+V`, `/attach <path>`      | Edit draft in `$VISUAL`/`$EDITOR`, paste clipboard image, attach file    |
| `y`, `n`, `d`                             | On an empty composer with a pending approval: approve, deny, or inspect  |
| `PgUp`, `PgDn`, `Ctrl+U`, `Ctrl+D`, `End` | Page scroll, half-page scroll on empty input, or jump to live output     |
| `Esc`, `Ctrl+C`                           | Dismiss picker or request cancel; double `Ctrl+C` flushes and exits TUI  |

Key slash commands in the TUI include `/model`, `/agent`, `/mcp`, `/thinking`, `/fast`, `/pro`, `/compact [instruction]`, `/context`, `/status`, `/executions`, `/usage`, `/ps`, `/notes` (`F2`), `/read`, `/unread`, `/goal`, `/worktree`, `/normal`, `/btw <question>`, and `!cmd` for a local shell command on an empty composer.

### One-shot CLI runs

Use `owlagent run` (alias `exec`) for scripts and terminal pipelines. It streams root assistant text to stdout and tool names to stderr, or newline-delimited JSON with `--json`:

```bash
owlagent run --model openai/gpt-5.4 "Summarize uncommitted changes in this repo"
owlagent run --json "Check failing tests"
```

### Embedded WebUI and standalone PWA

The embedded WebUI serves both English (`en`) and Simplified Chinese (`zh-CN`), exposes a `⌘/Ctrl+K` command palette, `⌘/Ctrl+B` dock toggle, and `⌘/Ctrl+1–6` panel shortcuts, and supports standalone PWA installation. Its root service worker (`/sw.js`) delivers opt-in RFC 8291/8292 Web Push notifications for needed human input, Inbox items, Bot messages, and completed Runs without caching application API responses.

Next: coordinate Native and ACP agents, Goals, Schedules, and CRDT drafts in [Sessions, Goals, and multi-agent collaboration](./app-collaboration).
