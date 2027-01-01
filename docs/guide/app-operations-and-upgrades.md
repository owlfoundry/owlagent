---
title: Service supervision, diagnostics, and signed atomic upgrades
description: Run OwlAgent under systemd, launchd, or Windows Task Scheduler, monitor live SQLite/WAL metrics, and perform Ed25519-signed upgrades with automatic rollback.
---

# Service management, diagnostics, and atomic upgrades

OwlAgent operates cleanly as a background user service or a foreground server, exposes live process and SQLite diagnostics without leaking private state, and replaces its own executable through an Ed25519-verified upgrade transaction with `VACUUM INTO` probation and automatic rollback.

## User service supervision (`owlagent service`)

Register a user-owned supervisor for a data root with `owlagent service`:

```bash
# Register the default native user manager (systemd-user, launchd, or windows-task)
owlagent service install
owlagent service start
owlagent service status
owlagent service restart
owlagent service stop
owlagent service uninstall
```

Pass `--manager detached|systemd-user|launchd|windows-task` to `service install` to pick a backend explicitly:

| Supervisor              | Lifecycle behavior                                                                                                     |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `detached`              | Starts a detached daemon with independent stdio and stops it through authenticated, instance-fenced shutdown           |
| `systemd-user` (Linux)  | Manages a user unit via `systemctl --user`, resets failed state on start, and restarts automatically after two seconds |
| `launchd` (macOS)       | Installs a LaunchAgent plist on a new inode, waits for `bootout` on stop, and starts via `bootstrap` or `kickstart`    |
| `windows-task` (Windows)| Registers an interactive, least-privilege logon task; disables the task during rollback before restoring normal state  |

`service start` succeeds only after the daemon responds to an authenticated status probe, and `service restart` verifies a new instance ID. For ad-hoc local control outside a registered service, use `owlagent daemon status|stop|restart`.

External deployments — foreground `owlagent server` (including tmux), system-managed `systemd`, containers, package-manager binaries, and `--remote` clients — are treated as **check-only** for upgrades so lifecycle authority remains with the operator.

### Network deployment checklist

When exposing `owlagent server` beyond loopback (`--host 0.0.0.0` or a LAN address):

- Supply an explicit API key via `--api-key-file` or `OWLAGENT_API_KEY` (required for non-loopback binds).
- Configure `webui.allowed_origins` explicitly for browser Host, Origin, and CSRF checks; preserve the public `Host` header at your TLS reverse proxy.
- Pass `--no-share-computer` when Host files, Git, PTY, and desktop controls should stay off.
- If enabling `webui.mcp_apps`, host the sandbox on a dedicated HTTPS `public_url` on a separate hostname behind a credential-free reverse proxy.

## Runtime diagnostics and SQLite/WAL governance

Open **Settings → Health & updates** (`/settings/diagnostics`) in the WebUI to inspect daemon health and live runtime counters without mutating state. The page combines three owner-only read endpoints:

- **`GET /api/v1/status` and `GET /api/v1/config/status`:** daemon binary version, wire protocol version, active Runs, and configuration validation diagnostics.
- **`GET /api/v1/diagnostics/runtime` (`Cache-Control: no-store`):** returns a runtime snapshot excluding application IDs, credentials, paths, message text, and socket endpoints:
  - `process` — daemon `pid` and `uptime_seconds` on all platforms; `rss_bytes`, `virtual_bytes`, `swap_bytes`, `os_threads`, `fd_counts`, and daemon-inode `tcp_states` are collected on Linux (reported as `null` where unavailable).
  - `components` — live object counts across subscriptions, sessions, and active subsystems.
  - `sqlite` — database file size, WAL/SHM sizes, and page statistics.

Click **Refresh** in the diagnostics view to take a fresh sample without reconnecting.

### Storage and retention maintenance

The daemon runs bundled SQLite in WAL mode with `synchronous=FULL`, incremental auto-vacuum on new databases, one FIFO writer, and eight read-only connections. Graceful shutdown drains HTTP within 15 seconds, checkpoints the WAL with `TRUNCATE`, removes `runtime.json`, and releases `daemon.lock`.

Configure automatic Thread-family lifecycle retention in `owlagent.yaml`:

```yaml
retention:
  inactivity_archive_days: never     # positive integer days or never
  archived_delete_days: never        # positive integer days or never
  subagent_detail_retention_days: 7  # trims settled async child replay pages while keeping receipts
```

Active Runs, unfinished Schedule occurrences, pending approvals or interactions, unresolved effects, active retained executions, running or waiting Goals, undelivered mailbox items, nonempty unsent drafts, open (unresolved) Inbox items, stars, and pins protect a Thread family from archival or deletion. An enabled Schedule without an unfinished occurrence does not block automatic archival of its target Thread; archiving the target pauses attached Schedules with `paused_reason: target_archived`. Hourly maintenance reclaims unreferenced CAS snapshots only after two observations at least one hour apart with an idle lease check, retires unpinned SDK blobs, and reclaims free SQLite pages during idle windows.

## Signed atomic upgrades (`owlagent update`)

Verify and apply signed releases from the CLI or the WebUI (**Settings → Health & updates**, same-origin loopback only):

```bash
# Authenticate release metadata without touching the binary or daemon
owlagent update --check

# Apply the latest stable signed release (R2 mirror first, GitHub fallback)
owlagent update

# Pin a specific unified release tag or force one origin
owlagent update --version v0.4.1 --source github

# Converge or roll back an interrupted pre-commit upgrade transaction
owlagent update --recover
```

### Trust model and downgrade protection

1. Starting from `v0.4.1`, root SDK crates and the `owlagent` single binary release together under unified `vX.Y.Z` tags and shared GitHub Releases. The updater resolves the release from `https://dl.owlfoundry.org/owlagent/` (`latest` pointer or `https://dl.owlfoundry.org/owlagent/vX.Y.Z/` for `--version vX.Y.Z`) and performs one whole-origin fallback to GitHub Releases on transport or integrity failure unless `--source` is pinned. GitHub discovery filters releases by the presence of `release-manifest.json` so earlier SDK-only releases (`v0.1.0`–`v0.3.0`) are skipped automatically.
2. It verifies `release-manifest.sig` with the Ed25519 public key built into the binary (`OWLAGENT_RELEASE_PUBLIC_KEYS`) over the exact bytes of `release-manifest.json`, then checks the archive length and SHA-256 against the signed manifest.
3. Versions older than the installed binary or the signed stable high-water mark are rejected; prereleases require explicit `--version` selection and leave the stable high-water mark unchanged.

### Atomic swap, `VACUUM INTO` probation, and rollback

```mermaid Transactional upgrade state machine with isolated SQLite snapshot and automatic rollback.
stateDiagram-v2
    [*] --> Prepared: acquire account & data-root locks
    Prepared --> Aborted: up to date or preflight failed
    Prepared --> Stopping: Ed25519 manifest & archive verified
    Stopping --> Swapping: idle daemon stopped, VACUUM INTO snapshot ready
    Swapping --> Trial: executable swapped (POSIX rename / Windows move-aside)
    Trial --> Committed: probation passed & decision recorded
    Stopping --> RollingBack: failure or interruption
    Swapping --> RollingBack: failure or interruption
    Trial --> RollingBack: failure or interruption
    RollingBack --> RollbackCommitted: restore verified executable & SQLite backup
    Committed --> [*]
    RollbackCommitted --> [*]
    Aborted --> [*]
```

- **Isolation & backup:** `owlagent update` launches an isolated copy of the current executable as the sole journal writer, requests an idle instance-fenced shutdown with a planned-restart marker, and snapshots SQLite with `VACUUM INTO` after all database handles close.
- **Probation:** After replacing the executable (an atomic same-filesystem `rename` on POSIX; on Windows, moving the installed image aside before moving the candidate into place, with a brief path window and restore on promotion failure), the candidate executes either **cold probation** (`--probation-oneshot`: migrations, SQLite checks, and `__codeact-worker --self-test`) or **hot probation** (binding the previous loopback address and passing a one-shot HTTP readiness probe before admitting normal traffic and restoring unexpired browser sessions).
- **Automatic rollback:** Any failure before `Committed` revokes trial admission, quarantines candidate database files (verifying zero WAL/SHM/journal sidecars), restores the verified SQLite backup and digest-checked original executable, and returns control to the supervisor.

## Manage the pinned Envd runtime (`owlagent envd`)

Install or inspect the local `a13n-envd` runtime pinned to your OwlAgent release:

```bash
owlagent envd update   # Downloads pinned a13n-envd directly from upstream GitHub Releases and verifies embedded size + SHA-256
owlagent envd status   # Reports installed version, required version, source, and connected devices
owlagent envd start
owlagent envd check
owlagent envd stop
```

`owlagent envd update` (and `POST /api/v1/envd/reinstall`) downloads the compatible `a13n-envd` release pinned by your OwlAgent version directly from upstream `converge-ai-labs/agent-foundation` GitHub Releases (with no OwlFoundry R2 mirror). It verifies the archive size and SHA-256 embedded directly in the signed `owlagent` binary, checks `--version` on the staged executable, and replaces the managed binary atomically while leaving any explicit `envd.binary` path untouched.

Configure local sandbox policy with `envd.sandbox.mode` (`restricted` default, `filesystem`, or `disabled`). When a `sandbox` profile is requested, the daemon probes host capabilities and fails closed if the isolation policy cannot be established. Remote Devices can also connect over reverse EIP v1 WebSocket using `a13n-envd connect` with interactive verification-code approval.
