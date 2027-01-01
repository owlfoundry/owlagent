# Application upgrades and distribution

OwlAgent replaces a user-owned executable in place. The updater verifies the release before stopping the daemon, opens an isolated trial against the local database, and commits or restores the previous executable and SQLite state. The [application lifecycle](01-daemon-lifecycle-and-security.md) owns normal startup and the [storage contract](02-configuration-and-storage.md) owns schema verification.

## Release selection and trust

Starting with `v0.4.0`, the SDK and application share `vX.Y.Z` tags with optional SemVer prerelease identifiers. The native updater first tries `https://dl.owlfoundry.org/owlagent/`. A pinned `--version vX.Y.Z` selects that version's directory. Otherwise, `latest` contains `vX.Y.Z <manifest-sha256>` followed by a newline and selects a stable release. GitHub discovery examines up to five pages of the repository's Releases API and chooses the greatest stable, published tag with a `release-manifest.json` asset. This skips SDK-only releases. Explicit pins can select prereleases.

The selected origin supplies `release-manifest.json`, `release-manifest.sig`, and the archive. The updater checks an Ed25519 signature over the exact manifest bytes with a public key built into the executable. The version, canonical tag, product (`owlagent`), schema (`1`), protocol, minimum automatic upgrade version, and target-specific archive name, length and SHA-256 bind the download to the release. For mirror discovery, the digest also matches the pointer. The updater accepts same-version checks as no-ops and rejects versions below the installed version or the stable signed high-water mark. An authenticated manifest cannot replace a different digest at the same high-water version. Prereleases do not advance the stable mark.

A mirror selection, transport, compatibility, or integrity failure triggers one whole-origin fallback to GitHub. The updater authenticates GitHub metadata again and applies the same version floor before accepting its artifact. `--source mirror` and `--source github` disable automatic fallback. The native updater uses signed metadata only. Release builds supply the trusted `{key_id: hex_public_key}` map through `OWLAGENT_RELEASE_PUBLIC_KEYS` at build time; a build without trusted keys refuses native release verification.

Bootstrap with `app/scripts/install.sh` on Linux or macOS, or `app/scripts/install.ps1` on Windows. The installers select the native x86-64 or arm64 archive, prefer R2, and verify its SHA-256 against that origin's `SHA256SUMS`. Their GitHub discovery selects the greatest stable, published tag with a `SHA256SUMS` asset. The installers run `--version` and the CodeAct worker self-test on the staged executable before promotion. POSIX replaces the destination in one rename. Windows renames the previous executable aside, then promotes the staged one; if promotion fails and the destination is absent, the installer restores the previous executable. A running old executable can remain at the backup path until its process exits. Initial installation trusts HTTPS and does not register a service. A pinned GitHub bootstrap does not need the POSIX installer's Python-based stable-tag discovery. Use the native updater for signed, transactionally recoverable upgrades of an existing installation.

## Publishing application releases

The unified release workflow (`.github/workflows/release.yml`) accepts a new, non-forced version tag on a commit reachable from `main`. It verifies the SDK crates and builds the six native application targets in parallel. After the signed bundle passes verification, crates.io Trusted Publishing publishes all eight SDK crates in dependency order. Application publication starts after the SDK succeeds and creates one GitHub Release titled `OwlAgent <tag>` with notes covering the repository since the previous stable tag.

The repository variable `OWLAGENT_RELEASE_PUBLIC_KEYS` overrides the public map in `app/release-keys.json`. An empty or malformed map fails preparation. The signing job uses the unencrypted Ed25519 PEM key from `OWLAGENT_RELEASE_SIGNING_KEY` and the corresponding repository variable `OWLAGENT_RELEASE_KEY_ID`, which defaults to `owlagent-2027-01`. The private key must match the public key embedded in the binaries. Store the signing key and R2 credentials as secrets in the protected `release` environment and restrict that environment to `v*` tags. Protect tag creation and changes with a tag ruleset. The manifest records the checked-in protocol constant; the initial release uses `breaking: false` and `min_auto_upgrade_from: "0.0.0"`.

Each Unix target ships a `.tar.gz` (native updater and installer) and `.tar.zst` (alternate download); Windows targets ship a `.zip`. All ten archives contain the executable and the root `LICENSE`. Each version publishes 15 assets to GitHub and to `https://dl.owlfoundry.org/owlagent/vX.Y.Z/`: ten archives, `install.sh`, `install.ps1`, `SHA256SUMS`, `release-manifest.json`, and `release-manifest.sig`. `SHA256SUMS` covers the archives and both installers; the signed manifest lists only the six archives used by the native updater. R2 versioned objects are write-once; a rerun can reuse an existing object or GitHub Release only when its asset bytes match. After both origins have the stable release, publication advances the mirror's `latest` pointer and updates the unversioned `https://dl.owlfoundry.org/owlagent/install.sh` and `install.ps1` bootstrap pointers (`no-cache`) without rolling them back to an older version. Prereleases never advance `latest` or the root bootstrap pointers.

A manual run takes an unprefixed version (default `0.4.0`) and requires `dry_run=true`. It generates an ephemeral Ed25519 key, signs in `app-release-rehearsal`, and verifies the resulting bundle without publishing. Its disposable key artifact is retained for one day, is not a production trust root, and must never be promoted alongside a production release.

## User supervision and authority

`owlagent service install|uninstall|start|stop|restart|status` controls the registered user service for one data root. `service install --manager detached|systemd-user|launchd|windows-task` selects an eligible backend. The default is the native user manager; unregistered CLI startup uses detached mode. Registration records the executable, data and account-state directories and configuration. Startup discovery records the observed launch mode and supervisor. Supervised transactions verify the registration and the live manager's process identity before touching the service. Stale discovery does not retain ownership after a daemon exits. `service start` reports success only after the daemon authenticates; `service restart` also verifies a new instance ID.

| Supervisor              | Stop and start behavior                                                                                                                  |
| ----------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Detached                | Starts a daemon with independent stdio. Requests authenticated, instance-fenced shutdown.                                                |
| Linux systemd user unit | Starts through `systemctl --user`, resetting failed state first. The unit restarts on failure after two seconds.                         |
| macOS LaunchAgent       | Registers a new plist inode. Waits for `bootout` to unload the job. Starts with `bootstrap` or `kickstart` if already loaded.            |
| Windows Task Scheduler  | Uses an interactive, least-privilege logon task. Disables the task and ends any trial before rollback, then restores the intended state. |

A foreground daemon (including tmux), a system-managed service, a container, a package-manager installation, and a `--remote` invocation are check-only. Mutating lifecycle operations on an external deployment remain with the operator. Registered roots and roots with a pending transaction do not auto-spawn or automatically restart on CLI protocol skew.

## Transaction and recovery

`owlagent update --check` authenticates release metadata without replacing an executable or stopping a daemon. `owlagent update` starts an isolated copy of the old executable as the updater. The helper owns the account-scoped installation mutex and the data-root transaction lock; it is the sole journal writer. Normal startup holds shared installation and data-root upgrade locks until it acquires its data-root singleton lock. Daemons at different data roots can start concurrently from the same executable. A normal daemon obtains a shared image lock before its singleton lock. Binary replacement and SQLite restoration need exclusive ownership. The account has one active transaction record, scoped to the selected executable and data root. Either match blocks unrelated startup and names the only admitted trial. It also prevents an interrupted update from silently becoming a normal boot.

```mermaid
stateDiagram-v2
    [*] --> Prepared: admit helper
    Prepared --> Aborted: no update or preflight failure
    Prepared --> Stopping: verified artifact
    Stopping --> Swapping: SQLite snapshot ready
    Swapping --> Trial: executable replaced
    Trial --> Committed: validated one-shot or HTTP probe
    Stopping --> RollingBack: failed or interrupted
    Swapping --> RollingBack: failed or interrupted
    Trial --> RollingBack: failed or interrupted
    RollingBack --> RollbackCommitted: restore previous release
    Committed --> [*]: converge startup and clean up
    RollbackCommitted --> [*]: converge startup and clean up
    Aborted --> [*]
```

For a live daemon the helper requests an idle, instance-fenced shutdown with a planned-restart marker. The old daemon closes its database handles before the helper snapshots it with SQLite `VACUUM INTO` outside `query_only`. The new executable replaces the old one through a fresh inode and same-filesystem rename. Windows renames the installed image aside before promoting the candidate. The journal records swap intent before either rename.

Cold probation (`--probation-oneshot`) runs migrations, SQLite checks and the CodeAct worker self-test, writes its pass receipt, and exits without binding or publishing daemon discovery. Hot probation binds the previous loopback address, writes a private `trial_ready.json` with a one-shot token, and answers one HTTP readiness probe before the helper publishes `committed`. It opens business traffic after observing the durable decision. It restores eligible local browser sessions from a private, single-use, two-minute handoff, and consumes the planned-restart marker through `ThreadBus` recovery. An ephemeral bind may choose a different port if the previous one is unavailable, including when restarting after rollback or recovery. The trial has no minimum soak interval; actual interruption depends on database size, migration work, and the supervisor.

On a pre-commit failure the helper revokes trial admission, acquires the database lock, quarantines candidate database files, and checks for zero WAL, SHM and rollback-journal sidecars before restoring the verified backup. The restored image uses WAL. If no database existed, rollback restores its absence. The helper restores the original executable only when its recorded digest matches, and writes `rollback_committed` before returning control to the previous supervisor. A committed decision is never reversed by recovery. `owlagent update --recover` converges the recorded decision or restores an interrupted pre-commit transaction. If a lock, digest, or supervisor prevents recovery, the journal and available backup remain available for the operator.

## HTTP surface

- `GET /api/v1/update` checks an optional `version` and `source`, and returns the installed and available versions and check-only status.
- `POST /api/v1/update` requires an authenticated same-origin loopback request, the CSRF header, an explicit confirmation, and the current daemon instance ID. Proxy-forwarded requests and configurations permitting additional origins cannot apply an update. The daemon acknowledges durable admission with `202 { "txn_id": "…" }`, independently of completion.
- `GET /api/v1/update/{txn_id}` reads that transaction's journal status under ordinary daemon authentication. Reconnect through normal discovery after a daemon restart. The journal is the authority for the outcome of a successfully acknowledged transaction.

The [OpenAPI snapshot](openapi.json) owns the exact request and response shapes.

## Installing the compatible Envd runtime

`owlagent envd update` and `POST /api/v1/envd/reinstall` install the Envd version pinned by the OwlAgent release. They download the pinned archive over HTTPS from the upstream Agent Foundation GitHub release `release/a13n-envd-v1.2.2`. The signed OwlAgent executable carries the expected archive size and SHA-256 for each target; the installer does not use an online checksum as a trust anchor. It verifies both values, extracts only safe archive members, runs the staged binary's `--version`, and atomically replaces the managed executable under the data root. A failure preserves the prior installation. An explicit `envd.binary` is never overwritten.
