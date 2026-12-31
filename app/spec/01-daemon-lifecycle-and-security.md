# Daemon lifecycle and security

Resolve configuration from `--config`, `OWLAGENT_CONFIG`, then `~/.owlagent/owlagent.yaml`. Resolve data from `--data-root`, `OWLAGENT_DATA_ROOT`, then `data/` beside the configuration. Bootstrap never depends on editable YAML. Use a private data directory (Unix `0700`).

```mermaid
stateDiagram-v2
    [*] --> Locked: exclusive daemon.lock
    Locked --> Listening: protect files, migrate, bind
    Listening --> Published: atomic runtime.json
    Published --> Draining: shutdown or termination signal
    Draining --> [*]: close stores, remove discovery, unlock
```

## Discovery and compatibility

Keep `daemon.lock` permanently. Its owner takes the OS lock non-blockingly and explicitly unlocks on drop. An auto-spawn loser exits successfully. `spawn.lock` serializes local launch decisions; recheck discovery under the lock before spawning a detached child. The default local listener is `127.0.0.1:0`; foreground `server` defaults to `127.0.0.1:7420`.

Publish `runtime.json` using an exclusive sibling temporary file, Unix mode `0600`, file sync, close, rename and directory sync on Unix. Record schema, endpoint, bind mode, PID, start time, instance, protocol and binary versions and API key. Advertise wildcard binds through the corresponding loopback address. Local discovery rejects symlinks and, on Unix, incorrect ownership or permissions.

Probe `/api/v1/status` directly without proxies or redirects. The response reports `share_computer`, `auth_required`, `sharing_enabled`, and `inbound_mcp_enabled` so clients can hide unavailable entry points. These flags do not authorize requests. Check the instance and versions against discovery. A matching protocol permits different binary versions with a diagnostic. A protocol mismatch permits automatic replacement only for an idle local daemon. Remote clients, foreground instances and active Runs fail closed. Shutdown requires `expected_instance_id`; wait for lock release before replacement.

A shutdown request can mark a planned restart. The next daemon consumes this marker once and resumes eligible mailbox and Goal work under the [collaboration contract](04-http-ws-and-multi-surface-sync.md#thread-collaboration). A plain stop does not mark a planned restart.

## HTTP authority

Loopback uses an explicit key from `--api-key-file` or `OWLAGENT_API_KEY`, otherwise a fresh 256-bit secret. Only generated keys appear in the foreground fragment URL. Non-loopback requires an explicit key. The explicit `--dangerously-skip-permissions` exception disables key checks only when no key was provided.

- Reject `api_key` or `token` query parameters with `400`. Check Host against the listener, applicable loopback authorities and configured WebUI origins. Reject untrusted authorities with `403`.
- Compare SHA-256 digests of Bearer credentials in constant time. Browser login exchanges a key for a random `HttpOnly; SameSite=Lax; Path=/api` cookie, adding `Secure` on trusted HTTPS. Keep at most 64 sessions with seven days of sliding validity. Logout revokes the current session; restart invalidates all cookies.
- Login and cookie mutations require both a matching or explicitly allowed Origin and `X-OwlAgent-Csrf: 1`. Cookie WebSocket upgrades require a validated Origin. Never enable permissive CORS. Apply CSP, frame denial and MIME sniffing protection to API responses, including failures. Use `no-store` except for verified [immutable display pages](04-http-ws-and-multi-surface-sync.md#realtime-contract).

## Environment ownership

Both Direct Local profiles bind shell execution to the normal tool approval policy. The `default` profile scopes file operations and shell working directories to the configured workspace roots. The `local` profile adds Host filesystem paths. Native shell commands run as the daemon account. Register [private paths](02-configuration-and-storage.md) before opening them. Shell access carries separate authority.

`POST /api/v1/envd/start` starts the configured binary over SDK stdio. `GET /api/v1/envd` and `POST /api/v1/envd/check` report child liveness and connected devices. Status also reports whether the selected binary is installed, the required version, and its managed or configured source even when the child is offline. A managed install reports its pinned version; status does not execute a configured binary to discover a version. Stop releases the carrier and reaps the child, terminating it if the bounded wait expires.

A reverse EIP v1 carrier connects at `/api/v1/devices/ws` with the Device's bearer credential. The daemon matches one configured device and validates its identity and generation before binding a Run. Cookies and query strings are invalid on this transport. Each acquisition compares the durable binding and records the Device ID, generation, EIP session and reserved owner epoch before attach. A reconnect must advance the epoch; an older carrier cannot remove its replacement.

## Drain

Stop accepting connections on shutdown, SIGINT or SIGTERM. Drain HTTP under a 15-second budget and abort stalled connections. Close workers and private blob storage, checkpoint the SQLite WAL with `TRUNCATE`, remove `runtime.json`, then release ownership. The Run supervisor reserves restart handoffs at checkpointed boundaries; an HTTP shutdown acknowledgement alone does not prove process exit.

User-service registration, external deployment authority, and trial boot admission are defined in [Application upgrades and distribution](07-upgrade-and-distribution.md).

## Host sharing authority

Guest grants do not authorize Host files, transfers, Git, PTY, Device, Envd, browser, Computer, theme, plugin, or MCP App routes. Owner browser mutations and WebSocket upgrades retain the origin and CSRF checks of other owner routes. `--no-share-computer` disables the Host files, transfers, Git, PTY, Host browser, local computer-use tools, and Live Computer surfaces independently of ordinary Run execution. The option does not silently replace an explicitly chosen sandbox environment.

Host paths are limited to configured Project roots, saved local Thread workspace roots, and owner-authorized worktree links. Daemon credentials, runtime state, and object storage are outside the file and Git surfaces. Text writes and uploads compare the previous file revision and replace it atomically. Transfer URLs use short-lived path tokens bound to the request and still require owner authentication. Upload tokens are single-use. Only approved image, audio, video and PDF types can render inline; scriptable content, including SVG and HTML, is downloaded as inert bytes.
