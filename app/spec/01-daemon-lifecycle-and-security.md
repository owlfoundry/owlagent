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

Probe `/api/v1/status` directly without proxies or redirects. Check the instance and versions against discovery. A matching protocol permits different binary versions with a diagnostic. A protocol mismatch permits automatic replacement only for an idle local daemon. Remote clients, foreground instances and active Runs fail closed. Shutdown requires `expected_instance_id`; wait for lock release before replacement.

## HTTP authority

Loopback uses an explicit key from `--api-key-file` or `OWLAGENT_API_KEY`, otherwise a fresh 256-bit secret. Only generated keys appear in the foreground fragment URL. Non-loopback requires an explicit key. The explicit `--dangerously-skip-permissions` exception disables key checks only when no key was provided.

- Reject `api_key` or `token` query parameters with `400`. Check Host against the listener, applicable loopback authorities and configured WebUI origins. Reject untrusted authorities with `403`.
- Compare SHA-256 digests of Bearer credentials in constant time. Browser login exchanges a key for a random `HttpOnly; SameSite=Lax; Path=/api` cookie, adding `Secure` on trusted HTTPS. Keep at most 64 sessions with seven days of sliding validity. Logout revokes the current session; restart invalidates all cookies.
- Login and cookie mutations require both a matching or explicitly allowed Origin and `X-OwlAgent-Csrf: 1`. Cookie WebSocket upgrades require a validated Origin. Never enable permissive CORS. Apply `no-store`, CSP, frame denial and MIME sniffing protection to API responses, including failures.

## Drain

Stop accepting connections on shutdown, SIGINT or SIGTERM. Drain HTTP under a 15-second budget and abort stalled connections. Close workers and private blob storage, checkpoint the SQLite WAL with `TRUNCATE`, remove `runtime.json`, then release ownership. The Run supervisor reserves restart handoffs at checkpointed boundaries; an HTTP shutdown acknowledgement alone does not prove process exit.
