# OAuth and credential stores

The daemon owns credential rotation. Keep one shared SDK rotation owner per provider and account. The private `auth/` directory contains `api_keys.json`, an `oauth_accounts.json` registry and `oauth/<account_id>.json` records. Write private files atomically with Unix mode `0600`. Expose references and login status, never raw tokens, in configuration, SQLite, display history or Run compositions.

## Account API

`GET /api/v1/auth/accounts` returns account IDs, provider names, labels, enabled state, health and key references. `PATCH /api/v1/auth/accounts/{account_id}` changes a label or enables/disables an account without rotating its credentials. The versioned account registry reads the original account map and stores structured metadata on the next write. Same-account login replaces the rotation owner, increments `login_revision` and clears prior health and cooldown. The login revision is not reused within the daemon, even across logout and a later login. A stale in-flight result cannot change the replacement's health.

`PUT /api/v1/auth/keys/{ref}` replaces a secret; `GET` reports whether the reference is configured. `DELETE` removes it. The daemon syncs each replacement before rename.

Start a login with `POST /api/v1/auth/login/{provider}` and check `GET /api/v1/auth/login/sessions/{id}` for completion. Sessions live in one daemon for at most 15 minutes. Use `device_code` for Codex, Copilot or Grok. Codex, ChatGPT, Grok and Google AI Plan support `loopback` or `paste`; submit a pasted redirect URL to the session's `/callback` endpoint. Callback acceptance precedes code exchange and installation. Logout retires the selected provider account.

`POST /api/v1/auth/import/{provider}` explicitly adopts an existing Codex or Grok account on the daemon host. It reads the source file without modifying it or retaining a live link. Copilot CLI JSONC is not imported.

## Subscription pools

A subscription provider declares optional ordered account IDs, `strategy` (`ordered` or `round_robin`) and `cooldown_seconds`. Without an explicit account list, eligible accounts of that provider form the pool. `ordered` prefers the first healthy account. `round_robin` rotates new Thread assignments and keeps a healthy assignment for later Runs of the same Thread in the current daemon instance. Disabled, cooling-down and reauth-required accounts are not eligible.

A Run binds the selected route and eligible fallback routes. A static API provider uses its configured provider ID as the account identity, even when several configurations share a gateway endpoint. The SDK can switch accounts only on eligible pre-dispatch failures. A 429 applies cooldown; a 401 marks the account reauth-required. When a healthy fallback answers, it can become the sticky account. Runs and catalog requests share the account's SDK subscription and refresh operation. `/api/v1/models/probe` and `/api/v1/models/discover` use bounded SDK API-key calls or a supported subscription catalog; they do not try a different credential to emulate an unsupported catalog.

A Native model preset can select a named `subscription_group`. Codex and Grok groups contain 1–256 distinct accounts with weights from 1 to 1000. `ordered` preserves preference order; `weighted` selects a stable weighted order for the model and current login revisions. Included or unknown quota takes precedence over accounts that require credits. `allow_credits` defaults to `false`; `cooldown_seconds` defaults to 60. There is no implicit fallback outside the chosen group. Before dispatch, the daemon rechecks account health, selection, cooldown, and known included quota. SDK fallback can change routes only before dispatch is proven; it cannot replay an uncertain provider call.

## Live quotas

`GET /auth/quotas` returns cached summaries and offers a refresh. `POST /auth/quotas/refresh` requests refresh subject to the ten-second debounce. The daemon shares in-flight work and bounds refresh concurrency. An asynchronous cache update emits `summary.invalidation` with `kind: quota`; refetch the quota list for the authoritative observation. Codex and Copilot use their SDK quota endpoints. The Copilot cache has a ten-minute refresh interval. For an Antigravity ACP preset, the daemon invokes the resolved executable with `--log-file <null-device> usage --json`, a 15-second timeout and a 256 KiB output limit; its cache interval is three minutes. Antigravity does not use Google OAuth. A transient failure preserves the last successful observation as stale. Logout and a credential proven invalid remove its quota from selection and display.

## Copilot CLI binding

The Owner may select an App-managed Copilot account or an account from the shared Copilot CLI file. The daemon reads `$COPILOT_HOME/config.json` or `~/.copilot/config.json` only when the adjacent `settings.json` explicitly enables `storeTokenPlaintext`. The selected GitHub identity and its grant are re-read for access-only SDK binding; the daemon does not copy the token. Unbind changes the App selection only. Signing out of the shared file requires confirmation and the file revision, then removes the selected user's token fields. App logout never silently changes the file.

## Provider binding contract

- **Codex:** device code or loopback, with explicit one-time adoption of a local account. Preserve the ID token, model affinity and account groups; keep turn state Run-local.
- **ChatGPT:** public-client PKCE with loopback or pasted callback. Retain the issued client ID and installation identity across logout. Keep this account separate from Codex.
- **Copilot:** device login uses an atomic store.
- **Grok:** device or OIDC PKCE login and explicit local adoption. Persist refresh reservation before exchange.
- **Google AI Plan:** operator OAuth client, PKCE, subject binding, DPoP key and nonce, and absolute refresh expiry stay together in the private account record.

Codex and ChatGPT use single-owner rotation. Atomic providers persist a reservation before a refresh can become uncertain. These provider contracts are separate from the [daemon session cookie](01-daemon-lifecycle-and-security.md#http-authority).

Automatic prompt caching defaults to on. `auto_prompt_cache` accepts `true`/`false`, `all`/`off`, or `{ default, anthropic?, openai? }` with the same switch values. The daemon applies Anthropic's supported five-minute cache breakpoints and OpenAI-family automatic cache-key policy at the adapter boundary. Explicit OpenAI Responses retention remains a capability-checked model setting; the global switch does not set a retention period.

## MCP OAuth

An explicitly configured HTTP MCP server can use OAuth discovery, Dynamic Client Registration and PKCE. Explicit login starts with an unauthenticated `initialize`. Configured transport headers apply to that request only. On `2xx`, discovery requires Protected Resource Metadata bound to the configured MCP URL. On `401`, it tries protected metadata first and may discover an authorization server at the exact MCP origin only when protected metadata is absent. A rate-limited, unavailable or invalid metadata candidate does not allow that fallback; discovery can still use a valid later candidate. Other initialize failures stop discovery.

The authorization metadata and callback issuer match the advertised issuer exactly. Legacy discovery accepts the origin with or without its trailing slash, then pins the exact returned issuer for callback validation. If the server advertises issuer responses, a callback without `iss` fails. A refresh-capable client keeps advertised `offline_access` unless an explicit scope overrides it. `client_secret_basic` credentials appear only in the Authorization header of token requests.

The WebUI uses `GET /oauth/mcp/callback` on the daemon listener. The callback validates a single-use state and an initiating browser cookie (`HttpOnly`, `SameSite=Lax`, callback path, and `Secure` on HTTPS) for ten minutes. It only accepts the exact initiating loopback origin at the daemon port or a specifically configured HTTPS origin; a wildcard cannot authorize consent. The callback response contains no code, credentials or token. For an HTTPS origin, the TLS-terminating ingress must preserve the public Host and forward the callback only from the matching HTTPS listener, never from a plaintext listener. The daemon does not infer HTTPS from client-supplied forwarding headers. The CLI retains independent loopback and pasted callback flows.

The daemon writes private token state to `auth/mcp_oauth/<server_id>.json`. It does not replay an uncertain refresh reservation after restart. MCP credentials are independent of model subscription pools and are never sent to an ACP peer as bridge credentials.
