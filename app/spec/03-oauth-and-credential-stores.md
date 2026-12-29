# OAuth and credential stores

The daemon owns credential rotation. Keep one shared SDK rotation owner per provider and account. The private `auth/` directory contains `api_keys.json`, an `oauth_accounts.json` registry and `oauth/<account_id>.json` records. Write private files atomically with Unix mode `0600`. Expose references and login status, never raw tokens, in configuration, SQLite, display history or Run compositions.

## Account API

`GET /api/v1/auth/accounts` returns account IDs, provider names, states and key references. `PUT /api/v1/auth/keys/{ref}` replaces a secret; `GET` reports whether the reference is configured. `DELETE` removes it. The daemon registers private paths with Direct Local before writing and syncs each replacement before rename.

Start a login with `POST /api/v1/auth/login/{provider}` and check `GET /api/v1/auth/login/sessions/{id}` for completion. Sessions live in one daemon for at most 15 minutes. Use `device_code` for Codex, Copilot or Grok. Codex, ChatGPT, Grok and Google AI Plan support `loopback` or `paste`; submit a pasted redirect URL to the session's `/callback` endpoint. Callback acceptance precedes code exchange and installation. Logout retires the selected provider account.

Model configuration selects an `auth.kind` and `account_id` for a subscription. Runs and catalog requests share the account's SDK subscription and refresh operation. `/api/v1/models/probe` and `/api/v1/models/discover` use the SDK's bounded API-key provider requests or the ChatGPT and Copilot subscription catalogs. Unsupported catalog operations fail without falling back to another credential.

## Provider binding contract

- **Codex:** device code or loopback, with explicit one-time adoption of a local account. Preserve the ID token, model affinity and account groups; keep turn state Run-local.
- **ChatGPT:** public-client PKCE with loopback or pasted callback. Retain the issued client ID and installation identity across logout. Keep this account separate from Codex.
- **Copilot:** device login uses an atomic store. External CLI files are access-only and remain in place.
- **Grok:** device or OIDC PKCE login and explicit local adoption. Persist refresh reservation before exchange.
- **Google AI Plan:** operator OAuth client, PKCE, subject binding, DPoP key and nonce, and absolute refresh expiry stay together in the private account record.

Codex and ChatGPT use single-owner rotation. Atomic providers persist a reservation before a refresh can become uncertain. Interactive login sessions expire after 15 minutes. These provider contracts are separate from the [daemon session cookie](01-daemon-lifecycle-and-security.md#http-authority).
