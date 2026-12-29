# OAuth and credential stores

The daemon owns credential rotation. Keep one shared SDK rotation owner per provider and account. The private `auth/` directory contains `api_keys.json`, an `oauth_accounts.json` registry and `oauth/<account_id>.json` records. Write private files atomically with Unix mode `0600`. Expose references and login status, never raw tokens, in configuration, SQLite, display history or Run compositions.

## Provider binding contract

- **Codex:** device code or loopback, with explicit one-time adoption of a local account. Preserve the ID token, model affinity and account groups; keep turn state Run-local.
- **ChatGPT:** public-client PKCE with loopback or pasted callback. Retain the issued client ID and installation identity across logout. Keep this account separate from Codex.
- **Copilot:** device login uses an atomic store. External CLI files are access-only and remain in place.
- **Grok:** device or OIDC PKCE login and explicit local adoption. Persist refresh reservation before exchange.
- **Google AI Plan:** operator OAuth client, PKCE, subject binding, DPoP key and nonce, and absolute refresh expiry stay together in the private account record.

Codex and ChatGPT use single-owner rotation. Atomic providers persist a reservation before a refresh can become uncertain. Interactive login sessions expire after 15 minutes. These provider contracts are separate from the [daemon session cookie](01-daemon-lifecycle-and-security.md#http-authority).
