# TUI, WebUI and Desktop seams

All surfaces attach through the [application protocol](04-http-ws-and-multi-surface-sync.md). Multiple clients can observe the same Thread, submit steering and compete for a revision-fenced approval. The TUI never subscribes to shared draft state. The embedded WebUI removes the login fragment immediately and exchanges its key for an HTTP-only session. Cache hashed assets immutably; revalidate the HTML shell.

## Reserved Desktop contracts

- **Browser:** `/api/v1/browsers/attach` accepts `browser.hello` with `browser_key`, `tab_access`, `supports_resize` and `protocol` (`cdp.v1`). Follow with ordered CDP messages. `owlagent.control` transfers control through takeover and handback. Retire the browser binding on disconnect.
- **Ordinary computer use:** register a loopback Streamable HTTP MCP server under explicit Host authority. Only approved inline tools enter the CodeAct catalog.
- **Live computer use:** Desktop owns the latency-sensitive `Agent::live` loop. It obtains configuration through `/api/v1/computer/config` and publishes compact display and harness cuts to `/api/v1/threads/thread_computer/checkpoints` with the expected cut and writer epoch. It never opens the daemon database.
