# TUI, WebUI and Desktop seams

All surfaces attach through the [application protocol](04-http-ws-and-multi-surface-sync.md). Multiple clients can observe the same Thread, submit steering and compete for a revision-fenced approval. The TUI never subscribes to shared draft state. The approval dock displays ACP permission labels and Native question choices. A blocking Native question uses a separate answer editor, preserving the unsent prompt. The embedded WebUI removes the login fragment immediately and exchanges its key for an HTTP-only session. Cache hashed assets immutably; revalidate the HTML shell.

Editors and other ACP clients attach through [inbound ACP](08-inbound-acp.md).

## Terminal attachment

`owlagent` opens an alternate screen when both stdin and stdout are terminals. `--project` selects a Project, `--thread` attaches to a Thread and `--remote` selects a server origin. Local startup resolves the current directory when neither selector is supplied. Without a terminal, the bare command prints help.

`owlagent run [--model <spec>] <prompt>` (alias `exec`) attaches before admission, streams only root assistant text to stdout and tool names to stderr, and exits on the observed Run outcome. A new Native Thread requires a configured default or `--model`. `Ctrl+C` requests cancellation once; a second interrupt exits immediately. `--json` writes newline-delimited admission and observation records. A waiting approval exits with the Thread ID for interactive attachment. `auth key set <ref>` reads one secret from stdin or a hidden prompt. `auth login` supports device codes, browser loopback and pasted redirects according to the [provider contract](03-oauth-and-credential-stores.md). `webui` prints a private local fragment URL.

Use `config validate` to check local configuration, `agents list` and `agents probe <id>` to inspect the Agent catalog and ACP peer options, and `mcp list`, `mcp probe <id>`, `mcp login <id>` or `mcp trust <project-id> <server-id> --sha256 <digest>` to manage MCP. `auth list`, `auth import <codex|grok>`, `auth pause <account>` and `auth resume <account>` manage pool membership and health separately from login and logout.

`/model` offers Native presets and accepts a direct `<provider>/<model>` selection. On an ACP Thread it shows the peer's available options instead. `/agent` shows Native and ACP entries and applies the Thread configuration fence. `/mcp` lists configured and Project-local servers and opens a separate review panel with the Project root, transport target and observed digest before trust. On the CLI, inspect the full preview with `mcp list` and supply that digest to `mcp trust --sha256`. Native or ACP approvals and live MCP interactions appear in the focused Thread; an MCP task prompt can stay visible after the originating Run completes.

`/btw <question>` opens a side answer over the focused conversation, even during a main Run. `Esc` dismisses the pane and `Ctrl+Y` copies the side answer. Dismissing the pane, switching Threads, or replacing an active side question cancels that answer. The footer shows an Inbox count only when items are unread. Use `owlagent inbox list [--before <cursor>]`, `inbox read <id>` and `inbox read-all` to inspect or mark items read. The command picker offers retry when the latest authored Run is eligible. `threads drain <id>` explicitly drains pending messages; `threads coordinate <id> --role coordinator` promotes an eligible Thread. Use `run --goal [--max-iterations <n>] <prompt>` to start a Goal. The CLI streams the initial Run and the daemon owns subsequent verification turns.

The terminal subscribes to summary before reading the index. A focus switch fences queued frames from the previous subscription. While a conversation window loads, the terminal queues durable patches and applies only positions beyond the returned watermark. On a position gap the terminal reattaches and reads a new window. On a local reconnect it verifies the current runtime file before switching the socket and HTTP endpoint together. The context meter reads the selected Thread’s token count and context limit from its metadata, independently of loading the conversation window. Each Thread retains its own local composer. Leaving the terminal preserves the daemon and its Runs.

| Input                                     | Action                                                                                            |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------- |
| `Ctrl+T`, `Ctrl+P`, `Ctrl+B`              | Switch Thread, switch Project, toggle sidebar (open the Thread picker below 120 columns)          |
| `Ctrl+K`, `/`, `@`                        | Open commands, complete a slash command, complete a local workspace path                          |
| `Enter`, `Alt+Enter`, `Ctrl+J`            | Send or steer, insert a newline, insert a newline. Enhanced keyboards also support `Shift+Enter`. |
| `Ctrl+O`, `Ctrl+Y`                        | Toggle all tool and reasoning blocks in the latest turn, copy the latest reply via OSC 52         |
| `PgUp`, `PgDn`, `Ctrl+U`, `Ctrl+D`, `End` | Scroll by page; with empty input scroll by half-page or return to live output with `End`          |
| `y`, `n`, `d`                             | With an empty composer and a pending approval: approve, deny or inspect the observed batch        |
| `Esc`, `Ctrl+C`                           | Close the picker or request cancellation; clear input or press twice to exit                      |

With nonempty input, `Ctrl+U` deletes to the line start, `Ctrl+D` deletes forward and `End` moves to the line end. `Ctrl+K` opens commands anywhere in the composer. `@` starts local file completion at the beginning of a word. Bracketed paste never triggers a send. A waiting approval blocks submission and preserves the draft.

Modal pickers capture keyboard input. `Ctrl+U` or `Ctrl+W` clears the query. Navigate with arrows, `Ctrl+N`, `Ctrl+P`, `BackTab`, `PgUp` or `PgDn`. Click a code block to copy it, a project heading to collapse or expand it, or a tool or reasoning row to toggle that block.

Set `OWLAGENT_TUI_CAPTURE` to an output file when running `cargo test --manifest-path app/Cargo.toml -p owlagent-cli --bin owlagent rendered_viewports` to inspect the wide and compact UTF-8 grids.

## Reserved Desktop contracts

- **Browser:** `/api/v1/browsers/attach` accepts `browser.hello` with `browser_key`, `tab_access`, `supports_resize` and `protocol` (`cdp.v1`). The Desktop binding uses `browser_key: desktop` and `tab_access: owned`. Follow with ordered CDP messages. `owlagent.control` and the `/api/v1/browsers/desktop/takeover` and `/handback` actions transfer control. Disconnect retires the SDK runtime and removes the binding.
- **Ordinary computer use:** register a loopback Streamable HTTP MCP server under explicit Host authority. Only approved inline tools enter the CodeAct catalog.
- **Live computer use:** Desktop owns the latency-sensitive `Agent::live` loop. It obtains configuration through `/api/v1/computer/config` and publishes compact display and harness cuts to `/api/v1/threads/thread_computer/checkpoints` with the expected cut and writer epoch. The initial fence is a null cut and epoch zero. Each publication supplies a self-contained SDK checkpoint and paged display for the same Thread and Run. The checkpoint names the current predecessor, uses the current epoch as its base revision and advances the writer epoch by one. The daemon verifies both payloads and compares the stored fence before replacing the pair. After a conflict or lost response, reread the configuration head. This reserved Computer state is separate from ordinary Thread navigation and retention. Desktop never opens the daemon database.
