# Configuration and storage

`owlagent.yaml` is the primary typed configuration. Its sections include `defaults`, `providers`, `models`, `agents`, `mcp`, `projects`, `devices`, `capabilities`, `security`, `pricing` and `webui`. An optional sibling `AGENTS.md` supplies global instructions. Split `providers/`, `agents/`, `mcp/`, `projects/` and `devices/` files into YAML when useful; IDs come from filenames. Agent Markdown uses YAML front matter and a body of instructions. MCP JSON or YAML may also contain an `mcpServers` map whose entries supply their own IDs. `skills/<name>/SKILL.md` describes a global skill. Model presets live in the root `models` map. There are no separate model, subscription-pool, ACP-agent or subagent directories.

Projects declare ordered roots. A model selection is either `<provider>/<model>` or a preset with a `route` in that form. The provider prefix selects a typed API route or subscription pool. Implicit providers are `openai`, `anthropic`, `google`, `openrouter`, `codex`, `chatgpt`, `copilot`, `grok` and `google_ai_plan`; a configured provider with the same ID replaces the implicit entry. Model profiles combine deterministic family inference with explicit capability overrides. Unary presets reject `temperature`. Codex presets accept `service_tier: auto`; the app cannot send a non-default tier. OpenAI Responses presets accept `prompt_cache.retained` values `in_memory` and `24h`. This setting declares the selected route supports that retention; an explicit capability limit must permit it. Price refresh updates `cache/prices-v3.json` asynchronously; configured pricing overlays participate in normal configuration reload. An override key names a configured provider and served model. The daemon translates that key to the SDK adapter and model, scopes API-key rules to the provider origin, and scopes subscription rules to the SDK subjects of listed accounts when an override omits a route matcher. Account registration and removal refresh this mapping without a configuration edit. Implicit pools without an explicit route matcher affect the SDK adapter/model key as a whole.

An Agent has a `native` or `acp` runtime. A command or ACP preset implies `acp` when no runtime is declared. Native subagents refer to entries in the same Agent catalog. The implicit `default` and built-in `explorer`, `executor` and `code-reviewer` fill absent definitions according to `defaults.builtin_subagents`.

Read the tree twice around validation. Reject unknown typed fields, duplicate IDs across inline and split declarations, inline secrets, malformed WebUI origins, invalid roots, unknown model or subagent references and cyclic delegation. A debounced watcher retries on edits. If native watch registration fails, the daemon reports the error and rechecks configuration sources every two seconds. Write the normalized snapshot to `cas/generations/<sha256>.json` before selecting it in a transaction. Broken edits expose diagnostics at `/api/v1/config/status` and retain the prior accepted generation, including across restart. Credentials belong in [private files](03-oauth-and-credential-stores.md); use references in resources.

```mermaid
flowchart LR
    Files --> Validation
    Validation -->|accepted| CAS[Immutable snapshot]
    CAS --> Head[SQLite generation head]
    Validation -->|rejected| Diagnostics
    Head --> Consumers
```

## Native capabilities

The implicit Native Agent enables Working State, handoff, context management, runtime and file context, workspace outline, skills, file memory, web, media, CodeAct, user interaction and loop detection. Global and Project settings determine its sources; Native Agents can opt out. File memory separates global and Project stores. Record memory requires a configured Mem0 service. Tool permissions apply before dispatch, and `security.shell_review` can require shell review. Native web and media access use the configured network policy; a separate configured media-understanding model receives attachments only through its disclosure binding.

The SDK document tools read authorized bytes from local files or published objects. Conversion is local and bounded. `pdf_convert` extracts standard single-byte text from unencrypted PDF files with classic cross-reference tables. `office_to_markdown` extracts text from DOCX and PPTX packages. These tools do not perform OCR or fetch embedded resources. Models whose profiles support the attachment type can still receive original authorized bytes directly.

## Durable authority

The [migration directory](../crates/owlagent-server/migrations) groups the baseline by configuration and Threads, Runs and recovery, environments and executions, and display and streaming. Use bundled SQLite in WAL mode, one writer thread with immediate transactions and four read-only connections. No transaction crosses an await.

- `threads` owns metadata, lineage and selected checkpoint cuts. `thread_configs` has a separate version for sticky choices. Create both rows atomically. Root navigation orders by touch time and ID.
- `runs` owns segment, writer epoch, composition, checkpoint and approval revisions. `acp_sessions` binds peer session IDs and option revisions to Threads and launch configurations. Asynchronous subagent admissions bind a parent call to a real child Thread, Run, definition and any predecessor execution. Inline admissions fence reuse by parent Run, call and selected cut.
- `retained_executions` indexes SDK execution identity and records supervised MCP task observations. The SDK execution head remains the authority for live ownership and results. `pending_interactions` holds presentation and expiry, not answers. `envd_sessions` fences attachment by owner epoch. `restart_handoffs` separates watching, ready and consumed recovery batches.
- `display_runs`, `display_pages` and `display_journal` own projection heads, immutable 64-item page references and replay positions. `composer_drafts` owns revisioned text and attachment IDs.

Private checkpoint payloads live under `blobs/` in the SDK state store. Objects, memory, Thread files and content-addressed snapshots have separate namespaces. Direct Local protects `auth/`, `blobs/`, `memory/`, `objects/`, `cas/` and `threads/` recursively, including later files. It also protects `state.db`, its WAL, SHM and journal names, `runtime.json`, and `planned-restart` as files. Shell execution remains a separate authority.

### Collaboration state

A root Thread has an `ordinary`, `coordinator`, or `worker` role. `async_child` is reserved for child executions. A Worker has one Coordinator owner. Demoting or deleting a Coordinator requires removing all of its Workers. Only child executions have a parent Thread, and child executions disable automatic follow-up. Worker ownership does not replace the Thread's Project or lineage. Configuration can enable Inbox reminders globally (`capabilities.inbox`) and override them per Agent.

SQLite owns Thread roles, ownership, `auto_followup`, `history_revision`, resource links and Inbox items. Links describe a Host path or HTTP(S) URL without granting access. An Inbox tool call has one durable item per `(thread_id, run_id, tool_call_id)`; read state belongs to the item. SQLite also owns `thread_mailbox`, including sender and delivery Run IDs and delivery time. An undelivered item remains visible through the Thread's pending count. A consolidated admission claims its rows in the same transaction as Run creation. Native steering records delivery with the accepted steering receipt.

A Run retains its authored input before dispatch. The daemon records `dispatched` immediately before its first provider or peer dispatch. The latest eligible failed or cancelled Run can be submitted again at the same Thread head. A Goal's objective, iteration, status and recovery audit flag live on the Run that owns them. Public Run IDs are also the durable references used by collaboration and recovery.

## Migration history

Name each migration `YYYYMMDDHHMMSS_<snake_case>.sql` in UTC. `app/scripts/new_migration.py <name>` creates a new file after the current tip. Use LF line endings. The server build discovers the files, validates strictly increasing calendar timestamps and embeds the SQL and lowercase SHA-256 of the raw bytes. The migrator owns `schema_migrations(version, name, checksum, applied_at)`.

Before opening a writer, `migrations::verify_readonly` checks the installed history against the embedded prefix without changing the database. A newer version blocks downgrade. A gap, rename or checksum mismatch blocks startup. `migrations::apply` verifies that same prefix, requires WAL, `synchronous=FULL` and foreign keys, then installs each pending file and its history row in one immediate transaction. A failing `foreign_key_check` rolls back that migration. `max_supported_version()` reports the binary's schema ceiling.

Before `app-v0.1.0`, `baseline-manifest.json` is an empty object and the four domain files can be consolidated. Development databases created from a replaced baseline require a fresh data root. Freeze the baseline before the first release by recording the SQL filenames and raw SHA-256 digests in the manifest. Published entries form an immutable prefix. Append later migrations in timestamp order. `app/scripts/check_migrations.py --base-ref <ref>` also protects every timestamped file and published digest from the specified tree. Release preparation requires a digest for every migration in the release (`--require-locked`); `--check-dev` permits the unlocked baseline and unpublished suffixes.
