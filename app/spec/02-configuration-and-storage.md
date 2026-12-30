# Configuration and storage

`owlagent.yaml` is the primary typed configuration. Its sections include `defaults`, `providers`, `models`, `agents`, `mcp`, `projects`, `devices`, `capabilities`, `security`, `pricing`, `retention` and `webui`. An optional sibling `AGENTS.md` supplies global instructions. Split `providers/`, `subscription_groups/`, `agents/`, `mcp/`, `projects/` and `devices/` files into YAML when useful; IDs come from filenames. Agent Markdown uses YAML front matter and a body of instructions. MCP JSON or YAML may also contain an `mcpServers` map whose entries supply their own IDs. `skills/<name>/SKILL.md` describes a global skill. Model presets live in the root `models` map. ACP agents and declared subagents share the `agents` catalog.

Projects declare ordered roots. A model selection is either `<provider>/<model>` or a preset with a `route` in that form. The provider prefix selects a typed API route or subscription pool. Implicit providers are `openai`, `anthropic`, `google`, `openrouter`, `codex`, `chatgpt`, `copilot`, `grok` and `google_ai_plan`; a configured provider with the same ID replaces the implicit entry. Model profiles combine deterministic family inference with explicit capability overrides. Unary presets reject `temperature`. Native and ACP model controls use the same typed axes; see [model controls](04-http-ws-and-multi-surface-sync.md#model-controls-and-context). OpenAI Responses presets accept `prompt_cache.retained` values `in_memory` and `24h`. This setting declares the selected route supports that retention; an explicit capability limit must permit it. Price refresh updates `cache/prices-v3.json` asynchronously; configured pricing overlays participate in normal configuration reload. An override key names a configured provider and served model. The daemon translates that key to the SDK adapter and model, scopes API-key rules to the provider origin, and scopes subscription rules to the SDK subjects of listed accounts when an override omits a route matcher. Account registration and removal refresh this mapping without a configuration edit. Implicit pools without an explicit route matcher affect the SDK adapter/model key as a whole.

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

## Auxiliary inference

`input_prediction` accepts `enabled` (default `false`), `model` (default `null`), and `include_workers` (default `false`). `auto_chat_title` defaults to `true`; `chat_title_model` selects an optional Native route, and `chat_title_instructions` appends up to 16,384 bytes of title guidance. The Daemon derives a title only after the first visible completed human turn, including an approval successor. A title set at creation or by a manual rename locks automatic naming. The automatic update checks both metadata and history revisions and preserves touch time.

`auxiliary_jobs` records the detached request identity, source Run, purpose, outcome, timing and observed usage for titles and predictions. Jobs use a single tool-free generation. They never own an active Run slot and are not replayed after a restart. Prediction jobs also carry a per-Thread generation; admission, rewind, clear, archive, removal, Prompt share activation or shutdown can invalidate work already in flight. The [composer contract](04-http-ws-and-multi-surface-sync.md#shared-composer-drafts) defines publication and guest visibility.

## Native capabilities

The implicit Native Agent enables Working State, handoff, context management, runtime and file context, workspace outline, skills, file memory, web, media, CodeAct, user interaction and loop detection. Global and Project settings determine its sources; Native Agents can opt out. File memory separates global and Project stores. Record memory requires a configured Mem0 service. Tool permissions apply before dispatch, and `security.shell_review` can require shell review. Both Direct Local profiles (`default` and `local`) offer the native shell when workspace roots are bound. The `default` profile scopes file operations and shell working directories to those roots. Commands run under the daemon account, outside filesystem confinement. Native web and media access use the configured network policy; a separate configured media-understanding model receives attachments only through its disclosure binding.

The SDK document tools read authorized bytes from local files or published objects. Conversion is local and bounded. `pdf_convert` extracts standard single-byte text from unencrypted PDF files with classic cross-reference tables. `office_to_markdown` extracts text from DOCX and PPTX packages. These tools do not perform OCR or fetch embedded resources. Models whose profiles support the attachment type can still receive original authorized bytes directly.

Office document extraction and XLSX prompt attachments use the same local, read-only workbook parser. It emits workbook-order sheets and tab-separated rows prefixed by their original row numbers, with embedded tabs, line breaks, and backslashes escaped. Only cached formula values are used. External relationships, unsafe package paths, duplicate entries, encrypted parts, and declared entities are rejected. Uploads are capped at 10 MiB each and 20 MiB per Run; a workbook is capped at 16 MiB of decompressed parts, 256 parts, 64 sheets, 10,000 rows and 256 columns per sheet, 100,000 cells, and 32 KiB per cell.

### Skills

The Daemon resolves one catalog for discovery and execution. A Coordinator's built-in `coordinate-*` entries take precedence over names from other sources. Config-directory skills take precedence over ordered Project roots, followed by `~/.agents/skills` and installed plugin skills. The catalog identifies shadowed sources. Local directories are eligible only for Direct Local environments; a remote environment does not scan the Daemon's local host paths. Agent skill rules can disable catalog entries.

### File Memory

`memory.enabled` and `memory.auto_organize.enabled` default to `true`. Both operate within the selected Agent's File Memory capability. The organizer uses `memory.auto_organize.model` or the default Agent model and accepts up to 65,536 instruction bytes. Scopes are `global`, `project:<id>`, and `bot`. Each scope has at most one hidden observation Thread. Navigation, search, sharing, Run admission, unread, notifications, and ordinary inactivity retention exclude these Threads.

An Owner write or restore compares the expected file version and appends history under the scope's mutation lock. The daemon records a bounded mutation intent before writing the SDK file store. On the next operation, the preimage and intended result distinguish an unapplied write from one whose journal publication was interrupted. An unknown result is not replayed.

An accepted Owner WebUI prompt offers organization after admission. The daemon deduplicates bounded offers, acquires a separate scope lock, and records a 15-minute crash gate before running a fresh File Memory-only Agent. Inference uses a staging store, a 12-request limit, and a five-minute deadline. Promotion checks source file versions and the target manifest version in the live store. Success delays the next offer for one hour. Disabling memory or shutting down cancels work; restart does not replay offers.

### Subagent and plugin sources

`subagents.max_concurrent` defaults to 8. `subagents.dynamic` is disabled by default; its `allowed_models` explicitly enumerates models available to task-only children. Imported Agent resources retain source provenance. A project import is visible within that Project; `enroll_in` selects an existing Agent roster without changing its other settings.

Installed Git content plugins live under `content-plugins/<id>` in the data root. A repository provides `.agents/plugins/marketplace.yaml`, which selects a `.a13n-plugin/plugin.yaml` manifest. Installation stages a bounded copy and records the repository and commit without executing plugin content. Add a plugin ID to `content_plugins` to expose its declared Skill directory to the local Skill resolver. Installing a plugin does not enroll its content in an Agent.

## Durable authority

The [migration directory](../crates/owlagent-server/migrations) groups the baseline by configuration and Threads, Runs and recovery, environments and executions, and display and streaming. Use bundled SQLite in WAL mode with `synchronous=FULL`, one FIFO writer and eight read-only connections. Authoritative writes use independent immediate transactions. Consecutive display writes can share a commit; each write has an isolated savepoint when a batch contains multiple writes. A subscription samples committed state between writer jobs. Broadcasts report only committed frames. SQLite reads return references before the daemon loads and verifies large immutable payloads. No transaction crosses an await.

- `threads` owns metadata, lineage and selected checkpoint cuts. `thread_configs` has a separate version for sticky choices. Create both rows atomically. Root navigation orders by touch time and ID.
- `runs` owns segment, writer epoch, composition, checkpoint and approval revisions. `turn_cuts` retains historical checkpoint and pin roots; `turn_display` owns the active transcript path, separate from retained Run and effect evidence. `acp_sessions` binds peer session IDs and option revisions to Threads and launch configurations. Asynchronous subagent admissions bind a parent call to a real child Thread, Run, definition and any predecessor execution. Inline admissions fence reuse by parent Run, call and selected cut.
- `usage_facts` owns latest-revision UTC accounting contributions, independent of display retention. Native receipt acceptance and its fact updates share one transaction. `quota_cache` stores only account or peer summaries and timing; it stores no credentials. `memory_revisions` owns retained file versions, and `memory_organizer` owns maintenance outcomes and retry times.
- `retained_executions` indexes SDK execution identity and records supervised MCP task observations. The SDK execution head remains the authority for live ownership and results. `pending_interactions` holds presentation and expiry, not answers. `envd_sessions` fences attachment by owner epoch. `restart_handoffs` records watching, ready and consumed recovery state for its owning Run. Clearing or replacing the selected cut retires handoffs for abandoned cuts. Deleting the owning Run removes its handoff.
- `display_runs`, `display_pages` and `display_journal` own projection heads, immutable 64-item page references and replay positions. `composer_drafts` owns one durable incarnation per root Thread or pre-Thread scope. It stores separate UTF-16 Yjs v1 content and options documents, plus sanitized preview, attachment count, and first-unsent timestamp. Options and dormant attachment entries do not protect a draft from retention; only a non-null `unsent_since` does. `steering_submissions` stores the matching draft incarnation and a captured deletion delta until steering resolves.
- `share_grants` stores scope, target, permission, expiry, revocation and the SHA-256 digest of a random grant key. Thread deletion cascades to its Thread grants. Project grants resolve against current configuration and membership. Guest cookies are daemon-local sessions, not durable credentials.

Private checkpoint payloads live under `blobs/` in the SDK state store. Objects, memory, Thread files and content-addressed snapshots have separate namespaces. Direct Local protects `auth/`, `blobs/`, `memory/`, `objects/`, `cas/` and `threads/` recursively, including later files. It also protects `state.db`, its WAL, SHM and journal names, `runtime.json`, and `planned-restart` as files. Shell execution remains a separate authority.

### Collaboration state

Thread kind (`root`, `async_child`, `bot`, or `computer`) is independent of role (`ordinary`, `coordinator`, or `worker`). Only roots can coordinate. A Worker has exactly one Coordinator owner. Only asynchronous children have a parent Thread, and they disable automatic follow-up. Normal navigation lists roots; child activity is observable by ID. Bot and Computer kinds are reserved and excluded from human Thread operations and retention. Demoting or manually deleting a Coordinator requires removing its Workers first. Worker ownership does not replace the Thread's Project or lineage. Configuration can enable Inbox reminders globally (`capabilities.inbox`) and override them per Agent.

SQLite owns Thread roles, ownership, `auto_followup`, `history_revision`, resource links and Inbox items. Links describe a Host path or HTTP(S) URL without granting access. An Inbox tool call has one durable item per `(thread_id, run_id, tool_call_id)`; read state belongs to the item. SQLite also owns `thread_mailbox`, including sender and delivery Run IDs and delivery time. An undelivered item remains visible through the Thread's pending count. A consolidated admission claims its rows in the same transaction as Run creation. Native steering records delivery with the accepted steering receipt.

A Run retains its authored input before dispatch. The daemon records `dispatched` immediately before its first provider or peer dispatch. The latest eligible failed or cancelled Run can be submitted again at the same Thread head. A Goal's objective, iteration, status and recovery audit flag live on the Run that owns them. Public Run IDs are also the durable references used by collaboration and recovery.

## Retention and reclamation

The `retention` section takes positive integer days or `never`:

| Setting                          | Default | Effect                                                           |
| -------------------------------- | ------- | ---------------------------------------------------------------- |
| `inactivity_archive_days`        | `never` | Archive an inactive Thread family.                               |
| `archived_delete_days`           | `never` | Delete a family after its newest archive date expires.           |
| `subagent_detail_retention_days` | `7`     | Trim settled child detail while retaining the execution receipt. |

A family comprises a root, its Workers, and all asynchronous descendants. A family moves together. Active Runs, Goals, unsettled work, undelivered mailbox items, interactions, nonempty drafts, unread Inbox items, stars and pins protect it. Only pending steering admissions protect the family; accepted, rejected, and unconfirmed offers do not. Inactivity starts at the newest creation, activity, touch or restore time. System archival leaves touch time unchanged. Restoring a Thread resets its inactivity clock. Expiration removes Workers before their Coordinator and records cleanup work before deleting rows. Cleanup retries local Thread files, object catalogs and peer state after commit. A catalog still held by active work leaves its cleanup record pending. Cleanup never removes a Project or a workspace root.

A settled child chain loses replay pages, large inputs and resumability after its detail window. Its Thread, Runs, receipt and admission key remain addressable. A digest binds immutable operands to that key without retaining their payload. Replaying identical operands returns the original receipt; changed operands conflict. Active ancestors, unresolved work and retained executions defer expiry.

Maintenance runs after recovery and hourly; an undecided upgrade pauses it. Checkpoint selections and resumable work retain required payloads. Publication receipts retain audit digests, not payloads. The daemon only removes unreferenced CAS files after two observations at least one hour apart, with a fresh authority check and no outstanding lease. SDK blob pins retire through a durable outbox, yielding between pins when a Native consumer needs the gate. Whole-store reclamation of unpinned SDK blobs runs separately when the consumer gate is idle. SQLite reclaims free pages during idle periods.

## Migration history

Name each migration `YYYYMMDDHHMMSS_<snake_case>.sql` in UTC. `app/scripts/new_migration.py <name>` creates a new file after the current tip. Use LF line endings. The server build discovers the files, validates strictly increasing calendar timestamps and embeds the SQL and lowercase SHA-256 of the raw bytes. The migrator owns `schema_migrations(version, name, checksum, applied_at)`.

Before opening a writer, `migrations::verify_readonly` checks the installed history against the embedded prefix without changing the database. A newer version blocks downgrade. A gap, rename or checksum mismatch blocks startup. `migrations::apply` verifies that same prefix, sets incremental auto-vacuum on an empty database before entering WAL mode, requires `synchronous=FULL` and foreign keys, then installs each pending file and its history row in one immediate transaction. A failing `foreign_key_check` rolls back that migration. `max_supported_version()` reports the binary's schema ceiling.

Before `app-v0.1.0`, `baseline-manifest.json` is an empty object and the four domain files can be consolidated. Development databases created from a replaced baseline require a fresh data root. Freeze the baseline before the first release by recording the SQL filenames and raw SHA-256 digests in the manifest. Published entries form an immutable prefix. Append later migrations in timestamp order. `app/scripts/check_migrations.py --base-ref <ref>` also protects every timestamped file and published digest from the specified tree. Release preparation requires a digest for every migration in the release (`--require-locked`); `--check-dev` permits the unlocked baseline and unpublished suffixes.
