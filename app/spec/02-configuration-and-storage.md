# Configuration and storage

`owlagent.yaml`, optional `AGENTS.md` and sibling resource files describe desired configuration. YAML directories are `models`, `subscription_groups`, `agents`, `acp_agents`, `projects` and `devices`. `mcp` also accepts JSON; `subagents` contains Markdown and `skills/<name>/SKILL.md` describes a global skill. Resource IDs come from filenames. Projects declare ordered `roots`. Agents refer to models and subagents by ID.

Read the tree twice around validation. Reject invalid mappings, duplicate IDs, malformed WebUI origins, invalid roots, unknown model or subagent references and cyclic delegation. A debounced watcher retries on edits. If native watch registration fails, the daemon reports the error and rechecks configuration sources every two seconds. Write the normalized snapshot to `cas/generations/<sha256>.json` before selecting it in a transaction. Broken edits expose diagnostics at `/api/v1/config/status` and retain the prior accepted generation, including across restart. Credentials belong in [private files](03-oauth-and-credential-stores.md); use references in resources.

```mermaid
flowchart LR
    Files --> Validation
    Validation -->|accepted| CAS[Immutable snapshot]
    CAS --> Head[SQLite generation head]
    Validation -->|rejected| Diagnostics
    Head --> Consumers
```

## Durable authority

The [migration directory](../crates/owlagent-server/migrations) groups the baseline by configuration and Threads, Runs and recovery, environments and executions, and display and streaming. Use bundled SQLite in WAL mode, one writer thread with immediate transactions and four read-only connections. No transaction crosses an await.

- `threads` owns metadata, lineage and selected checkpoint cuts. `thread_configs` has a separate version for sticky choices. Create both rows atomically. Root navigation orders by touch time and ID.
- `runs` owns segment, writer epoch, composition, checkpoint and approval revisions. `retained_executions` preserves cancellable work; `envd_sessions` fences attachment by owner epoch. `restart_handoffs` separates watching, ready and consumed recovery batches.
- `display_runs`, `display_pages` and `display_journal` own projection heads, immutable 64-item page references and replay positions. `composer_drafts` owns revisioned text and attachment IDs.

Private checkpoint payloads live under `blobs/` in the SDK state store. Objects, memory, Thread files and content-addressed snapshots have separate namespaces. Register `state.db` and its WAL, SHM and journal names, `runtime.json`, credential files and blob files with Direct Local before exposing reads. The SDK guards exact names and Unix file identities, not directory prefixes. Enumerate existing private files and register future names before publication; shell execution remains a separate authority. Keep guards until native handles close.

## Migration history

Name each migration `YYYYMMDDHHMMSS_<snake_case>.sql` in UTC. `app/scripts/new_migration.py <name>` creates a new file after the current tip. Use LF line endings. The server build discovers the files, validates strictly increasing calendar timestamps and embeds the SQL and lowercase SHA-256 of the raw bytes. The migrator owns `schema_migrations(version, name, checksum, applied_at)`.

Before opening a writer, `migrations::verify_readonly` checks the installed history against the embedded prefix without changing the database. A newer version blocks downgrade. A gap, rename or checksum mismatch blocks startup. `migrations::apply` verifies that same prefix, requires WAL, `synchronous=FULL` and foreign keys, then installs each pending file and its history row in one immediate transaction. A failing `foreign_key_check` rolls back that migration. `max_supported_version()` reports the binary's schema ceiling.

Before `app-v0.1.0`, `baseline-manifest.json` is an empty object and the four domain files can be consolidated. Development databases created from a replaced baseline require a fresh data root. Freeze the baseline before the first release by recording the SQL filenames and raw SHA-256 digests in the manifest. Published entries form an immutable prefix. Append later migrations in timestamp order. `app/scripts/check_migrations.py --base-ref <ref>` also protects every timestamped file and published digest from the specified tree. Release preparation requires a nonempty lock (`--require-locked`); `--check-dev` permits the unlocked baseline.
