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

The [initial migration](../crates/owlagent-server/migrations/0001_initial.sql) owns the normalized schema. Apply migrations forward only. Use bundled SQLite in WAL mode, one writer thread with immediate transactions and four read-only connections. No transaction crosses an await.

- `threads` owns metadata, lineage and selected checkpoint cuts. `thread_configs` has a separate version for sticky choices. Create both rows atomically. Root navigation orders by touch time and ID.
- `runs` owns segment, writer epoch, composition, checkpoint and approval revisions. `retained_executions` preserves cancellable work; `envd_sessions` fences attachment by owner epoch. `restart_handoffs` separates watching, ready and consumed recovery batches.
- `display_runs`, `display_pages` and `display_journal` own projection heads, immutable 64-item page references and replay positions. `composer_drafts` owns revisioned text and attachment IDs.

Private checkpoint payloads live under `blobs/` in the SDK state store. Objects, memory, Thread files and content-addressed snapshots have separate namespaces. Register `state.db` and its WAL, SHM and journal names, `runtime.json`, credential files and blob files with Direct Local before exposing reads. The SDK guards exact names and Unix file identities, not directory prefixes. Enumerate existing private files and register future names before publication; shell execution remains a separate authority. Keep guards until native handles close.
