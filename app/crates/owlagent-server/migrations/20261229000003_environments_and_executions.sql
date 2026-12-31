CREATE TABLE retained_executions (
    execution_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    origin_run_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('tool', 'shell', 'mcp_task', 'codeact', 'external_question')),
    status TEXT NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1)),
    target_json TEXT NOT NULL,              -- Device/generation/eip_session/process_id or MCP task handle
    updated_at TEXT NOT NULL
);

CREATE INDEX idx_retained_thread ON retained_executions(thread_id, kind, status);

CREATE TABLE execution_head (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    pointer TEXT NOT NULL
);

CREATE TABLE envd_sessions (
    binding_key TEXT NOT NULL PRIMARY KEY,           -- sha256(thread_id, device_id, config_digest)
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    device_generation TEXT NOT NULL,
    selection_version INTEGER NOT NULL DEFAULT 1,
    config_digest TEXT NOT NULL DEFAULT '',
    eip_session_id TEXT NOT NULL,
    eip_owner_epoch INTEGER NOT NULL,
    environment_state_json TEXT,
    status TEXT NOT NULL CHECK (status IN ('active', 'detached', 'retiring', 'retired')),
    updated_at TEXT NOT NULL
);

CREATE INDEX idx_envd_thread_device ON envd_sessions(thread_id, device_id);

-- App-owned ACP callbacks are accessed through the same Thread-scoped execution controls.
CREATE TABLE acp_host_executions (
    execution_id TEXT PRIMARY KEY REFERENCES retained_executions(execution_id) ON DELETE CASCADE NOT NULL,
    lineage_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    result_json TEXT,
    handed_off INTEGER NOT NULL DEFAULT 0 CHECK(handed_off IN (0, 1)),
    result_delivered INTEGER NOT NULL DEFAULT 0 CHECK(result_delivered IN (0, 1))
) STRICT;
