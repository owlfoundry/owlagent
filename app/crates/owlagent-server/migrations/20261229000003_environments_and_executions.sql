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
    binding_key TEXT NOT NULL PRIMARY KEY,           -- sha256(thread_id, profile_digest, device_id, root)
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    device_generation TEXT NOT NULL,
    eip_session_id TEXT NOT NULL,
    eip_owner_epoch INTEGER NOT NULL,
    environment_state_json TEXT,
    status TEXT NOT NULL CHECK (status IN ('active', 'detached', 'retired')),
    updated_at TEXT NOT NULL
);

CREATE INDEX idx_envd_thread ON envd_sessions(thread_id);
