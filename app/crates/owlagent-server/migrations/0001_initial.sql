CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE config_generations (
    generation_digest TEXT PRIMARY KEY,
    accepted_at TEXT NOT NULL,
    is_current INTEGER NOT NULL CHECK (is_current IN (0, 1)),
    diagnostics_json TEXT NOT NULL
);
CREATE UNIQUE INDEX idx_config_current ON config_generations(is_current) WHERE is_current = 1;

-- 2. Threads: independent Metadata Head (metadata_version) + selected continuation head
CREATE TABLE threads (
    thread_id TEXT PRIMARY KEY,             -- 'thread_<32hex>' or reserved 'thread_computer'
    lineage_id TEXT NOT NULL,
    parent_thread_id TEXT REFERENCES threads(thread_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('root', 'async_child', 'computer')),
    metadata_version INTEGER NOT NULL DEFAULT 1,
    title TEXT,
    archived INTEGER NOT NULL DEFAULT 0,
    starred INTEGER NOT NULL DEFAULT 0,
    first_input_excerpt TEXT,
    latest_input_excerpt TEXT,
    latest_reply_excerpt TEXT,
    reply_kind TEXT NOT NULL DEFAULT 'none' CHECK (reply_kind IN ('none', 'progress', 'final')),
    selected_cut_id TEXT,
    selected_checkpoint_digest TEXT,        -- cas/checkpoints/<sha256>.json
    selected_state_pin_id TEXT,             -- PinId in LocalDirStateBlobStore
    base_revision INTEGER NOT NULL DEFAULT 0,
    writer_epoch INTEGER NOT NULL DEFAULT 0,
    completion_version INTEGER NOT NULL DEFAULT 0,
    last_completed_run_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    activity_at TEXT NOT NULL,
    touched_at TEXT NOT NULL
);
CREATE INDEX idx_threads_nav ON threads(kind, archived, touched_at DESC, thread_id DESC);

-- 3. Sticky Thread Configuration Head (independent CAS config_version)
CREATE TABLE thread_configs (
    thread_id TEXT PRIMARY KEY REFERENCES threads(thread_id) ON DELETE CASCADE,
    config_version INTEGER NOT NULL DEFAULT 1,
    project_id TEXT,
    agent_source_kind TEXT NOT NULL CHECK (agent_source_kind IN ('native', 'acp', 'markdown', 'dynamic')),
    agent_id TEXT NOT NULL,
    default_model_id TEXT,
    environment_profile_id TEXT NOT NULL,
    working_directory_mode TEXT NOT NULL DEFAULT 'project' CHECK (working_directory_mode IN ('project', 'custom')),
    mounts_json TEXT NOT NULL DEFAULT '[]',
    mcp_servers_json TEXT NOT NULL DEFAULT '[]',
    browser_bindings_json TEXT NOT NULL DEFAULT '[]'
);

-- 4. Admitted Runs (root & async child segments) + CAS-fenced deferred approvals
CREATE TABLE runs (
    run_id TEXT PRIMARY KEY,                -- 'run_<32hex>'
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    parent_execution_id TEXT,
    segment_index INTEGER NOT NULL DEFAULT 0,
    instance_id TEXT NOT NULL,              -- Daemon instance_id for post-crash liveness disambiguation
    writer_epoch INTEGER NOT NULL,
    composition_digest TEXT NOT NULL,       -- cas/compositions/<sha256>.json
    predecessor_cut_id TEXT,
    latest_cut_id TEXT,
    latest_checkpoint_digest TEXT,
    latest_boundary_kind TEXT,
    status TEXT NOT NULL CHECK (status IN (
        'preparing', 'running', 'waiting_approval', 'provider_suspended',
        'completed', 'failed', 'cancelled'
    )),
    approval_revision INTEGER NOT NULL DEFAULT 0,
    pending_approvals_json TEXT,            -- Detached DeferredToolRequests batch when waiting_approval
    safe_failure_json TEXT,
    usage_summary_json TEXT,
    started_at TEXT NOT NULL,
    ended_at TEXT
);
CREATE INDEX idx_runs_thread ON runs(thread_id, started_at DESC);

-- 5. Durable ExecutionRecordStore (background shells, SEP-2663 MCP tasks, async questions)
CREATE TABLE retained_executions (
    execution_id TEXT PRIMARY KEY,          -- 'exec_<32hex>'
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    origin_run_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('shell', 'mcp_task', 'codeact', 'external_question')),
    status TEXT NOT NULL,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    target_json TEXT NOT NULL,              -- Device/generation/eip_session/process_id or MCP task handle
    payload_digest TEXT,
    expires_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- 6. Envd Session & eip_owner_epoch recovery table (persisted BEFORE session.attach!)
CREATE TABLE envd_sessions (
    binding_key TEXT PRIMARY KEY,           -- sha256(thread_id, profile_digest, device_id, root)
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    device_generation TEXT NOT NULL,
    eip_session_id TEXT NOT NULL,
    eip_owner_epoch INTEGER NOT NULL,
    environment_state_json TEXT,
    status TEXT NOT NULL CHECK (status IN ('active', 'detached', 'retired')),
    updated_at TEXT NOT NULL
);

-- 7. Authoritative DisplayFold heads, 64-item SealedDisplayPages & bounded replay journal
CREATE TABLE display_runs (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    run_ordinal INTEGER NOT NULL,
    producer_incarnation TEXT NOT NULL,
    watermark INTEGER NOT NULL DEFAULT 0,
    sealed_page_count INTEGER NOT NULL DEFAULT 0,
    active_tail_json TEXT NOT NULL,         -- Vec<Item> (< 64 items) + tail_bindings
    continuation_json TEXT NOT NULL,        -- DisplayContinuation
    updated_at TEXT NOT NULL,
    UNIQUE (thread_id, run_ordinal)
);

CREATE TABLE display_pages (
    run_id TEXT NOT NULL REFERENCES display_runs(run_id) ON DELETE CASCADE,
    page_index INTEGER NOT NULL,
    first_ordinal INTEGER NOT NULL,
    last_ordinal INTEGER NOT NULL,
    digest_sha256 TEXT NOT NULL,            -- Points to cas/display_pages/<digest_sha256>.json
    PRIMARY KEY (run_id, page_index)
);

CREATE TABLE display_journal (
    run_id TEXT NOT NULL REFERENCES display_runs(run_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,              -- 1-based FramePosition::Durable(position)
    event_json TEXT NOT NULL,
    correlation_json TEXT NOT NULL,
    PRIMARY KEY (run_id, position)
);

-- 8. WebUI <-> Desktop composer text draft sync (NO CRDT, NO cursor presence, NO comments)
CREATE TABLE composer_drafts (
    scope_key TEXT PRIMARY KEY,             -- 'thread:<thread_id>' or 'new:<project_or_global>'
    thread_id TEXT REFERENCES threads(thread_id) ON DELETE CASCADE,
    draft_text TEXT NOT NULL DEFAULT '',
    attachment_ids_json TEXT NOT NULL DEFAULT '[]',
    revision INTEGER NOT NULL DEFAULT 1,
    updated_by_client_id TEXT,
    unsent_since TEXT,
    updated_at TEXT NOT NULL
);

-- 9. Single-use graceful restart / armed ReadyForModel recovery
CREATE TABLE restart_handoffs (
    batch_id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('watching', 'ready', 'consumed')),
    entries_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
