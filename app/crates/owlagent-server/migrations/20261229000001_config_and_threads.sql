CREATE TABLE config_generations (
    generation_digest TEXT NOT NULL PRIMARY KEY,
    accepted_at TEXT NOT NULL,
    is_current INTEGER NOT NULL CHECK (is_current IN (0, 1))
);

CREATE UNIQUE INDEX idx_config_current ON config_generations(is_current) WHERE is_current = 1;

CREATE TABLE threads (
    thread_id TEXT NOT NULL PRIMARY KEY,             -- 'thread_<32hex>' or reserved 'thread_computer'
    lineage_id TEXT NOT NULL,
    parent_thread_id TEXT REFERENCES threads(thread_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('root', 'async_child', 'bot', 'computer')),
    role TEXT NOT NULL DEFAULT 'ordinary' CHECK (role IN ('ordinary', 'coordinator', 'worker')),
    coordinator_thread_id TEXT REFERENCES threads(thread_id) ON DELETE RESTRICT,
    auto_followup INTEGER NOT NULL DEFAULT 1 CHECK (auto_followup IN (0, 1)),
    history_revision INTEGER NOT NULL DEFAULT 0,
    metadata_version INTEGER NOT NULL DEFAULT 1,
    title TEXT,
    title_source TEXT NOT NULL DEFAULT 'auto' CHECK (title_source IN ('auto', 'manual')),
    unread INTEGER NOT NULL DEFAULT 0 CHECK (unread IN (0, 1)),
    read_state_version INTEGER NOT NULL DEFAULT 0 CHECK (read_state_version >= 0),
    first_human_completed INTEGER NOT NULL DEFAULT 0 CHECK(first_human_completed IN (0,1)),
    memory_scope TEXT,
    schedule_id TEXT,
    schedule_occurrence_id TEXT,
    prediction_generation INTEGER NOT NULL DEFAULT 0 CHECK(prediction_generation>=0),
    archived INTEGER NOT NULL DEFAULT 0 CHECK (archived IN (0, 1)),
    archived_at TEXT,
    restored_at TEXT,
    pinned_at TEXT,
    starred INTEGER NOT NULL DEFAULT 0 CHECK (starred IN (0, 1)),
    first_input_excerpt TEXT,
    latest_input_excerpt TEXT,
    latest_reply_excerpt TEXT,
    git_branch_snapshot_json TEXT,
    reply_kind TEXT NOT NULL DEFAULT 'none' CHECK (reply_kind IN ('none', 'progress', 'final')),
    selected_cut_id TEXT,
    selected_checkpoint_digest TEXT,        -- cas/checkpoints/<sha256>.json
    last_primary_input_tokens INTEGER,
    context_limit INTEGER,
    selected_state_pin_id TEXT,             -- PinId in LocalDirStateBlobStore
    base_revision INTEGER NOT NULL DEFAULT 0,
    writer_epoch INTEGER NOT NULL DEFAULT 0,
    completion_version INTEGER NOT NULL DEFAULT 0,
    last_completed_run_id TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    activity_at TEXT NOT NULL,
    touched_at TEXT NOT NULL,
    CHECK ((role = 'worker') = (coordinator_thread_id IS NOT NULL)),
    CHECK ((kind = 'async_child') = (parent_thread_id IS NOT NULL)),
    CHECK (kind = 'root' OR role = 'ordinary'),
    CHECK ((kind = 'bot') = (thread_id = 'thread_bot')),
    CHECK ((kind = 'computer') = (thread_id = 'thread_computer')),
    CHECK ((schedule_id IS NULL) = (schedule_occurrence_id IS NULL)),
    CHECK (schedule_id IS NULL OR (kind = 'root' AND role = 'ordinary' AND memory_scope IS NULL)),
    CHECK (kind != 'async_child' OR auto_followup = 0),
    CHECK (coordinator_thread_id != thread_id),
    CHECK (parent_thread_id != thread_id)
);

CREATE INDEX idx_threads_nav ON threads(kind, archived, touched_at DESC, thread_id DESC);
CREATE INDEX idx_threads_unread ON threads(unread, touched_at DESC, thread_id DESC)
    WHERE kind='root' AND role!='worker' AND archived=0 AND unread=1 AND memory_scope IS NULL AND schedule_id IS NULL;
CREATE INDEX idx_threads_schedule ON threads(schedule_id,touched_at DESC,thread_id DESC) WHERE schedule_id IS NOT NULL;
CREATE UNIQUE INDEX idx_threads_schedule_occ ON threads(schedule_occurrence_id) WHERE schedule_occurrence_id IS NOT NULL;

CREATE VIEW ordinary_visible_roots AS
    SELECT * FROM threads WHERE kind='root' AND schedule_id IS NULL AND memory_scope IS NULL;
CREATE UNIQUE INDEX idx_memory_scope ON threads(memory_scope) WHERE memory_scope IS NOT NULL;

CREATE TABLE memory_organizer (
    scope TEXT NOT NULL PRIMARY KEY,
    manifest_json TEXT NOT NULL DEFAULT '{}',
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    last_outcome TEXT,
    last_run_id TEXT,
    successful_snapshot TEXT
) STRICT;

CREATE TABLE memory_revisions (
    seq INTEGER PRIMARY KEY,
    scope TEXT NOT NULL,
    path TEXT NOT NULL,
    version TEXT,
    prior_version TEXT,
    content TEXT,
    operation TEXT NOT NULL,
    created_at TEXT NOT NULL,
    CHECK ((version IS NULL) = (content IS NULL))
) STRICT;
CREATE INDEX idx_memory_history ON memory_revisions(scope,path,seq DESC);
CREATE INDEX idx_memory_scope_history ON memory_revisions(scope, seq DESC);

CREATE TABLE memory_mutation_intents (
    scope TEXT NOT NULL PRIMARY KEY,
    intent_json TEXT NOT NULL
) STRICT;
CREATE INDEX idx_threads_parent ON threads(parent_thread_id);

CREATE TABLE thread_configs (
    thread_id TEXT NOT NULL PRIMARY KEY REFERENCES threads(thread_id) ON DELETE CASCADE,
    config_version INTEGER NOT NULL DEFAULT 1,
    project_id TEXT,
    agent_runtime TEXT NOT NULL DEFAULT 'native' CHECK (agent_runtime IN ('native', 'acp')),
    agent_id TEXT NOT NULL,
    default_model_id TEXT,
    environment_profile_id TEXT NOT NULL,
    default_mount_alias TEXT,
    mounts_json TEXT NOT NULL DEFAULT '[]',
    mcp_servers_json TEXT,
    acp_options_json TEXT NOT NULL DEFAULT '{}',
    browser_bindings_json TEXT NOT NULL DEFAULT '[]',
    model_controls_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE project_mcp_trust (
    project_id TEXT NOT NULL,
    server_id TEXT NOT NULL,
    config_sha256 TEXT NOT NULL,
    approved_at TEXT NOT NULL,
    PRIMARY KEY (project_id, server_id)
);

-- Attachment identities are local to a Thread, including immutable display forks.
CREATE TABLE attachments (
    attachment_id TEXT NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    size INTEGER NOT NULL,
    filename TEXT,
    media_type TEXT,
    PRIMARY KEY (thread_id, attachment_id)
);

CREATE TABLE composer_drafts (
    scope_key TEXT PRIMARY KEY NOT NULL,
    thread_id TEXT REFERENCES threads(thread_id) ON DELETE CASCADE,
    draft_id TEXT NOT NULL UNIQUE,
    content_v1 BLOB NOT NULL,
    options_v1 BLOB NOT NULL,
    unsent_since TEXT,
    updated_at TEXT NOT NULL,
    preview_text TEXT NOT NULL DEFAULT '' CHECK(length(preview_text) <= 120),
    attachment_count INTEGER NOT NULL DEFAULT 0 CHECK(attachment_count BETWEEN 0 AND 8),
    CHECK((thread_id IS NOT NULL AND scope_key = 'thread:' || thread_id)
       OR (thread_id IS NULL AND substr(scope_key, 1, 4) = 'new:')),
    CHECK(unsent_since IS NOT NULL OR (attachment_count = 0 AND preview_text = ''))
) STRICT;

CREATE UNIQUE INDEX idx_drafts_thread ON composer_drafts(thread_id);
CREATE INDEX idx_drafts_unsent ON composer_drafts(unsent_since DESC, scope_key) WHERE unsent_since IS NOT NULL;
CREATE INDEX idx_configs_project ON thread_configs(project_id, thread_id);

CREATE TABLE thread_cleanup (
    thread_id TEXT NOT NULL PRIMARY KEY
);

CREATE INDEX idx_threads_coordinator ON threads(coordinator_thread_id) WHERE coordinator_thread_id IS NOT NULL;

CREATE TABLE thread_links (
    link_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    kind TEXT NOT NULL CHECK (kind IN ('worktree', 'url')),
    target TEXT NOT NULL,
    label TEXT,
    status_snapshot_json TEXT,
    status_updated_at TEXT,
    created_at TEXT NOT NULL,
    UNIQUE (thread_id, kind, target)
);

CREATE TABLE plugin_settings (
    plugin_id TEXT NOT NULL PRIMARY KEY,
    schema_digest TEXT NOT NULL,
    settings_json TEXT NOT NULL DEFAULT '{}',
    revision INTEGER NOT NULL DEFAULT 1,
    updated_at TEXT NOT NULL
);

CREATE TABLE inbox_items (
    item_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    project_id TEXT,
    run_id TEXT,
    tool_call_id TEXT,
    kind TEXT NOT NULL CHECK (kind IN ('result', 'milestone', 'needs_human')),
    title TEXT NOT NULL,
    message TEXT NOT NULL,
    read_at TEXT,
    done_at TEXT CHECK (done_at IS NULL OR read_at IS NOT NULL),
    section TEXT GENERATED ALWAYS AS (CASE WHEN kind='needs_human' THEN 'needs_human' ELSE 'updates' END) VIRTUAL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (run_id, thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
    UNIQUE (thread_id, run_id, tool_call_id)
);
CREATE INDEX idx_inbox_open ON inbox_items(section, created_at DESC, item_id DESC, read_at) WHERE done_at IS NULL;
CREATE INDEX idx_inbox_page ON inbox_items(created_at DESC, item_id DESC) WHERE done_at IS NULL;
CREATE INDEX idx_inbox_done ON inbox_items(done_at DESC, item_id DESC) WHERE done_at IS NOT NULL;

CREATE INDEX idx_threads_selected_checkpoint ON threads(selected_checkpoint_digest) WHERE selected_checkpoint_digest IS NOT NULL;
CREATE INDEX idx_threads_selected_pin ON threads(selected_state_pin_id) WHERE selected_state_pin_id IS NOT NULL;
CREATE INDEX idx_inbox_thread ON inbox_items(thread_id);

CREATE TABLE schedules (
    schedule_id TEXT PRIMARY KEY CHECK (length(schedule_id)=36 AND substr(schedule_id,1,4)='sch_'),
    name TEXT NOT NULL,
    prompt TEXT NOT NULL,
    target_mode TEXT NOT NULL CHECK(target_mode IN ('thread','new_thread')),
    target_thread_id TEXT REFERENCES threads(thread_id) ON DELETE CASCADE,
    target_project_id TEXT,
    target_agent_id TEXT,
    target_model_id TEXT,
    created_by_thread_id TEXT REFERENCES threads(thread_id) ON DELETE CASCADE,
    rule_kind TEXT NOT NULL CHECK(rule_kind IN ('cron','interval','once')),
    rule_json TEXT NOT NULL,
    enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
    next_at INTEGER,
    expires_at INTEGER,
    max_runs INTEGER CHECK(max_runs > 0),
    run_count INTEGER NOT NULL DEFAULT 0 CHECK(run_count >= 0),
    max_lateness_seconds INTEGER NOT NULL CHECK(max_lateness_seconds >= 0),
    version INTEGER NOT NULL DEFAULT 1,
    paused_reason TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    delete_requested_at INTEGER,
    CHECK ((target_mode='thread') = (target_thread_id IS NOT NULL))
) STRICT;
CREATE INDEX idx_schedules_owner_order ON schedules(enabled DESC,created_at DESC,schedule_id) WHERE delete_requested_at IS NULL;
CREATE INDEX idx_schedules_due ON schedules(next_at) WHERE enabled=1 AND next_at IS NOT NULL;
CREATE INDEX idx_schedules_expires ON schedules(expires_at) WHERE enabled=1 AND expires_at IS NOT NULL;
CREATE INDEX idx_schedules_target ON schedules(target_thread_id);
CREATE INDEX idx_schedules_creator ON schedules(created_by_thread_id);

CREATE TABLE bot_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    introduced INTEGER NOT NULL DEFAULT 0 CHECK(introduced IN (0,1)),
    paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1)),
    last_heartbeat_at INTEGER,
    unread INTEGER NOT NULL DEFAULT 0 CHECK(unread >= 0)
) STRICT;
INSERT INTO bot_state(singleton) VALUES(1);

CREATE TABLE bot_inbox (
    seq INTEGER PRIMARY KEY,
    envelope_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('heartbeat','message','intro','inbox')),
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
) STRICT;
CREATE UNIQUE INDEX idx_bot_heartbeat ON bot_inbox(kind) WHERE kind='heartbeat';
CREATE INDEX idx_bot_inbox_order ON bot_inbox((kind='intro') DESC,(kind='heartbeat') DESC,seq);

CREATE TABLE bot_notes (
    thread_id TEXT PRIMARY KEY REFERENCES threads(thread_id) ON DELETE CASCADE,
    note TEXT NOT NULL CHECK(length(CAST(note AS BLOB)) <= 16384),
    updated_at INTEGER NOT NULL
) STRICT;
