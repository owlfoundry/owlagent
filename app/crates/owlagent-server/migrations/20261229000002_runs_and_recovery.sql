CREATE TABLE runs (
    run_id TEXT NOT NULL PRIMARY KEY,                -- 'run_<32hex>'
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
    purpose TEXT NOT NULL DEFAULT 'chat' CHECK (purpose IN ('chat', 'manual_compact', 'fork_projection')),
    turn_key TEXT,
    approval_revision INTEGER NOT NULL DEFAULT 0,
    approval_soft_deadline INTEGER,
    approval_hard_deadline INTEGER,
    pending_approvals_json TEXT,            -- Detached DeferredToolRequests batch when waiting_approval
    input_json TEXT,
    prompt_source_id TEXT,
    input_excerpt TEXT,
    history_revision INTEGER NOT NULL DEFAULT 0,
    dispatched INTEGER NOT NULL DEFAULT 0 CHECK (dispatched IN (0, 1)),
    goal_json TEXT,
    goal_boundary_json TEXT,
    safe_failure_json TEXT,
    usage_summary_json TEXT,
    schedule_id TEXT,
    schedule_occurrence_id TEXT,
    schedule_name_snapshot TEXT,
    schedule_authority TEXT NOT NULL DEFAULT 'none' CHECK(schedule_authority IN ('none','interactive','scheduled')),
    started_at TEXT NOT NULL,
    ended_at TEXT,
    CHECK ((schedule_id IS NULL) = (schedule_occurrence_id IS NULL)),
    CHECK ((schedule_id IS NULL) = (schedule_name_snapshot IS NULL)),
    CHECK ((schedule_authority = 'scheduled') = (schedule_occurrence_id IS NOT NULL)),
    UNIQUE (run_id, thread_id)
);

CREATE UNIQUE INDEX idx_runs_prompt_source ON runs(thread_id, prompt_source_id) WHERE prompt_source_id IS NOT NULL;

CREATE TABLE thread_pending_prompt (
    thread_id TEXT PRIMARY KEY REFERENCES threads(thread_id) ON DELETE CASCADE,
    execution_id TEXT NOT NULL,
    continuation_id TEXT,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    projected_parts INTEGER NOT NULL DEFAULT 0,
    frozen_parts INTEGER NOT NULL DEFAULT 0,
    partial INTEGER NOT NULL DEFAULT 0 CHECK(partial IN (0,1)),
    FOREIGN KEY (execution_id, thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE
) STRICT;

CREATE UNIQUE INDEX idx_thread_pending_prompt_execution ON thread_pending_prompt(execution_id);

CREATE INDEX idx_runs_schedule_occ ON runs(schedule_occurrence_id) WHERE schedule_occurrence_id IS NOT NULL;
CREATE INDEX idx_runs_thread ON runs(thread_id, started_at DESC, run_id DESC);
CREATE INDEX idx_runs_epoch ON runs(thread_id, writer_epoch DESC);
CREATE INDEX idx_runs_history_epoch ON runs(thread_id, history_revision, writer_epoch DESC);
CREATE INDEX idx_runs_usage ON runs(started_at DESC, run_id DESC) WHERE usage_summary_json IS NOT NULL;
CREATE INDEX idx_runs_history ON runs(started_at DESC, run_id DESC);

CREATE INDEX idx_runs_checkpoint ON runs(latest_checkpoint_digest) WHERE latest_checkpoint_digest IS NOT NULL;
CREATE INDEX idx_runs_composition ON runs(composition_digest);
CREATE INDEX idx_runs_latest_cut ON runs(latest_cut_id) WHERE latest_cut_id IS NOT NULL;

CREATE UNIQUE INDEX active_segment ON runs(thread_id) WHERE ended_at IS NULL;
CREATE INDEX idx_runs_turn ON runs(thread_id, turn_key, segment_index) WHERE turn_key IS NOT NULL;

CREATE TABLE turn_cuts (
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    cut_id TEXT NOT NULL,
    run_id TEXT,
    ordinal INTEGER NOT NULL,
    predecessor_id TEXT,
    digest TEXT,
    pin_id TEXT,
    lineage_id TEXT NOT NULL,
    history_revision INTEGER NOT NULL,
    turn_key TEXT,
    display_through INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
    kind TEXT NOT NULL CHECK(kind IN ('terminal','compact','fork_base','rebind')),
    PRIMARY KEY(thread_id, cut_id),
    UNIQUE(thread_id, ordinal, kind)
) STRICT;
CREATE INDEX idx_cut_digest ON turn_cuts(digest) WHERE digest IS NOT NULL;
CREATE INDEX idx_cut_pin ON turn_cuts(pin_id) WHERE pin_id IS NOT NULL;
CREATE INDEX idx_cut_turn ON turn_cuts(thread_id, turn_key) WHERE turn_key IS NOT NULL;

CREATE TABLE auxiliary_jobs (
    job_id TEXT PRIMARY KEY NOT NULL,
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    source_run_id TEXT NOT NULL,
    purpose TEXT NOT NULL CHECK(purpose IN ('input_prediction','chat_title','memory_organize')),
    status TEXT NOT NULL CHECK(status IN ('running','completed','skipped','failed','cancelled')),
    model_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    call_id TEXT,
    usage_json TEXT,
    created_at TEXT NOT NULL,
    ended_at TEXT,
    UNIQUE(thread_id,purpose,source_run_id)
) STRICT;
CREATE INDEX idx_auxiliary_jobs_day ON auxiliary_jobs(created_at,purpose);

CREATE TABLE subagent_executions (
    execution_id TEXT NOT NULL PRIMARY KEY,
    parent_thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    parent_lineage_id TEXT NOT NULL,
    parent_run_id TEXT NOT NULL,
    call_key_json TEXT NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('delegate', 'resume')),
    operands_digest TEXT NOT NULL,
    generation TEXT NOT NULL,
    limits_json TEXT NOT NULL,
    child_thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    admitted_run_id TEXT NOT NULL,
    child_run_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    resumed_from TEXT REFERENCES subagent_executions(execution_id) ON DELETE SET NULL,
    source TEXT NOT NULL DEFAULT 'declared' CHECK (source IN ('declared','dynamic','builtin','markdown')),
    definition_digest TEXT,
    role_label TEXT,
    answer_excerpt TEXT,
    detail_expired_at TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (parent_run_id, parent_thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
    FOREIGN KEY (admitted_run_id, child_thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
    FOREIGN KEY (child_run_id, child_thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
    UNIQUE(parent_lineage_id, call_key_json, operation)
);

CREATE INDEX subagent_owner_page ON subagent_executions(parent_thread_id, execution_id);
CREATE INDEX subagent_child ON subagent_executions(child_thread_id);
CREATE INDEX subagent_child_run ON subagent_executions(child_run_id);

CREATE INDEX idx_subagent_resumed_from ON subagent_executions(resumed_from);

CREATE TABLE inline_subagent_claims (
    parent_thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    parent_lineage_id TEXT NOT NULL,
    call_key_json TEXT NOT NULL,
    previous_cut_id TEXT,
    parent_run_id TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
    inline_run_id TEXT UNIQUE,
    PRIMARY KEY (parent_lineage_id, call_key_json),
    UNIQUE (parent_lineage_id, previous_cut_id)
);

CREATE TABLE acp_sessions (
    thread_id TEXT NOT NULL PRIMARY KEY REFERENCES threads(thread_id) ON DELETE CASCADE,
    agent_id TEXT NOT NULL,
    config_digest TEXT NOT NULL,
    peer_session_id TEXT NOT NULL,
    options_json TEXT NOT NULL DEFAULT '[]',
    control_baseline_json TEXT NOT NULL DEFAULT '{}',
    supports_compact INTEGER NOT NULL DEFAULT 0 CHECK(supports_compact IN (0,1)),
    context_json TEXT,
    usage_high_water_json TEXT NOT NULL DEFAULT '{}',
    memory_state_json TEXT NOT NULL DEFAULT '{}',
    updated_at TEXT NOT NULL
);

CREATE TABLE acp_memory_effects (
    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    tool_id TEXT NOT NULL,
    operands_digest TEXT NOT NULL,
    result_json TEXT,
    PRIMARY KEY (run_id,tool_id)
) STRICT;

CREATE TABLE pending_interactions (
    interaction_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    scope_digest TEXT NOT NULL,
    execution_id TEXT,
    metadata_json TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    FOREIGN KEY (run_id, thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE
);
CREATE INDEX pending_interactions_by_thread ON pending_interactions(thread_id, run_id, scope_digest);
CREATE INDEX pending_interactions_by_run ON pending_interactions(run_id);

CREATE TABLE native_image_publications (
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    publication_key TEXT NOT NULL,
    object_uri TEXT,
    PRIMARY KEY (thread_id, publication_key)
);

CREATE TABLE generation_admissions (
    call_id TEXT NOT NULL PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    binding_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('admitted','held','released','settled','suspended','uncertain')),
    evidence_json TEXT
);
CREATE INDEX generation_admissions_by_run ON generation_admissions(run_id);

CREATE TABLE usage_delta_receipts (
    usage_id TEXT NOT NULL,
    after_sequence INTEGER NOT NULL,
    through_sequence INTEGER NOT NULL CHECK (through_sequence > after_sequence),
    writer_run TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    reported_writer TEXT NOT NULL,
    digest TEXT NOT NULL,
    records_json TEXT NOT NULL,
    PRIMARY KEY (usage_id, after_sequence, through_sequence)
);

CREATE INDEX idx_usage_writer ON usage_delta_receipts(writer_run);

CREATE TABLE usage_facts (
    usage_id TEXT NOT NULL,
    contribution_key TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision >= 0),
    writer_run TEXT NOT NULL,
    day_utc TEXT NOT NULL,
    project_id TEXT,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('chat','input_prediction','title','compaction','memory_organize')),
    actor TEXT NOT NULL CHECK (actor IN ('root','subagent')),
    input_tokens INTEGER,
    output_tokens INTEGER,
    cache_read INTEGER,
    cache_write INTEGER,
    reasoning INTEGER,
    amount TEXT,
    currency TEXT,
    valuation TEXT NOT NULL,
    PRIMARY KEY (usage_id, contribution_key),
    CHECK ((amount IS NULL) = (currency IS NULL))
) STRICT;

CREATE INDEX idx_usage_day ON usage_facts(day_utc, project_id, provider, model, actor, kind);
CREATE INDEX idx_usage_facts_writer ON usage_facts(writer_run);

CREATE TABLE quota_cache (
    source_key TEXT NOT NULL PRIMARY KEY,
    login_revision INTEGER NOT NULL,
    generation TEXT NOT NULL,
    checked_at INTEGER,
    observed_at INTEGER,
    snapshot_json TEXT,
    status TEXT NOT NULL CHECK (status IN ('available','stale','unavailable')),
    cooldown_until INTEGER
) STRICT;

CREATE INDEX idx_inline_parent ON inline_subagent_claims(parent_thread_id);
CREATE INDEX idx_inline_parent_run ON inline_subagent_claims(parent_run_id);

CREATE TABLE blob_pin_retirements (
    pin_id TEXT NOT NULL PRIMARY KEY
);

CREATE TABLE publication_receipts (
    cut_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    boundary_seq INTEGER NOT NULL,
    committed_revision INTEGER NOT NULL,
    digest TEXT NOT NULL,
    UNIQUE(run_id, boundary_seq)
);

CREATE INDEX idx_publication_thread ON publication_receipts(thread_id);

CREATE TABLE effects (
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    operation TEXT NOT NULL,
    run_id TEXT NOT NULL,
    intent_digest TEXT NOT NULL,
    evidence_json TEXT,
    FOREIGN KEY (run_id, thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
    PRIMARY KEY(thread_id,operation)
);

CREATE TABLE restart_handoffs (
    run_id TEXT NOT NULL PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
    instance_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('watching', 'ready', 'consumed')),
    updated_at TEXT NOT NULL
);

-- An empty Computer head still owns its monotonic writer fence.
CREATE TABLE computer_head (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    cut_id TEXT,
    writer_epoch INTEGER NOT NULL,
    checkpoint_digest TEXT,
    display_digest TEXT,
    CHECK ((cut_id IS NULL) = (checkpoint_digest IS NULL)),
    CHECK ((cut_id IS NULL) = (display_digest IS NULL))
);

-- An accepted receipt and captured draft deletion commit together.
CREATE TABLE steering_submissions (
    run_id TEXT NOT NULL REFERENCES runs ON DELETE CASCADE,
    submission_id TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    draft_id TEXT,
    clear_v1 BLOB,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'accepted', 'rejected', 'unconfirmed')),
    receipt_json TEXT,
    CHECK ((state IN ('pending', 'unconfirmed')) = (receipt_json IS NULL)),
    CHECK((draft_id IS NULL) = (clear_v1 IS NULL)),
    PRIMARY KEY (run_id, submission_id)
);

CREATE TABLE thread_mailbox (
    message_id TEXT NOT NULL PRIMARY KEY,
    to_thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    from_thread_id TEXT,
    from_run_id TEXT,
    kind TEXT NOT NULL CHECK (kind IN ('task', 'report', 'lifecycle','subagent_progress','subagent_terminal','tool_execution')),
    body TEXT NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    delivered_at TEXT,
    delivered_run_id TEXT,
    delivery_key TEXT UNIQUE,
    recipient_lineage_id TEXT
);
CREATE INDEX idx_mailbox_thread ON thread_mailbox(to_thread_id);
CREATE INDEX idx_thread_mailbox_delivered_run
    ON thread_mailbox(delivered_run_id, created_at) WHERE delivered_run_id IS NOT NULL;
CREATE INDEX idx_mailbox_pending
    ON thread_mailbox(to_thread_id, created_at) WHERE delivered_at IS NULL;
CREATE INDEX idx_mailbox_reports ON thread_mailbox(from_run_id) WHERE kind = 'report';
CREATE UNIQUE INDEX idx_mailbox_pending_lifecycle
    ON thread_mailbox(to_thread_id) WHERE kind='lifecycle' AND delivered_at IS NULL;

CREATE TABLE schedule_runs (
    occurrence_id TEXT PRIMARY KEY CHECK(length(occurrence_id)=36 AND substr(occurrence_id,1,4)='occ_'),
    schedule_id TEXT NOT NULL REFERENCES schedules(schedule_id) ON DELETE CASCADE,
    trigger TEXT NOT NULL CHECK(trigger IN ('timer','manual')),
    scheduled_at INTEGER NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('dispatching','running','succeeded','failed','interrupted','skipped','cancelled')),
    outcome TEXT,
    thread_id TEXT REFERENCES threads(thread_id) ON DELETE SET NULL,
    run_id TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
    created_at INTEGER NOT NULL,
    ended_at INTEGER,
    unread INTEGER NOT NULL DEFAULT 0 CHECK(unread IN (0,1)),
    CHECK ((status IN ('dispatching','running')) = (ended_at IS NULL))
) STRICT;
CREATE UNIQUE INDEX idx_schedule_runs_one_active ON schedule_runs(schedule_id) WHERE ended_at IS NULL;
CREATE UNIQUE INDEX idx_schedule_runs_timer_slot ON schedule_runs(schedule_id,scheduled_at) WHERE trigger='timer';
CREATE INDEX idx_schedule_runs_recent ON schedule_runs(schedule_id,scheduled_at DESC,occurrence_id DESC);
CREATE INDEX idx_schedule_runs_settled_created ON schedule_runs(schedule_id, created_at DESC, occurrence_id DESC) WHERE ended_at IS NOT NULL;
CREATE INDEX idx_schedule_runs_run ON schedule_runs(run_id) WHERE run_id IS NOT NULL;
CREATE INDEX idx_schedule_runs_thread ON schedule_runs(thread_id) WHERE thread_id IS NOT NULL;

CREATE TABLE bot_inputs (
    input_id TEXT PRIMARY KEY,
    run_id TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
    envelope_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_bot_inputs_run ON bot_inputs(run_id);

CREATE TABLE bot_messages (
    seq INTEGER PRIMARY KEY,
    message_id TEXT NOT NULL UNIQUE,
    role TEXT NOT NULL CHECK(role IN ('user','assistant')),
    run_id TEXT REFERENCES runs(run_id) ON DELETE SET NULL,
    text TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    attachments_json TEXT NOT NULL DEFAULT '[]'
) STRICT;
CREATE INDEX idx_bot_messages_run ON bot_messages(run_id);

-- Only Runs whose owner received (or could have received) a SEP-2663 task
-- identity are visible through tasks/get and tasks/cancel.
CREATE TABLE automation_tasks (
    run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE NOT NULL
) STRICT;

CREATE TABLE codeact_state (
    thread_id TEXT PRIMARY KEY REFERENCES threads(thread_id) ON DELETE CASCADE NOT NULL,
    lineage_id TEXT NOT NULL,
    state_json TEXT NOT NULL
) STRICT;
