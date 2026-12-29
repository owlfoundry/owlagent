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

CREATE UNIQUE INDEX active_segment ON runs(thread_id) WHERE ended_at IS NULL;

CREATE TABLE publication_receipts (
    cut_id TEXT PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    boundary_seq INTEGER NOT NULL,
    committed_revision INTEGER NOT NULL,
    digest TEXT NOT NULL,
    UNIQUE(run_id, boundary_seq)
);

CREATE TABLE effects (
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    operation TEXT NOT NULL,
    run_id TEXT NOT NULL,
    intent_digest TEXT NOT NULL,
    evidence_json TEXT,
    PRIMARY KEY(thread_id,operation)
);

CREATE TABLE restart_handoffs (
    batch_id TEXT PRIMARY KEY,
    instance_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('watching', 'ready', 'consumed')),
    entries_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE computer_head (
    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
    cut_id TEXT NOT NULL,
    writer_epoch INTEGER NOT NULL,
    checkpoint_digest TEXT NOT NULL,
    display_digest TEXT NOT NULL
);

-- An offer is not an acknowledgment. The receipt and draft tombstone commit together.
CREATE TABLE steering_submissions (
    run_id TEXT NOT NULL REFERENCES runs ON DELETE CASCADE,
    submission_id TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    draft_revision INTEGER,
    receipt_json TEXT,
    PRIMARY KEY (run_id, submission_id)
);
