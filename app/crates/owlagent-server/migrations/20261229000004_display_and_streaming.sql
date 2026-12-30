CREATE TABLE display_runs (
    run_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL,
    run_ordinal INTEGER NOT NULL,
    producer_incarnation TEXT NOT NULL,
    watermark INTEGER NOT NULL DEFAULT 0,
    sealed_page_count INTEGER NOT NULL DEFAULT 0,
    active_tail_json TEXT NOT NULL,         -- Unsealed suffix and tail bindings
    continuation_json TEXT NOT NULL,        -- DisplayContinuation
    updated_at TEXT NOT NULL,
    open_calls_json TEXT NOT NULL DEFAULT '{}',
    FOREIGN KEY (run_id, thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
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

CREATE INDEX idx_display_digest ON display_pages(digest_sha256, run_id);

CREATE TABLE display_journal (
    run_id TEXT NOT NULL REFERENCES display_runs(run_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,              -- 1-based FramePosition::Durable(position)
    event_json TEXT NOT NULL,
    patch_json TEXT NOT NULL,
    PRIMARY KEY (run_id, position)
);
