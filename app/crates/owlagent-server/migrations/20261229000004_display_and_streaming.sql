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

-- The display archive is immutable; selection changes only the active path.
CREATE TABLE turn_display (
    thread_id TEXT NOT NULL REFERENCES threads ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    run_id TEXT NOT NULL REFERENCES display_runs ON DELETE CASCADE,
    display_through INTEGER NOT NULL,
    history_revision INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
    PRIMARY KEY (thread_id, ordinal),
    UNIQUE (run_id)
) STRICT;
CREATE INDEX idx_turn_display_active ON turn_display(thread_id, ordinal DESC, run_id) WHERE active=1;

CREATE TRIGGER track_turn_display_insert AFTER INSERT ON display_runs BEGIN
    INSERT INTO turn_display(thread_id,ordinal,run_id,display_through,history_revision)
        SELECT new.thread_id,new.run_ordinal,new.run_id,new.watermark,history_revision
        FROM threads WHERE thread_id=new.thread_id;
END;
CREATE TRIGGER track_turn_display_watermark AFTER UPDATE OF watermark ON display_runs BEGIN
    UPDATE turn_display SET display_through=new.watermark WHERE run_id=new.run_id;
END;

CREATE TABLE display_pages (
    run_id TEXT NOT NULL REFERENCES display_runs(run_id) ON DELETE CASCADE,
    page_index INTEGER NOT NULL,
    first_ordinal INTEGER NOT NULL,
    last_ordinal INTEGER NOT NULL,
    digest_sha256 TEXT NOT NULL,            -- Points to cas/display_pages/<digest_sha256>.json
    PRIMARY KEY (run_id, page_index)
);

CREATE INDEX idx_display_digest ON display_pages(digest_sha256, run_id);

-- Index authored and steering attachments independently of page and journal retention.
CREATE TABLE display_attachments (
    run_id TEXT NOT NULL REFERENCES display_runs(run_id) ON DELETE CASCADE,
    attachment_id TEXT NOT NULL,
    PRIMARY KEY (run_id, attachment_id)
);

CREATE TABLE display_journal (
    run_id TEXT NOT NULL REFERENCES display_runs(run_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,              -- 1-based FramePosition::Durable(position)
    event_json TEXT NOT NULL,
    patch_json TEXT NOT NULL,
    PRIMARY KEY (run_id, position)
);

CREATE TABLE share_grants (
    share_id TEXT PRIMARY KEY NOT NULL,
    scope TEXT NOT NULL CHECK(scope IN ('thread', 'project')),
    target_id TEXT NOT NULL CHECK(length(target_id) > 0),
    permission TEXT NOT NULL CHECK(permission IN ('view', 'prompt')),
    key_digest BLOB NOT NULL UNIQUE CHECK(length(key_digest) = 32),
    created_at INTEGER NOT NULL,
    expires_at INTEGER,
    revoked_at INTEGER,
    thread_target TEXT GENERATED ALWAYS AS (CASE WHEN scope = 'thread' THEN target_id END) VIRTUAL REFERENCES threads(thread_id) ON DELETE CASCADE,
    CHECK(expires_at IS NULL OR expires_at - created_at IN (3600, 86400, 604800)),
    CHECK(revoked_at IS NULL OR revoked_at >= created_at)
) STRICT;

CREATE INDEX idx_share_thread ON share_grants(thread_target);
CREATE INDEX idx_share_active ON share_grants(scope, target_id, created_at DESC, share_id) WHERE revoked_at IS NULL;

CREATE TABLE push_subscriptions (
    subscription_id TEXT PRIMARY KEY,
    browser_id TEXT NOT NULL,
    endpoint TEXT NOT NULL UNIQUE,
    p256dh TEXT NOT NULL,
    auth TEXT NOT NULL,
    scope TEXT NOT NULL CHECK(scope IN ('all','bot','inbox')),
    locale TEXT NOT NULL CHECK(locale IN ('en','zh-CN')),
    last_active_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) STRICT;
CREATE INDEX idx_push_updated ON push_subscriptions(updated_at);
CREATE INDEX idx_push_browser ON push_subscriptions(browser_id);

CREATE TABLE mcp_app_references (
    app_id TEXT NOT NULL PRIMARY KEY,
    thread_id TEXT NOT NULL REFERENCES threads(thread_id) ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    call_key_json TEXT NOT NULL,
    server_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    snapshot_digest TEXT NOT NULL,
    resource_digest TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (run_id, thread_id) REFERENCES runs(run_id, thread_id) ON DELETE CASCADE,
    UNIQUE (run_id, call_key_json)
);
CREATE INDEX idx_mcp_apps_thread ON mcp_app_references(thread_id, run_id);
CREATE INDEX idx_mcp_apps_snapshot ON mcp_app_references(snapshot_digest);
CREATE INDEX idx_mcp_apps_resource ON mcp_app_references(resource_digest) WHERE resource_digest IS NOT NULL;

CREATE TABLE mcp_app_requests (
    app_id TEXT NOT NULL REFERENCES mcp_app_references(app_id) ON DELETE CASCADE,
    request_key TEXT NOT NULL,
    method TEXT NOT NULL,
    params_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'denied', 'dispatched', 'settled')),
    result_json TEXT,
    created_at TEXT NOT NULL,
    PRIMARY KEY (app_id, request_key)
);
