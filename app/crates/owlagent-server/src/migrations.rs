//! An application database must contain an exact prefix of the embedded schema.
use anyhow::{Result, ensure};
use rusqlite::{Connection, TransactionBehavior, params};

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub checksum: &'static str,
    pub sql: &'static str,
}
include!(concat!(env!("OUT_DIR"), "/migrations.rs"));

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum MigrationError {
    #[error("database migration {0} is newer than this binary")]
    UnsupportedNewerVersion(i64),
    #[error("migration {0} differs from its recorded name or checksum")]
    ChecksumMismatch(i64),
    #[error("database migration history is not a prefix: expected {0}")]
    MissingEarlierVersion(i64),
}

#[must_use]
pub fn max_supported_version() -> i64 {
    MIGRATIONS[MIGRATIONS.len() - 1].version
}

fn verified_prefix(conn: &Connection) -> Result<usize> {
    if !conn.table_exists(None, "schema_migrations")? {
        return Ok(0);
    }
    let latest: Option<i64> =
        conn.query_row("SELECT max(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })?;
    if let Some(version) = latest
        && version > max_supported_version()
    {
        return Err(MigrationError::UnsupportedNewerVersion(version).into());
    }
    let mut statement =
        conn.prepare("SELECT version,name,checksum FROM schema_migrations ORDER BY version")?;
    let mut rows = statement.query([])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let applied: i64 = row.get(0)?;
        let expected = &MIGRATIONS[count];
        if applied != expected.version {
            return Err(MigrationError::MissingEarlierVersion(expected.version).into());
        }
        if row.get::<_, String>(1)? != expected.name
            || row.get::<_, String>(2)? != expected.checksum
        {
            return Err(MigrationError::ChecksumMismatch(applied).into());
        }
        count += 1;
    }
    Ok(count)
}

/// Check downgrade compatibility without creating tables or changing journal mode.
/// # Errors
/// Rejects newer databases, missing predecessors and altered migration records.
pub fn verify_readonly(conn: &Connection) -> Result<()> {
    verified_prefix(conn).map(|_| ())
}

/// Install the remaining suffix under the daemon's exclusive startup lock.
/// # Errors
/// Propagates verification, database, durability and referential integrity failures.
pub fn apply(conn: &mut Connection) -> Result<()> {
    let applied = verified_prefix(conn)?;
    // Changing auto_vacuum from NONE after creating a table would require a full VACUUM.
    if !conn
        .prepare("SELECT 1 FROM sqlite_schema LIMIT 1")?
        .exists([])?
    {
        conn.pragma_update(None, "auto_vacuum", "INCREMENTAL")?;
        let mode: u8 = conn.pragma_query_value(None, "auto_vacuum", |r| r.get(0))?;
        ensure!(
            mode == 2,
            "incremental auto_vacuum required for a new database"
        );
    }
    let journal: String = conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
    ensure!(journal == "wal", "WAL mode required");
    conn.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            checksum TEXT NOT NULL,
            applied_at TEXT NOT NULL
        );",
    )?;
    for m in &MIGRATIONS[applied..] {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(m.sql)?;
        ensure!(
            !tx.prepare("PRAGMA foreign_key_check")?.exists([])?,
            "foreign key violation in {}",
            m.name
        );
        tx.execute(
            "INSERT INTO schema_migrations(version,name,checksum,applied_at) VALUES(?,?,?,?)",
            params![m.version, m.name, m.checksum, crate::now()?],
        )?;
        tx.commit()?;
    }
    Ok(())
}

#[test]
fn only_verified_prefixes_may_advance() {
    use MigrationError::{ChecksumMismatch, MissingEarlierVersion, UnsupportedNewerVersion};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db");
    let mut conn = Connection::open(&path).unwrap();
    verify_readonly(&conn).unwrap();
    assert!(!conn.table_exists(None, "schema_migrations").unwrap());
    apply(&mut conn).unwrap();
    drop(conn);
    let mut conn = Connection::open(path).unwrap();
    apply(&mut conn).unwrap();
    assert_eq!(verified_prefix(&conn).unwrap(), MIGRATIONS.len());
    let newer = max_supported_version() + 1;
    conn.execute(
        "INSERT INTO schema_migrations VALUES(?,'future','future','now')",
        [newer],
    )
    .unwrap();
    assert_eq!(
        verify_readonly(&conn)
            .unwrap_err()
            .downcast::<MigrationError>()
            .unwrap(),
        UnsupportedNewerVersion(newer)
    );
    conn.execute("DELETE FROM schema_migrations WHERE version=?", [newer])
        .unwrap();
    let first = MIGRATIONS[0].version;
    conn.execute(
        "UPDATE schema_migrations SET checksum='tampered' WHERE version=?",
        [first],
    )
    .unwrap();
    assert_eq!(
        apply(&mut conn)
            .unwrap_err()
            .downcast::<MigrationError>()
            .unwrap(),
        ChecksumMismatch(first)
    );
    conn.execute("DELETE FROM schema_migrations WHERE version=?", [first])
        .unwrap();
    assert_eq!(
        apply(&mut conn)
            .unwrap_err()
            .downcast::<MigrationError>()
            .unwrap(),
        MissingEarlierVersion(first)
    );
}

#[test]
fn ownership_checks_and_hot_indexes_match_the_baseline() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    let insert = "INSERT INTO threads(thread_id,lineage_id,kind,role,coordinator_thread_id,parent_thread_id,
        created_at,updated_at,activity_at,touched_at,auto_followup) VALUES(?1,?1,?2,?3,?4,?5,'now','now','now','now',?2='root')";
    let parent = Some("root");
    let none: Option<&str> = None;
    db.execute(insert, params!["root", "root", "coordinator", none, none])?;
    for (kind, role, owner, child_of) in [
        ("root", "worker", none, none),
        ("root", "ordinary", parent, none),
        ("root", "ordinary", none, parent),
        ("async_child", "async_child", none, none),
    ] {
        assert!(
            db.execute(insert, params!["invalid", kind, role, owner, child_of])
                .is_err()
        );
    }
    db.execute(insert, params!["worker", "root", "worker", parent, none])?;
    db.execute(
        insert,
        params!["child", "async_child", "ordinary", none, parent],
    )?;
    assert!(
        db.execute("DELETE FROM threads WHERE thread_id='root'", [])
            .is_err()
    );
    assert!(!db.prepare("PRAGMA foreign_key_check")?.exists([])?);
    for (sql, index) in [
        (
            "SELECT thread_id FROM threads WHERE memory_scope='global'",
            "idx_memory_scope",
        ),
        (
            "SELECT seq,version FROM memory_revisions WHERE scope='global' AND path='MEMORY.md' AND seq<100 ORDER BY seq DESC LIMIT 50",
            "idx_memory_history",
        ),
        (
            "SELECT execution_id FROM subagent_executions WHERE parent_thread_id='root' AND execution_id>'cursor' ORDER BY execution_id LIMIT 50",
            "subagent_owner_page",
        ),
        (
            "SELECT thread_id FROM ordinary_visible_roots WHERE archived=0 ORDER BY touched_at DESC,thread_id DESC LIMIT 100",
            "idx_threads_nav",
        ),
        (
            "SELECT thread_id FROM threads WHERE parent_thread_id='root'",
            "idx_threads_parent",
        ),
        (
            "SELECT count(*) FROM threads INDEXED BY idx_threads_unread WHERE kind='root' AND role!='worker' AND archived=0 AND unread=1 AND schedule_id IS NULL AND memory_scope IS NULL",
            "idx_threads_unread",
        ),
        (
            "SELECT item_id FROM inbox_items WHERE section='needs_human' AND done_at IS NULL AND (created_at,item_id)<('now','x') ORDER BY created_at DESC,item_id DESC",
            "idx_inbox_open",
        ),
        (
            "SELECT item_id FROM inbox_items WHERE done_at IS NOT NULL AND (done_at,item_id)<('now','x') ORDER BY done_at DESC,item_id DESC",
            "idx_inbox_done",
        ),
        (
            "SELECT run_id FROM runs WHERE thread_id='root' ORDER BY writer_epoch DESC LIMIT 1",
            "idx_runs_epoch",
        ),
        (
            "SELECT run_id FROM runs WHERE ended_at IS NULL",
            "active_segment",
        ),
        (
            "SELECT status FROM runs WHERE run_id='run'",
            "sqlite_autoindex_runs_1",
        ),
        (
            "SELECT run_id FROM runs ORDER BY started_at DESC,run_id DESC LIMIT 200",
            "idx_runs_history",
        ),
    ] {
        let plan: String = db.query_row(&format!("EXPLAIN QUERY PLAN {sql}"), [], |r| r.get(3))?;
        assert!(plan.contains(index), "{sql}: {plan}");
    }
    Ok(())
}

#[cfg(test)]
fn details(db: &Connection, sql: &str, binds: impl rusqlite::Params) -> Result<String> {
    Ok(db
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
        .query_map(binds, |row| row.get::<_, String>(3))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .join("\n"))
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "query plans exercised against one baseline database"
)]
fn production_queries_seek_deep_pages_and_index_cascades() -> Result<()> {
    use crate::cas::Kind;
    use crate::retention::{BLOB_PIN_ROOT, cas_root_sql};

    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    let absent = Option::<String>::None;
    let nav = details(
        &db,
        &crate::threads::list_sql("touched_at", "AND archived=0", true),
        params![
            absent,
            absent,
            100,
            false,
            absent,
            Option::<bool>::None,
            "2026-12-30T00:00:00Z",
            "thread_deep"
        ],
    )?;
    assert!(
        nav.contains("idx_threads_nav") && nav.contains("(touched_at,thread_id)<(?,?)"),
        "{nav}"
    );
    let display = details(
        &db,
        &crate::display::window_sql(true),
        params!["thread_deep", 20, 50],
    )?;
    assert!(
        display.contains("idx_turn_display_active") && display.contains("ordinal<?"),
        "{display}"
    );
    let pages = details(&db, crate::display::WINDOW_PAGES, [r#"["run_deep"]"#])?;
    assert!(
        pages.contains("SEARCH p USING") && pages.contains("run_id=?"),
        "{pages}"
    );
    let usage = details(&db, crate::executions::USAGE_SQL, [])?;
    assert!(
        usage.contains("idx_runs_usage") && !usage.contains("TEMP B-TREE"),
        "{usage}"
    );
    let day = details(
        &db,
        crate::usage_ledger::DAILY_SQL,
        params!["2026-12-24", "2026-12-30", absent],
    )?;
    assert!(
        day.contains("SEARCH usage_facts USING INDEX idx_usage_day")
            && !day.contains("TEMP B-TREE"),
        "{day}"
    );
    for (kind, indexes) in [
        (
            Kind::Checkpoint,
            &[
                "idx_threads_selected_checkpoint",
                "idx_runs_checkpoint",
                "idx_cut_digest",
            ][..],
        ),
        (Kind::Composition, &["idx_runs_composition"][..]),
        (Kind::DisplayPage, &["idx_display_digest"][..]),
        (
            Kind::McpApp,
            &["idx_mcp_apps_snapshot", "idx_mcp_apps_resource"][..],
        ),
    ] {
        let roots = details(&db, cas_root_sql(kind), ["digest"])?;
        for index in indexes {
            assert!(roots.contains(index), "missing {index}: {roots}");
        }
    }
    let computer = details(&db, cas_root_sql(Kind::Computer), ["digest"])?;
    assert!(computer.contains("computer_head"), "{computer}"); // singleton table
    let pins = details(&db, BLOB_PIN_ROOT, params!["pin", "cut"])?;
    for index in [
        "idx_threads_selected_pin",
        "idx_runs_latest_cut",
        "idx_cut_pin",
    ] {
        assert!(pins.contains(index), "missing {index}: {pins}");
    }
    let delete = details(
        &db,
        "DELETE FROM threads WHERE thread_id=?",
        ["thread_root"],
    )?;
    for index in [
        "sqlite_autoindex_attachments_1",
        "idx_inline_parent",
        "idx_drafts_thread",
        "idx_share_thread",
        "idx_retained_thread",
        "idx_envd_thread",
        "idx_inbox_thread",
        "idx_threads_parent",
        "idx_threads_coordinator",
        "idx_schedule_runs_thread",
    ] {
        assert!(delete.contains(index), "missing {index}: {delete}");
    }
    let delete = details(&db, "DELETE FROM runs WHERE run_id=?", ["run_old"])?;
    assert!(delete.contains("idx_schedule_runs_run"), "{delete}");
    let drafts = details(
        &db,
        "SELECT scope_key, thread_id, draft_id, unsent_since FROM composer_drafts
        WHERE unsent_since IS NOT NULL ORDER BY unsent_since DESC, scope_key",
        [],
    )?;
    assert!(
        drafts.contains("idx_drafts_unsent") && !drafts.contains("TEMP B-TREE"),
        "{drafts}"
    );
    let shares = details(
        &db,
        "SELECT share_id FROM share_grants WHERE scope=? AND target_id=? AND revoked_at IS NULL
        AND (expires_at IS NULL OR expires_at > ?) ORDER BY created_at DESC, share_id",
        params!["thread", "id", 0],
    )?;
    assert!(
        shares.contains("idx_share_active") && !shares.contains("TEMP B-TREE"),
        "{shares}"
    );
    let projects = details(
        &db,
        "SELECT thread_id FROM thread_configs WHERE project_id=?",
        ["id"],
    )?;
    assert!(projects.contains("idx_configs_project"), "{projects}");
    let child = details(
        &db,
        "DELETE FROM subagent_executions WHERE execution_id=?",
        ["execution"],
    )?;
    assert!(child.contains("idx_subagent_resumed_from"), "{child}");
    Ok(())
}

#[test]
fn run_owned_rows_cannot_name_a_different_thread() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    for id in ["owner", "other"] {
        db.execute("INSERT INTO threads(thread_id,lineage_id,kind,created_at,updated_at,activity_at,touched_at)
            VALUES(?1,?1,'root','now','now','now','now')", [id])?;
    }
    db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at)
        VALUES('run','owner','i',1,'d','running','now')", [])?;
    for insert in [
        "INSERT INTO display_runs(run_id,thread_id,run_ordinal,producer_incarnation,active_tail_json,continuation_json,updated_at)
         VALUES('run',?,1,'i','[]','[]','now')",
        "INSERT INTO pending_interactions(interaction_id,thread_id,run_id,scope_digest,metadata_json,expires_at)
         VALUES('p',?,'run','d','{}','now')",
        "INSERT INTO inbox_items(item_id,thread_id,run_id,kind,title,message,created_at)
         VALUES('inbox',?,'run','result','title','message','now')",
        "INSERT INTO effects(thread_id,operation,run_id,intent_digest) VALUES(?,'op','run','d')",
    ] {
        let error = db.execute(insert, ["other"]).unwrap_err();
        assert!(matches!(error, rusqlite::Error::SqliteFailure(e, _) if e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY), "{error}");
        db.execute(insert, ["owner"])?;
    }
    assert!(
        db.execute(
            "UPDATE threads SET auto_followup=2 WHERE thread_id='owner'",
            []
        )
        .is_err()
    );
    assert!(
        db.execute("UPDATE runs SET dispatched=2 WHERE run_id='run'", [])
            .is_err()
    );
    assert!(db.execute("INSERT INTO config_generations(generation_digest,accepted_at,is_current) VALUES(NULL,'now',1)", []).is_err());
    Ok(())
}

#[test]
fn run_lookup_and_recovery_use_point_queries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    let busy = details(&db, crate::retention::BUSY, ["thread_deep"])?;
    assert!(
        busy.contains("SEARCH h USING") && !busy.contains("SCAN h"),
        "{busy}"
    );
    let retire = details(
        &db,
        crate::checkpoint::RETIRE_SELECTED_HANDOFF,
        ["thread_deep"],
    )?;
    assert!(
        retire.contains("idx_runs_latest_cut") && retire.contains("SEARCH restart_handoffs"),
        "{retire}"
    );
    let settle = details(
        &db,
        crate::runs::SETTLE_HANDOFFS,
        ["run_deep", "thread_deep"],
    )?;
    assert!(
        settle.contains("idx_runs_latest_cut") && settle.contains("SEARCH restart_handoffs"),
        "{settle}"
    );
    let release = details(
        &db,
        &crate::thread_bus::release_claims_sql(true),
        ["run_deep"],
    )?;
    assert!(
        release.contains("idx_thread_mailbox_delivered_run") && !release.contains("TEMP B-TREE"),
        "{release}"
    );
    let current = details(
        &db,
        &crate::mcp::interactions::focus_sql(false),
        ["thread_deep"],
    )?;
    assert!(
        current.contains("active_segment") && !current.contains("TEMP B-TREE"),
        "{current}"
    );
    let exact = details(
        &db,
        &crate::mcp::interactions::focus_sql(true),
        ["thread_deep", "run_deep"],
    )?;
    assert!(
        exact.contains("run_id=?") && !exact.contains("TEMP B-TREE"),
        "{exact}"
    );
    Ok(())
}

#[test]
fn automation_hot_queries_use_the_baseline_indexes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    for (sql, index) in [
        (
            "SELECT schedule_id FROM schedules WHERE enabled=1 AND next_at IS NOT NULL AND next_at<=1 ORDER BY next_at",
            "idx_schedules_due",
        ),
        (
            "SELECT expires_at FROM schedules WHERE enabled=1 AND expires_at IS NOT NULL ORDER BY expires_at LIMIT 1",
            "idx_schedules_expires",
        ),
        (
            "SELECT occurrence_id FROM schedule_runs WHERE schedule_id='sch_a' AND ended_at IS NULL",
            "idx_schedule_runs_one_active",
        ),
        (
            "SELECT occurrence_id FROM schedule_runs WHERE schedule_id='sch_a' AND scheduled_at=1 AND trigger='timer'",
            "idx_schedule_runs_timer_slot",
        ),
        (
            "SELECT occurrence_id FROM schedule_runs WHERE schedule_id='sch_a' ORDER BY scheduled_at DESC,occurrence_id DESC LIMIT 20",
            "idx_schedule_runs_recent",
        ),
        (
            "SELECT occurrence_id FROM schedule_runs WHERE run_id='run_a' AND ended_at IS NULL",
            "idx_schedule_runs_run",
        ),
        (
            "SELECT thread_id FROM threads WHERE schedule_id='sch_a' ORDER BY touched_at DESC,thread_id DESC LIMIT 20",
            "idx_threads_schedule",
        ),
        (
            "SELECT thread_id FROM threads WHERE schedule_occurrence_id='occ_a'",
            "idx_threads_schedule_occ",
        ),
        (
            "DELETE FROM push_subscriptions WHERE updated_at<1",
            "idx_push_updated",
        ),
    ] {
        let plan = details(&db, sql, [])?;
        assert!(plan.contains(index), "{sql}: {plan}");
    }
    Ok(())
}

#[test]
fn prefreeze_recovery_and_retention_queries_seek_without_sorting() -> Result<()> {
    use crate::runs::pending;
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    for (sql, count, index) in [
        (
            pending::PROJECT_PARTS,
            3,
            "idx_thread_pending_prompt_execution",
        ),
        (
            pending::LOAD_PAYLOAD,
            1,
            "idx_thread_pending_prompt_execution",
        ),
        (
            pending::FREEZE_PARTS,
            4,
            "idx_thread_pending_prompt_execution",
        ),
        (
            pending::SELECT_ACP,
            3,
            "idx_thread_pending_prompt_execution",
        ),
        (pending::RECONCILE, 1, "idx_thread_pending_prompt_execution"),
        (
            crate::memory::SCOPE_HISTORY_SQL,
            3,
            "idx_memory_scope_history",
        ),
        (
            crate::schedules::PRUNE_SETTLED,
            2,
            "idx_schedule_runs_settled_created",
        ),
    ] {
        let binds = rusqlite::params_from_iter(std::iter::repeat_n(1, count));
        let plan = details(&db, sql, binds)?;
        assert!(
            plan.contains(index) && !plan.contains("SCAN") && !plan.contains("TEMP B-TREE"),
            "{sql}: {plan}"
        );
    }
    Ok(())
}

#[test]
fn owner_schedule_page_ranges_seek_the_order_index_without_sorting() -> Result<()> {
    use crate::schedules::{OWNER_PAGE_RANGES, owner_page_sql};
    let dir = tempfile::tempdir()?;
    let mut db = Connection::open(dir.path().join("state.db"))?;
    apply(&mut db)?;
    for range in OWNER_PAGE_RANGES {
        let sql = owner_page_sql(range);
        let plan = details(&db, &sql, rusqlite::params![true, 42, "sch_midpage", 5])?;
        assert!(
            plan.contains("SEARCH schedules USING INDEX idx_schedules_owner_order")
                && !plan.contains("SCAN")
                && !plan.contains("TEMP B-TREE"),
            "{sql}: {plan}"
        );
    }
    Ok(())
}
