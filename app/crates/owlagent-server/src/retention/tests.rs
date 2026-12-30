use super::*;

const OLD: &str = "2026-12-01T00:00:00Z";
const CUTOFF: &str = "2026-12-23T00:00:00Z";
const NOW: &str = "2026-12-30T00:00:00Z";

fn add(
    db: &Connection,
    id: &str,
    role: &str,
    coordinator: Option<&str>,
    parent: Option<&str>,
) -> Result<()> {
    let kind = if parent.is_some() {
        "async_child"
    } else {
        "root"
    };
    db.execute("INSERT INTO threads(thread_id,lineage_id,kind,role,coordinator_thread_id,parent_thread_id,
        auto_followup,created_at,updated_at,activity_at,touched_at) VALUES(?1,?1,?2,?3,?4,?5,?5 IS NULL,?6,?6,?6,?6)",
        params![id, kind, role, coordinator, parent, OLD])?;
    Ok(())
}

fn fixture(dir: &Path) -> Result<Connection> {
    let mut db = Connection::open(dir.join("state.db"))?;
    crate::migrations::apply(&mut db)?;
    add(&db, "coord", "coordinator", None, None)?;
    add(&db, "worker", "worker", Some("coord"), None)?;
    add(&db, "child", "ordinary", None, Some("worker"))?;
    add(&db, "grandchild", "ordinary", None, Some("child"))?;
    add(&db, "other", "ordinary", None, None)?;
    Ok(db)
}

use std::path::Path;

#[test]
fn family_protections_and_family_only_delete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = fixture(dir.path())?;
    let ids = family(&db, "coord")?;
    assert_eq!(ids, ["child", "coord", "grandchild", "worker"]);
    let policy = Policy {
        now: NOW.into(),
        archive: Some(CUTOFF.into()),
        delete: Some(CUTOFF.into()),
        detail: None,
    };
    assert_eq!(transition(&db, &ids, &policy)?, Some(Transition::Archive));
    for protect in [
        "UPDATE threads SET starred=1 WHERE thread_id='child'",
        "UPDATE threads SET pinned_at='2026-12-01T00:00:00Z' WHERE thread_id='worker'",
        "UPDATE threads SET restored_at='2026-12-30T00:00:00Z' WHERE thread_id='grandchild'",
        "INSERT INTO composer_drafts(scope_key,thread_id,draft_text,updated_at) VALUES('d','worker','draft','now')",
        "INSERT INTO inbox_items(item_id,thread_id,kind,title,message,created_at) VALUES('i','child','result','t','m','now')",
        "INSERT INTO thread_mailbox(message_id,to_thread_id,kind,body,created_at) VALUES('m','grandchild','task','prompt','now')",
        "INSERT INTO restart_handoffs VALUES('h','instance','ready','{\"thread_id\":\"worker\"}','now')",
        "INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at) VALUES('r','child','i',1,'d','running','now')",
        "INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at) VALUES('e','child','r','tool','admission_unknown','{}','now')",
        "INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at) VALUES('e','worker','r','mcp_task','admitted','{}','now')",
    ] {
        let probe = db.transaction()?;
        probe.execute(protect, [])?;
        assert_eq!(transition(&probe, &ids, &policy)?, None, "{protect}");
    }
    let probe = db.transaction()?;
    probe.execute("INSERT INTO effects(thread_id,operation,run_id,intent_digest) VALUES('worker','old-op','old-run','old-intent')", [])?;
    assert!(busy(&probe, "worker")?);
    assert!(!active(&probe, "worker")?);
    drop(probe);
    db.execute(
        "UPDATE threads SET archived=1,archived_at=? WHERE thread_id!='other'",
        [OLD],
    )?;
    db.execute(
        "UPDATE threads SET archived_at=? WHERE thread_id='worker'",
        [NOW],
    )?;
    assert_eq!(transition(&db, &ids, &policy)?, None);
    db.execute(
        "UPDATE threads SET archived_at=? WHERE thread_id='worker'",
        [OLD],
    )?;
    assert_eq!(transition(&db, &ids, &policy)?, Some(Transition::Delete));
    let tx = db.transaction()?;
    delete_rows(&tx, &ids)?;
    tx.commit()?;
    assert_eq!(family(&db, "coord")?, [] as [String; 0]);
    assert_eq!(family(&db, "other")?, ["other"]);
    assert_eq!(
        db.query_row("SELECT count(*) FROM thread_cleanup", [], |row| row
            .get::<_, usize>(0))?,
        4
    );
    assert!(!db.prepare("PRAGMA foreign_key_check")?.exists([])?);
    Ok(())
}

#[test]
fn detail_expiration_preserves_rows_and_admission_key() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = fixture(dir.path())?;
    db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,latest_cut_id,
        latest_checkpoint_digest,latest_boundary_kind,status,started_at,ended_at,input_json)
        VALUES('child-run','child','i',1,'composition','cut','checkpoint','Terminal','completed',?1,?1,'heavy')", [OLD])?;
    db.execute("INSERT INTO subagent_executions(execution_id,parent_thread_id,parent_lineage_id,parent_run_id,call_key_json,
        operation,operands_json,generation,limits_json,child_thread_id,admitted_run_id,child_run_id,agent_id,answer_excerpt,created_at)
        VALUES('receipt','worker','worker','parent-run','{}','delegate','{}','gen','{}','child','child-run','child-run','default','answer',?)", [OLD])?;
    db.execute("UPDATE threads SET selected_cut_id='cut', selected_checkpoint_digest='checkpoint',selected_state_pin_id='actual' WHERE thread_id='child'", [])?;
    let ids = family(&db, "child")?;
    let up = ancestors(&db, "child")?;
    assert_eq!(up, ["worker"]);
    db.execute("UPDATE runs SET ended_at=? WHERE run_id='child-run'", [NOW])?;
    assert!(!safe_detail(&db, &ids, &up, CUTOFF)?);
    db.execute("UPDATE runs SET ended_at=? WHERE run_id='child-run'", [OLD])?;
    db.execute("INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at) VALUES('e','worker','r','tool','settled','{}',?)", [OLD])?;
    assert!(safe_detail(&db, &ids, &up, CUTOFF)?);
    let tx = db.transaction()?;
    trim_detail(&tx, &ids, NOW)?;
    tx.commit()?;
    assert!(db.query_row("SELECT EXISTS(SELECT 1 FROM subagent_executions e JOIN runs r ON r.run_id=e.child_run_id
        JOIN threads t ON t.thread_id=e.child_thread_id WHERE e.detail_expired_at=?1 AND e.answer_excerpt='answer'
        AND e.call_key_json='{}' AND r.input_json IS NULL AND r.latest_checkpoint_digest IS NULL AND t.selected_cut_id IS NULL)", [NOW], |r| r.get::<_, bool>(0))?);
    assert_eq!(
        db.query_row("SELECT pin_id FROM blob_pin_retirements", [], |row| row
            .get::<_, String>(
            0
        ))?,
        "actual"
    );
    Ok(())
}
