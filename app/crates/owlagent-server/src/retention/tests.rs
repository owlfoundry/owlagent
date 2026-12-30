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
        "INSERT INTO composer_drafts(scope_key,thread_id,draft_id,content_v1,options_v1,unsent_since,updated_at) VALUES('thread:worker','worker','draft',X'0000',X'0000','now','now')",
        "INSERT INTO inbox_items(item_id,thread_id,kind,title,message,created_at) VALUES('i','child','result','t','m','now')",
        "INSERT INTO thread_mailbox(message_id,to_thread_id,kind,body,created_at) VALUES('m','grandchild','task','prompt','now')",
        "INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at) VALUES('r','child','i',1,'d','running','now')",
        "INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at) VALUES('e','child','r','tool','admission_unknown','{}','now')",
        "INSERT INTO retained_executions(execution_id,thread_id,origin_run_id,kind,status,target_json,updated_at) VALUES('e','worker','r','mcp_task','admitted','{}','now')",
    ] {
        let probe = db.transaction()?;
        probe.execute(protect, [])?;
        assert_eq!(transition(&probe, &ids, &policy)?, None, "{protect}");
    }
    let probe = db.transaction()?;
    probe.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at,latest_cut_id)
        VALUES('old-run','worker','i',1,'d','failed','now','now','cut')", [])?;
    probe.execute(
        "UPDATE threads SET selected_cut_id='cut' WHERE thread_id='worker'",
        [],
    )?;
    probe.execute(
        "INSERT INTO restart_handoffs VALUES('old-run','instance','ready','now')",
        [],
    )?;
    assert!(busy(&probe, "worker")?);
    crate::checkpoint::retire_selected_handoff(&probe, "child")?;
    assert_eq!(transition(&probe, &ids, &policy)?, None);
    crate::checkpoint::retire_selected_handoff(&probe, "worker")?;
    probe.execute(
        "UPDATE threads SET selected_cut_id=NULL WHERE thread_id='worker'",
        [],
    )?;
    assert_eq!(
        transition(&probe, &ids, &policy)?,
        Some(Transition::Archive)
    );
    probe.execute("INSERT INTO steering_submissions(run_id,submission_id,request_digest) VALUES('old-run','offer','d')", [])?;
    assert!(busy(&probe, "worker")?);
    probe.execute("UPDATE steering_submissions SET state='rejected',receipt_json=json_object('accepted',json('false'))", [])?;
    assert_eq!(
        transition(&probe, &ids, &policy)?,
        Some(Transition::Archive)
    );
    probe.execute("INSERT INTO effects(thread_id,operation,run_id,intent_digest) VALUES('worker','old-op','old-run','old-intent')", [])?;
    assert!(busy(&probe, "worker")?);
    assert!(!active(&probe, "worker")?);
    probe.execute("DELETE FROM effects", [])?;
    probe.commit()?;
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
    assert!(!db.prepare("SELECT 1 FROM restart_handoffs")?.exists([])?);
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
    use crate::subagents::{operands_digest, replay_admission};
    use owlagent::{
        Content, RunInput,
        core::{CallKey, LineageId, ResponseId, RunId, ThreadId},
        harness::subagents::{
            AdmissionOperation, AdmissionOutcome, AppliedContext, ParentCall, SelectedInput,
            SubagentPlan,
        },
    };
    use serde_json::json;

    let dir = tempfile::tempdir()?;
    let mut db = fixture(dir.path())?;
    let task = "t".repeat(16 * 1024);
    let context = AppliedContext::SelectedInputs {
        task,
        inputs: vec![SelectedInput {
            input: RunInput::keyed("owner", "input", vec![]).key,
            annotations: std::collections::BTreeMap::new(),
            content: vec![Content::Text("extra context ".repeat(512))],
        }],
    };
    let parent = ParentCall {
        lineage: LineageId::new("worker"),
        thread: ThreadId::new("worker"),
        run: RunId::new("parent-run"),
        principal: "owner".into(),
        call: CallKey {
            response_id: ResponseId::new("response"),
            ordinal: 0,
        },
    };
    let mut plan = SubagentPlan {
        name: "default".into(),
        definition: serde_json::from_value(
            json!({"id":"default","compatibility":{"definition":"d","output":"o"}}),
        )?,
        context,
        authority: "owner".into(),
        limits: serde_json::from_value(json!({}))?,
        parent: parent.clone(),
    };
    let payload = serde_json::to_string(&plan.context)?;
    assert!(payload.len() > 16 * 1024);
    let digest = operands_digest(&plan, None, Some("gen"))?;
    let key = parent.key(AdmissionOperation::Delegate);
    db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,status,started_at,ended_at)
        VALUES('parent-run','worker','i',1,'composition','completed',?1,?1)", [OLD])?;
    db.execute("INSERT INTO runs(run_id,thread_id,instance_id,writer_epoch,composition_digest,latest_cut_id,
        latest_checkpoint_digest,latest_boundary_kind,status,started_at,ended_at,input_json)
        VALUES('child-run','child','i',1,'composition','cut','checkpoint','Terminal','completed',?1,?1,?2)", params![OLD, payload])?;
    db.execute("INSERT INTO subagent_executions(execution_id,parent_thread_id,parent_lineage_id,parent_run_id,call_key_json,
        operation,operands_digest,generation,limits_json,child_thread_id,admitted_run_id,child_run_id,agent_id,answer_excerpt,created_at)
        VALUES('receipt','worker','worker','parent-run',?1,'delegate',?2,'gen','{}','child','child-run','child-run','default','answer',?3)",
        params![serde_json::to_string(&key.call)?,digest,OLD])?;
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
        AND length(e.operands_digest)=64 AND r.input_json IS NULL AND r.latest_checkpoint_digest IS NULL AND t.selected_cut_id IS NULL)", [NOW], |r| r.get::<_, bool>(0))?);
    plan.limits.wall_time = Some(Duration::from_secs(1));
    plan.parent.run = RunId::new("later-segment");
    let unchanged = operands_digest(&plan, None, Some("gen"))?;
    assert_eq!(unchanged, digest);
    assert!(
        matches!(replay_admission(&db, &plan.parent, &key, &unchanged)?,
        Some(AdmissionOutcome::Accepted(receipt)) if receipt.execution.as_str() == "receipt")
    );
    plan.context = AppliedContext::Task {
        task: "different".into(),
    };
    let modified = operands_digest(&plan, None, Some("gen"))?;
    assert!(matches!(
        replay_admission(&db, &plan.parent, &key, &modified)?,
        Some(AdmissionOutcome::Conflict)
    ));
    assert_eq!(
        db.query_row("SELECT pin_id FROM blob_pin_retirements", [], |row| row
            .get::<_, String>(
            0
        ))?,
        "actual"
    );
    Ok(())
}

#[tokio::test]
async fn delayed_duplicate_cleanup_preserves_recreated_thread_attachment() {
    use crate::tests::{Server, data};
    use serde_json::json;

    let dir = tempfile::tempdir().unwrap();
    let (server, app) = Server::inspected(dir.path()).await;
    let id = "thread_11111111111111111111111111111111";
    data(server.post("threads", &json!({"thread_id": id}))).await;
    let delayed = app
        .db
        .write(move |tx| {
            delete_rows(tx, &[id.to_owned()])?;
            Ok(tx.query_row(
                "SELECT thread_id FROM thread_cleanup WHERE thread_id=?",
                [id],
                |r| r.get::<_, String>(0),
            )?)
        })
        .await
        .unwrap();
    // The sweep already observed the tombstone, but explicit cleanup wins the race.
    cleanup(&app, id.to_owned()).await.unwrap();
    data(server.post("threads", &json!({"thread_id": id}))).await;
    let route = format!("threads/{id}/attachments");
    let uploaded = data(server.post(&route, &json!(null)).body("new incarnation")).await;
    cleanup(&app, delayed).await.unwrap();
    let bytes = server
        .get(&format!(
            "{route}/{}",
            uploaded["attachment_id"].as_str().unwrap()
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes, "new incarnation");
    drop(app);
    server.stop().await;
}
