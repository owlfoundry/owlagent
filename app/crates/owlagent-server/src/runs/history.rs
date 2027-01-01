//! Authored turn anchors and the selected display path are separate from Run evidence.
use super::request::AuthoredInput;
use crate::{
    checkpoint,
    http::{ApiError, ApiResult, Shared, fail, require},
    threads,
};
use anyhow::{Context as _, Result};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode as Code,
};
use owlagent::harness::checkpoint::{CheckpointCandidate, Frontier};
use owlagent_protocol::{AgentRuntime, BranchPoint, BranchPoints, HeadFence, Thread, ThreadRole};
use rusqlite::{Connection, OptionalExtension, params};

pub(crate) fn historical_acp() -> ApiError {
    ApiError(Code::GONE, Some("acp_historical_fork_unsupported"))
}

const POINTS: &str = "SELECT r.run_id,r.input_json,r.predecessor_cut_id,s.ordinal,
    (SELECT c.cut_id FROM turn_cuts c WHERE c.thread_id=r.thread_id AND c.turn_key=r.turn_key
        AND c.active=1 AND c.kind='terminal' ORDER BY c.ordinal DESC LIMIT 1),
    EXISTS(SELECT 1 FROM runs part JOIN thread_mailbox m ON m.delivered_run_id=part.run_id
            WHERE part.thread_id=r.thread_id AND part.turn_key=r.turn_key),
    r.purpose='fork_projection',
    EXISTS(SELECT 1 FROM runs part JOIN steering_submissions x ON x.run_id=part.run_id
            WHERE part.thread_id=r.thread_id AND part.turn_key=r.turn_key AND x.state!='rejected')
    FROM turn_display s JOIN runs r ON r.run_id=s.run_id
    WHERE s.thread_id=?1 AND s.active=1 AND s.history_revision=?2 AND (r.run_id=r.turn_key OR r.purpose='fork_projection') AND r.input_json IS NOT NULL";

fn point(
    db: &Connection,
    thread: &Thread,
    row: &rusqlite::Row,
    busy: bool,
) -> Result<(BranchPoint, u64)> {
    let input: AuthoredInput = serde_json::from_str(&row.get::<_, String>(1)?)?;
    let parent: Option<String> = row.get(2)?;
    let owner = thread.role == ThreadRole::Ordinary && !thread.archived;
    let acp = thread.config.agent_runtime == AgentRuntime::Acp;
    let settled = row.get::<_, Option<String>>(4)?;
    let mailbox: bool = row.get(5)?;
    let inherited: bool = row.get(6)?;
    let steering: bool = row.get(7)?;
    let has_parent = parent
        .as_ref()
        .is_none_or(|cut| selected_cut(db, &thread.thread_id, cut).is_ok_and(|cut| cut.is_some()));
    let editable = !inherited
        && !acp
        && owner
        && !input.connection_bound
        && !mailbox
        && !steering
        && !busy
        && has_parent;
    let forkable = !acp && owner && settled.is_some();
    let reason = if inherited {
        Some("inherited_display_only")
    } else if acp {
        Some("acp_historical_fork_unsupported")
    } else if !owner {
        Some("independent_active_thread_required")
    } else if input.connection_bound {
        Some("connection_bound")
    } else if mailbox {
        Some("mailbox_input")
    } else if steering {
        Some("steered_turn")
    } else if busy {
        Some("thread_busy_or_unresolved")
    } else if !has_parent {
        Some("historical_parent_unavailable")
    } else if !forkable {
        Some("terminal_cut_unavailable")
    } else {
        None
    };
    let run: String = row.get(0)?;
    Ok((
        BranchPoint {
            turn_key: run.clone(),
            input_run_id: run,
            parent_cut_id: parent,
            from_cut_id: settled,
            editable,
            forkable,
            reason: reason.map(str::to_owned),
            authored_parts: input.parts,
        },
        row.get(3)?,
    ))
}

pub(super) async fn branch_points(
    State(app): State<Shared>,
    Path(id): Path<String>,
) -> ApiResult<Json<BranchPoints>> {
    let result = app
        .db
        .read(move |db| {
            threads::require_root(db, &id)?;
            let thread = threads::find(db, &id)?;
            let busy = crate::retention::busy(db, &id)?;
            let mut q = db.prepare(&format!("{POINTS} ORDER BY s.ordinal DESC LIMIT 200"))?;
            let mut rows = q.query(params![id, thread.history_revision])?;
            let mut points = vec![];
            while let Some(row) = rows.next()? {
                points.push(point(db, &thread, row, busy)?.0);
            }
            Ok(BranchPoints {
                head: HeadFence {
                    expected_cut_id: thread.selected_cut_id,
                    writer_epoch: thread.writer_epoch,
                    history_revision: Some(thread.history_revision),
                },
                points,
            })
        })
        .await?;
    Ok(Json(result))
}

#[derive(Clone)]
pub(super) struct Rewind {
    pub(super) head: HeadFence,
    pub(super) turn_key: String,
    pub(super) expected_active_run_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SavedCut {
    pub(crate) digest: String,
    pub(crate) pin: String,
    pub(crate) lineage: String,
    pub(crate) ordinal: u64,
    pub(crate) display_through: u64,
}

pub(crate) fn selected_cut(db: &Connection, thread: &str, cut: &str) -> Result<Option<SavedCut>> {
    Ok(db
        .query_row(
            "SELECT digest,pin_id,lineage_id,ordinal,display_through FROM turn_cuts
        WHERE thread_id=? AND cut_id=? AND active=1 AND digest IS NOT NULL AND pin_id IS NOT NULL",
            params![thread, cut],
            |r| {
                Ok(SavedCut {
                    digest: r.get(0)?,
                    pin: r.get(1)?,
                    lineage: r.get(2)?,
                    ordinal: r.get(3)?,
                    display_through: r.get(4)?,
                })
            },
        )
        .optional()?)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct EditTarget {
    pub(super) parent_id: Option<String>,
    pub(super) parent: Option<SavedCut>,
    display_before: u64,
}

pub(super) fn edit_target(db: &Connection, thread: &Thread, edit: &Rewind) -> Result<EditTarget> {
    if thread.config.agent_runtime == AgentRuntime::Acp {
        return Err(historical_acp().into());
    }
    require(
        thread.writer_epoch == edit.head.writer_epoch
            && Some(thread.history_revision) == edit.head.history_revision
            && thread.selected_cut_id == edit.head.expected_cut_id
            && edit.expected_active_run_id.is_none(),
        Code::CONFLICT,
    )?;
    threads::idle_tree(db, &thread.thread_id)?;
    require(
        !crate::retention::busy(db, &thread.thread_id)?,
        Code::CONFLICT,
    )?;
    let mut q = db.prepare(&format!("{POINTS} AND r.turn_key=?3"))?;
    let mut rows = q.query(params![
        thread.thread_id,
        thread.history_revision,
        edit.turn_key
    ])?;
    let row = rows.next()?.ok_or_else(|| fail(Code::CONFLICT))?;
    let (point, ordinal) = point(db, thread, row, false)?;
    require(point.editable, Code::CONFLICT)?;
    let parent = point
        .parent_cut_id
        .as_ref()
        .map(|id| {
            selected_cut(db, &thread.thread_id, id)
                .and_then(|cut| cut.context("missing active parent"))
        })
        .transpose()?;
    Ok(EditTarget {
        parent_id: point.parent_cut_id,
        parent,
        display_before: ordinal - 1,
    })
}

pub(super) fn apply_edit(
    tx: &Connection,
    thread: &Thread,
    edit: &Rewind,
    sampled: &EditTarget,
    lineage: &str,
    parent_cut: Option<&CheckpointCandidate>,
) -> Result<()> {
    let actual = edit_target(tx, thread, edit)?;
    require(actual == *sampled, Code::CONFLICT)?;
    let (input, limit) = parent_cut.map_or_default(checkpoint::context);
    let id = &thread.thread_id;
    let pin = actual.parent.as_ref().map(|p| p.pin.as_str());
    let digest = actual.parent.as_ref().map(|p| p.digest.as_str());
    let ordinal = actual.parent.as_ref().map(|p| p.ordinal);
    crate::retention::retire_pin(tx, id, pin)?;
    super::pending::clear(tx, &thread.thread_id)?;
    tx.execute(
        "INSERT OR IGNORE INTO blob_pin_retirements(pin_id) SELECT pin_id FROM turn_cuts
        WHERE thread_id=?1 AND (?2 IS NULL OR ordinal>?2) AND pin_id IS NOT NULL",
        params![id, ordinal],
    )?;
    tx.execute(
        "UPDATE turn_cuts SET active=0 WHERE thread_id=?1 AND (?2 IS NULL OR ordinal>?2)",
        params![id, ordinal],
    )?;
    tx.execute(
        "UPDATE turn_display SET active=0 WHERE thread_id=? AND ordinal>?",
        params![id, actual.display_before],
    )?;
    tx.execute(
        "UPDATE turn_display SET history_revision=history_revision+1
        WHERE thread_id=? AND history_revision=? AND active=1",
        params![id, thread.history_revision],
    )?;
    tx.execute(
        "UPDATE threads SET first_human_completed=0,
        title=CASE WHEN title_source='auto' THEN NULL ELSE title END
        WHERE thread_id=?1 AND NOT EXISTS(SELECT 1 FROM turn_display d JOIN runs r USING(run_id)
            WHERE d.thread_id=?1 AND d.active=1 AND r.input_json IS NOT NULL)",
        [id],
    )?;
    tx.execute("DELETE FROM acp_sessions WHERE thread_id=?", [id])?;
    tx.execute("UPDATE threads SET selected_cut_id=?1,selected_checkpoint_digest=?2,selected_state_pin_id=?3,
        lineage_id=?4,base_revision=CASE WHEN ?1 IS NULL THEN 0 ELSE base_revision+1 END,history_revision=history_revision+1,
        last_primary_input_tokens=?5,context_limit=?6,last_completed_run_id=NULL,
        latest_reply_excerpt=NULL,reply_kind='none',latest_input_excerpt=NULL,
        first_input_excerpt=(SELECT r.input_excerpt FROM turn_display d JOIN runs r USING(run_id)
            WHERE d.thread_id=?7 AND d.active=1 AND d.history_revision=threads.history_revision+1
            AND r.input_excerpt IS NOT NULL ORDER BY d.ordinal LIMIT 1),
        read_state_version=read_state_version+unread,unread=0
        WHERE thread_id=?7", params![actual.parent_id,digest,pin,lineage,input,limit,id])?;
    crate::thread_bus::discard_stale_mail(tx, id)?;
    Ok(())
}

pub(crate) fn retain_terminal(
    tx: &Connection,
    cut: &CheckpointCandidate,
    digest: &str,
    pin: &str,
) -> Result<()> {
    use owlagent::harness::{run::RunDisposition, tools::ExecutionOwner};
    if !matches!(&cut.state().frontier, Frontier::Terminal { disposition: RunDisposition::Completed, cleanup } if cleanup.is_empty())
        || cut.state().deferred.is_some()
        || cut.state().history_evidence.is_some()
        || cut.state().unresolved_primary.is_some()
        || cut
            .state()
            .execution
            .entries
            .iter()
            .any(|entry| entry.owner != ExecutionOwner::Settled)
    {
        return Ok(());
    }
    tx.execute("INSERT INTO turn_cuts(thread_id,cut_id,run_id,ordinal,predecessor_id,digest,pin_id,
        lineage_id,history_revision,turn_key,display_through,kind)
        SELECT t.thread_id,?1,r.run_id,r.writer_epoch,r.predecessor_cut_id,?2,?3,
        t.lineage_id,t.history_revision,r.turn_key,
        (SELECT coalesce(max(ordinal),0) FROM turn_display WHERE thread_id=t.thread_id AND active=1),
        CASE WHEN r.purpose='manual_compact' THEN 'compact' ELSE 'terminal' END
        FROM runs r JOIN threads t USING(thread_id) WHERE r.run_id=?4 AND t.kind='root'",
        params![cut.cut_id().as_str(),digest,pin,cut.run_id().as_str()])?;
    Ok(())
}
