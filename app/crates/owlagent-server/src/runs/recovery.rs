//! Reconcile interrupted Run slots and steering on startup.
use super::admission::Offer;
use super::admission::spawn;
use crate::cas::{Cas, Kind};
use crate::checkpoint;
use crate::drafts;
use crate::http::Shared;
use crate::now;
use crate::thread_bus;
use anyhow::Result;
use owlagent::harness::checkpoint::Frontier;
use owlagent::harness::{run::RunDisposition, tools::DeferredRequestKind};
use rusqlite::params;
use serde_json::json;

fn recover_steering(tx: &rusqlite::Transaction<'_>, cas: &Cas) -> Result<()> {
    let mut q = tx.prepare(
        "SELECT s.run_id,s.submission_id,s.draft_id,r.thread_id,r.latest_checkpoint_digest,s.clear_v1
         FROM steering_submissions s JOIN runs r USING(run_id)
         WHERE s.state='pending' AND r.latest_checkpoint_digest IS NOT NULL",
    )?;
    let mut rows = q.query([])?;
    while let Some(row) = rows.next()? {
        let id: String = row.get(3)?;
        let submission: String = row.get(1)?;
        let cut = checkpoint::load(cas.lease(Kind::Checkpoint, row.get(4)?)?)?;
        if let Some(record) = cut
            .state()
            .admissions
            .iter()
            .flatten()
            .find(|a| a.receipt.submission_id.as_str() == submission)
        {
            tx.execute(
                "UPDATE steering_submissions
                 SET state='accepted', receipt_json=?,draft_id=NULL,clear_v1=NULL
                 WHERE run_id=? AND submission_id=?",
                params![
                    serde_json::to_string(&record.receipt)?,
                    row.get::<_, String>(0)?,
                    submission
                ],
            )?;
            if let Some(message) = submission.strip_prefix("mailbox:") {
                thread_bus::delivered(tx, &id, &row.get::<_, String>(0)?, message, &now()?)?;
            }
            let draft_id: Option<String> = row.get(2)?;
            let clear: Option<Vec<u8>> = row.get(5)?;
            if let Some((draft_id, clear)) = draft_id.zip(clear) {
                drafts::consume_steering(tx, &id, &draft_id, &clear)?;
            }
        }
    }
    Ok(())
}

/// Recover only the selected, armed writer. A crash between reservation and
/// claim restores the original approval; no competing feedback is synthesized.
#[expect(
    clippy::too_many_lines,
    reason = "reconcile the recovery fences in one startup transaction"
)]
pub async fn recover(app: &Shared) -> Result<()> {
    let cas = app.db.cas.clone();
    let soft_limit = i64::from(
        app.config
            .borrow()
            .resolved
            .root
            .tools
            .interaction_timeout_seconds
            .get(),
    );
    let (batches, expiry) = app.db.write(move |tx| {
        recover_steering(tx, &cas)?;
        tx.execute("UPDATE steering_submissions SET state='unconfirmed', draft_id=NULL, clear_v1=NULL WHERE state='pending'", [])?;
        tx.execute("UPDATE generation_admissions SET state='uncertain' WHERE state IN ('admitted','held')", [])?;
        tx.execute("DELETE FROM pending_interactions", [])?;
        tx.execute("UPDATE envd_sessions SET status='detached' WHERE status='active'", [])?;
        let failed_at = now()?;
        let compacted = tx.prepare(&format!("UPDATE runs SET status='completed', ended_at=?,
            pending_approvals_json=NULL, safe_failure_json=NULL WHERE ended_at IS NULL AND {}
            RETURNING thread_id", super::context::COMMITTED_COMPACT))?
            .query_map([&failed_at], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for id in compacted {
            crate::drafts::clear_prediction(tx, format!("thread:{id}"))?;
        }
        crate::goal::restore_goal_boundaries(tx)?;
        tx.execute(
            "UPDATE runs SET status='failed', ended_at=?, pending_approvals_json=NULL,
             safe_failure_json=json_object('code','daemon_restarted'),approval_soft_deadline=NULL,approval_hard_deadline=NULL,
             goal_json=CASE WHEN goal_json IS NOT NULL THEN json_set(goal_json,'$.status','waiting','$.needs_restore_audit',json('true')) END
             WHERE ended_at IS NULL AND (status IN ('running', 'preparing') OR
                (status='waiting_approval' AND latest_cut_id IS NULL))",
            [&failed_at],
        )?;
        tx.execute(
            "UPDATE runs SET ended_at=NULL WHERE status='waiting_approval'
             AND latest_cut_id=(SELECT selected_cut_id FROM threads WHERE thread_id=runs.thread_id)",
            [],
        )?;
        // A prompt-owned Goal cannot restart autonomously after losing its socket.
        tx.execute("UPDATE restart_handoffs SET state='consumed' WHERE state<>'consumed'
            AND run_id IN (SELECT run_id FROM runs WHERE json_extract(goal_json,'$.prompt_run_id') IS NOT NULL)", [])?;
        tx.execute("UPDATE runs SET goal_json=json_remove(
            json_set(goal_json,'$.status','unverified_stop','$.needs_restore_audit',json('false')), '$.prompt_run_id')
            WHERE json_extract(goal_json,'$.prompt_run_id') IS NOT NULL AND json_extract(goal_json,'$.status') IN ('running','waiting')", [])?;
        recover_waiting(tx, &cas, soft_limit)?;
        tx.execute("UPDATE subagent_executions AS e SET child_run_id=r.run_id FROM runs AS r
            WHERE r.parent_execution_id=e.execution_id AND r.thread_id=e.child_thread_id
            AND r.status='waiting_approval' AND r.ended_at IS NULL", [])?;
        thread_bus::release_before_dispatch(tx, None)?;
        tx.execute("UPDATE restart_handoffs SET state='ready' WHERE state='watching'", [])?;
        let interrupted = tx.prepare("SELECT r.thread_id,r.run_id FROM runs r JOIN threads t USING(thread_id)
            WHERE t.role='worker' AND r.status='failed' AND r.ended_at=? AND r.safe_failure_json=json_object('code','daemon_restarted')
            AND NOT EXISTS (SELECT 1 FROM restart_handoffs h JOIN runs source ON source.run_id=h.run_id
                WHERE h.state='ready' AND source.thread_id=r.thread_id AND source.status='failed'
                AND source.latest_cut_id=t.selected_cut_id)")?
            .query_map([&failed_at], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (id, run) in interrupted {
            thread_bus::worker_settled(tx, &id, &run, "failed", &failed_at)?;
        }
        let mut q = tx.prepare(
            "SELECT r.thread_id, r.run_id FROM restart_handoffs h
             JOIN runs r ON r.run_id=h.run_id JOIN threads t USING(thread_id)
             WHERE h.state='ready' AND r.latest_cut_id=t.selected_cut_id AND r.status='failed'",
        )?;
        let rows = q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let batches = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        let expiry = tx.prepare("SELECT thread_id,run_id,approval_soft_deadline FROM runs
            WHERE status='waiting_approval' AND ended_at IS NULL AND approval_soft_deadline IS NOT NULL")?
            .query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok((batches, expiry))
    }).await?;
    for (id, run, deadline) in expiry {
        super::control::expire_approval(app, id, run, deadline);
    }
    for (id, batch) in batches {
        // An absent Device or incompatible configuration leaves the batch ready.
        if spawn(
            app.clone(),
            id.clone(),
            Offer {
                recovery: Some(batch.clone()),
                ..Offer::default()
            },
        )
        .await
        .is_err()
        {
            let worker = id.clone();
            app.db
                .write(move |tx| {
                    thread_bus::worker_settled(tx, &worker, &batch, "failed", &now()?)?;
                    Ok(())
                })
                .await?;
            app.hub.invalidate("recovery_blocked", &id);
        }
    }
    Ok(())
}

// A pending-batch publication or suspended terminal cut can precede its detached RunResult. Persist only public
// identifiers here, never the private proposed tool operands.
fn recover_waiting(tx: &rusqlite::Transaction<'_>, cas: &Cas, soft_limit: i64) -> Result<()> {
    let mut waiting = tx.prepare(
        "SELECT r.run_id, r.latest_checkpoint_digest FROM runs r JOIN threads t USING(thread_id)
         WHERE r.latest_cut_id=t.selected_cut_id AND r.status='failed'
         AND r.latest_boundary_kind IN ('Waiting','Terminal')",
    )?;
    let rows = waiting.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    for row in rows {
        let (run, digest) = row?;
        let cut = checkpoint::load(cas.lease(Kind::Checkpoint, digest)?)?;
        let state = cut.state();
        if matches!(
            state.frontier,
            Frontier::Waiting
                | Frontier::Terminal {
                    disposition: RunDisposition::Suspended,
                    ..
                }
        ) && let Some(d) = &state.deferred
            && d.accepted.is_none()
        {
            let hard = d
                .targets
                .iter()
                .map(|t| t.request.expires_at.unix_timestamp())
                .min();
            let soft = hard.map(|hard| {
                hard.min(time::OffsetDateTime::now_utc().unix_timestamp() + soft_limit)
            });
            let public = d
                .targets
                .iter()
                .map(|t| {
                    let request = &t.request;
                    let mut item = json!({"request_id":request.request_id,"target":request.target,"override_allowed":false,"expires_at":request.expires_at});
                    if request.target == crate::executions::BLOCKING_QUESTION
                        && let DeferredRequestKind::ExternalResult(question) = &request.kind
                    {
                        item["kind"] = json!("external_result");
                        item["question"] = crate::executions::question_descriptor(&question.arguments);
                    }
                    item
                })
                .collect::<Vec<_>>();
            tx.execute(
                "UPDATE runs SET ended_at=NULL, status='waiting_approval', approval_revision=1,
                 pending_approvals_json=?, safe_failure_json=NULL,
                 approval_soft_deadline=coalesce(approval_soft_deadline,?),
                 approval_hard_deadline=coalesce(approval_hard_deadline,?) WHERE run_id=?",
                params![serde_json::to_string(&public)?, soft, hard, run],
            )?;
        }
    }
    Ok(())
}
