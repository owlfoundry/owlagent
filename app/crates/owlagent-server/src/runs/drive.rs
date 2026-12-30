//! Drain observations and settle the admitted Run.
use crate::display::Projection;
use crate::goal;
use crate::http::Shared;
use crate::now;
use crate::subagents;
use crate::thread_bus;
use crate::thread_bus::ThreadBus;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use futures_util::StreamExt;
use owlagent::RunEvent;
use owlagent::RunResult;
use owlagent::RunResultView;
use owlagent::RunStream;
use rusqlite::{OptionalExtension, params};
use serde_json::Value;
use serde_json::json;

pub(super) async fn announce(app: &Shared, id: &str) {
    let id = id.to_owned();
    let hub = app.hub.clone();
    // Serialize the new focus state with retained interactions published by other Runs.
    let _ = app
        .db
        .publish(
            move |db| {
                let frame = crate::mcp::interactions::focus(db, &id, None)?;
                Ok((id, frame))
            },
            move |(id, frame)| {
                hub.invalidate("run", id);
                if let Some(frame) = frame {
                    hub.focus(id, frame.clone());
                }
            },
        )
        .await;
}

pub(super) async fn drive(
    app: &Shared,
    mut stream: RunStream<String>,
    projection: Projection,
) -> Result<RunResult<String>> {
    let mut result = None;
    let mut projecting = Some(projection);
    loop {
        let deadline = projecting.as_ref().and_then(Projection::deadline);
        let event = tokio::select! {
            biased;
            () = crate::display::due(deadline) => {
                if let Some(projection) = &mut projecting && projection.flush(app).await.is_err() {
                    projection.reset(app);
                    projecting = None;
                }
                continue;
            }
            event = stream.next() => event,
        };
        let Some(mut event) = event else { break };
        if let Some(projection) = &mut projecting
            && projection.observe(app, &mut event).await.is_err()
        {
            // Display storage is downstream: keep polling the only execution owner.
            projection.reset(app);
            projecting = None;
        }
        if let RunEvent::Result(done) = event {
            result = Some(done.result);
        }
    }
    if let Some(mut projection) = projecting
        && projection.finish(app).await.is_err()
    {
        projection.reset(app);
    }
    result.context("truncated run")
}
pub(super) async fn finish(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    outcome: Result<RunResult<String>>,
) {
    let mut approvals = json!([]);
    let mut usage = None;
    let mut reply = None;
    let mut marker = None;
    let mut error = None;
    let status = if let Ok(result) = outcome {
        usage = Some(
            json!({"requests":result.usage.requests,"tokens":result.usage.tokens}).to_string(),
        );
        match result.view() {
            RunResultView::Completed(text) => {
                marker = text.and_then(|reply| goal::Marker::parse(reply));
                reply = text.map(|v| v.chars().take(8_192).collect::<String>());
                "completed"
            }
            RunResultView::Deferred(d) => {
                approvals = json!(d.requests);
                "waiting_approval"
            }
            RunResultView::ProviderSuspended => "provider_suspended",
            RunResultView::Cancelled => "cancelled",
            RunResultView::Failed(e) => {
                error = Some(json!({"code":e.code}).to_string());
                "failed"
            }
            _ => "failed",
        }
    } else {
        error = Some(json!({"code":"stream_truncated"}).to_string());
        "failed"
    };
    settle_with_recovery(
        app,
        id,
        run,
        old,
        Terminal {
            status,
            approvals,
            usage,
            reply,
            marker,
            error,
        },
    )
    .await;
}

pub(super) async fn settle_with_recovery(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    terminal: Terminal,
) {
    let recovery = if terminal.status == "waiting_approval" {
        // A Native deferred cut is already durable and needs its same public
        // approval slot. Failing the Run would strand that cut until restart.
        Terminal {
            approvals: terminal.approvals.clone(),
            ..Terminal::new("waiting_approval")
        }
    } else {
        Terminal::failure("terminal_settlement_failed")
    };
    if let Err(error) = settle(app, id.clone(), run.clone(), old.clone(), terminal).await {
        recover_settlement(app, id, run, old, recovery, error).await;
    }
}

/// Resolve an uncertain terminal write against SQLite before attempting metadata-only recovery.
async fn recover_settlement(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    recovery: Terminal,
    error: anyhow::Error,
) {
    let key = run.clone();
    let result = app
        .db
        .read(move |db| {
            Ok(db
                .query_row(
                    "SELECT ended_at IS NULL AND (status IN ('running','preparing') OR
             (status='waiting_approval' AND latest_cut_id IS NULL)) FROM runs WHERE run_id=?",
                    [&key],
                    |row| row.get::<_, bool>(0),
                )
                .optional()?
                .unwrap_or(false))
        })
        .await;
    match result {
        Ok(false) => {
            // The commit may have landed even though its acknowledgement did not.
            app.runs.remove(&id, &run);
            app.interactions.clear_run(&run);
            announce(app, &id).await;
        }
        Ok(true) => {
            eprintln!(
                "owlagent: Run {run} terminal settlement failed; recording {} without replay: {error:#}",
                recovery.status,
            );
            if let Err(recovery) = settle(app, id.clone(), run.clone(), old, recovery).await {
                app.runs.remove(&id, &run);
                app.interactions.clear_run(&run);
                eprintln!(
                    "owlagent: Run {run} recovery could not be committed; restart recovery is required: {recovery:#}"
                );
                app.hub.invalidate("recovery_blocked", &id);
            }
        }
        Err(probe) => {
            app.runs.remove(&id, &run);
            app.interactions.clear_run(&run);
            eprintln!(
                "owlagent: Run {run} terminal settlement failed and could not be verified: {error:#}; {probe:#}"
            );
            app.hub.invalidate("recovery_blocked", &id);
        }
    }
}

pub(super) struct Terminal {
    pub(super) status: &'static str,
    pub(super) approvals: Value,
    pub(super) usage: Option<String>,
    pub(super) reply: Option<String>,
    pub(super) marker: Option<goal::Marker>,
    pub(super) error: Option<String>,
}

impl Terminal {
    pub(super) fn new(status: &'static str) -> Self {
        Self {
            status,
            approvals: json!([]),
            usage: None,
            reply: None,
            marker: None,
            error: None,
        }
    }
    pub(super) fn failure(code: &str) -> Self {
        Self {
            error: Some(json!({"code":code}).to_string()),
            ..Self::new("failed")
        }
    }
}

// A recovery successor can settle before publishing its first cut. The still
// armed predecessor is identified by that cut, without scanning Thread history.
pub(crate) const SETTLE_HANDOFFS: &str =
    "UPDATE restart_handoffs SET state='consumed' WHERE run_id IN (
         SELECT ?1 UNION ALL
         SELECT source.run_id FROM runs source WHERE source.thread_id=?2
         AND source.latest_cut_id=(SELECT predecessor_cut_id FROM runs WHERE run_id=?1)
     ) AND (run_id=?1 OR state='watching')";

async fn settle(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    terminal: Terminal,
) -> Result<()> {
    let Terminal {
        status,
        approvals,
        usage,
        reply,
        marker,
        error,
    } = terminal;
    let state = app.clone();
    let waiting = status == "waiting_approval";
    let (settled_thread, _, _, _, _, _, coordinator, deferred) = app.db
        .publish(
            move |tx| {
                let timestamp = now()?;
                let n = tx.execute(
                    "UPDATE runs
                     SET status=?1, approval_revision=approval_revision+?2, pending_approvals_json=?3, ended_at=?4,
                     usage_summary_json=?5, safe_failure_json=?6
                     WHERE run_id=?7 AND ended_at IS NULL AND thread_id=?8",
                    params![
                        status,
                        waiting,
                        waiting.then(|| approvals.to_string()),
                        (!waiting).then_some(&timestamp),
                        usage,
                        error,
                        run,
                        id
                    ],
                )?;
                ensure!(n == 1, "stale completion");
                tx.execute("DELETE FROM pending_interactions WHERE run_id=? AND execution_id IS NULL", [&run])?;
                if let Some(old) = old {
                    let reopened = tx.execute(
                        "UPDATE runs
                         SET ended_at=NULL
                         WHERE run_id=? AND status='waiting_approval' AND latest_cut_id=(SELECT
                         selected_cut_id
                         FROM threads
                         WHERE thread_id=?)",
                        params![old, id],
                    )?;
                    if reopened == 1 {
                        subagents::continue_execution(tx, &id, &old)?;
                    }
                }
                if let Some(answer) = &reply {
                    tx.execute("UPDATE subagent_executions SET answer_excerpt=? WHERE child_run_id=?", params![answer,run])?;
                }
                goal::settle(tx, &id, &run, status, marker)?;
                let deferred = matches!(status, "failed" | "cancelled")
                    && thread_bus::release_before_dispatch(tx, Some(&run))? != 0;
                let coordinator = if waiting { None } else { thread_bus::worker_settled(tx, &id, &run, status, &timestamp)? };
                let excerpt = reply.map(|text| text.chars().take(240).collect::<String>());
                tx.execute(
                    "UPDATE threads
                     SET latest_reply_excerpt=coalesce(?1, latest_reply_excerpt), reply_kind=CASE
                     WHEN ?1 IS NULL THEN reply_kind ELSE 'final' END,
                     completion_version=completion_version+1, last_completed_run_id=?2,
                     activity_at=?3, touched_at=?3
                     WHERE thread_id=?4",
                    params![excerpt, run, timestamp, id],
                )?;
                tx.execute(SETTLE_HANDOFFS, params![run, id])?;
                let (latest, revision): (Option<String>, u64) = tx.query_row(
                    "SELECT latest_cut_id,approval_revision FROM runs WHERE run_id=?",
                    [&run],
                    |r| Ok((r.get(0)?,r.get(1)?)),
                )?;
                let interactions = crate::mcp::interactions::pending(tx, &id)?;
                Ok((id, run, approvals, latest, revision, interactions, coordinator, deferred))
            },
            move |(id, run, approvals, latest, revision, interactions, coordinator, _)| {
                state.runs.remove(id, run);
                state.interactions.clear_run(run);
                state.hub.invalidate("run", id);
                if let Some(coordinator) = coordinator {
                    state.hub.invalidate("thread", coordinator);
                }
                state.hub.focus(
                    id,
                    json!({
                        "op":"focus.approval_state", "run_id":run, "latest_cut_id":latest,
                        "approval_revision":revision, "pending_approvals":approvals,
                        "pending_interactions":interactions, "status":status
                    }),
                );
            },
        )
        .await?;
    if !deferred {
        ThreadBus::schedule(app, settled_thread);
    }
    if let Some(coordinator) = coordinator {
        ThreadBus::schedule(app, coordinator);
    }
    Ok(())
}
