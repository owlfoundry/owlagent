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
    model: String,
    outcome: Result<RunResult<String>>,
    quiet: bool,
) {
    let mut approvals = json!([]);
    let mut usage = None;
    let mut reply = None;
    let mut marker = None;
    let mut error = None;
    let mut prefix = None;
    let status = if let Ok(mut result) = outcome {
        prefix = result.settled_text_prefix.take();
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
            model: Some(model),
            prefix,
            quiet,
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
    pub(super) quiet: bool,
    pub(super) marker: Option<goal::Marker>,
    pub(super) error: Option<String>,
    pub(super) model: Option<String>,
    pub(super) prefix: Option<owlagent::harness::run::SettledTextPrefix>,
}

impl Terminal {
    pub(super) fn new(status: &'static str) -> Self {
        Self {
            status,
            approvals: json!([]),
            usage: None,
            reply: None,
            quiet: false,
            marker: None,
            error: None,
            model: None,
            prefix: None,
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

#[expect(
    clippy::too_many_lines,
    reason = "settlement publishes the Run, display state and derived Thread state atomically"
)]
async fn settle(
    app: &Shared,
    id: String,
    run: String,
    old: Option<String>,
    terminal: Terminal,
) -> Result<()> {
    // Selection was committed while this Run held the writer fence. If its
    // terminal metadata write fails, retry as completed, not as a failed Run.
    let terminal = if terminal.status != "completed" && terminal.status != "waiting_approval" {
        let key = run.clone();
        let committed = app
            .db
            .read(move |db| {
                Ok(db.query_row(
                    &format!(
                        "SELECT EXISTS(SELECT 1 FROM runs WHERE run_id=? AND {})",
                        super::context::COMMITTED_COMPACT
                    ),
                    [key],
                    |r| r.get(0),
                )?)
            })
            .await?;
        if committed {
            Terminal::new("completed")
        } else {
            terminal
        }
    } else {
        terminal
    };
    let Terminal {
        status,
        approvals,
        usage,
        reply,
        quiet,
        marker,
        error,
        model,
        prefix,
    } = terminal;
    let state = app.clone();
    let waiting = status == "waiting_approval";
    let soft_seconds = app
        .config
        .borrow()
        .resolved
        .root
        .tools
        .interaction_timeout_seconds
        .get();
    let deadlines = if waiting {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let hard = serde_json::from_value::<Vec<owlagent::harness::tools::DeferredRequest>>(
            approvals.clone(),
        )?
        .iter()
        .map(|request| request.expires_at.unix_timestamp())
        .min();
        hard.map(|hard| ((now + i64::from(soft_seconds)).min(hard), hard))
    } else {
        None
    };
    let draft_guard = if status == "completed" {
        Some(app.runs.lock_draft(&format!("thread:{id}")).await)
    } else {
        None
    };
    let (settled_thread, settled_run, _, _, _, _, _, coordinator, deferred, _, deadline, _, auxiliary, reopened, _, _, _) = app.db
        .publish(
            move |tx| {
                let timestamp = now()?;
                let n = tx.execute(
                    "UPDATE runs
                     SET status=?1, approval_revision=approval_revision+?2, pending_approvals_json=?3, ended_at=?4,
                     usage_summary_json=?5, safe_failure_json=?6, approval_soft_deadline=?9, approval_hard_deadline=?10
                     WHERE run_id=?7 AND ended_at IS NULL AND thread_id=?8",
                    params![
                        status,
                        waiting,
                        waiting.then(|| approvals.to_string()),
                        (!waiting).then_some(&timestamp),
                        usage,
                        error,
                        run,
                        id,
                        deadlines.map(|(soft, _)| soft),
                        deadlines.map(|(_, hard)| hard),
                    ],
                )?;
                ensure!(n == 1, "stale completion");
                super::pending::reconcile(tx, &run)?;
                if status == "completed" {
                    tx.execute("UPDATE turn_cuts SET display_through=(SELECT coalesce(max(ordinal),0)
                        FROM turn_display WHERE thread_id=?1 AND active=1) WHERE thread_id=?1 AND run_id=?2",
                        params![id,run])?;
                }
                tx.execute("DELETE FROM pending_interactions WHERE run_id=? AND execution_id IS NULL", [&run])?;
                let mut reopened_approval = None;
                if let Some(old) = old
                    && let Some(deadline) = tx.query_row(
                        "UPDATE runs
                         SET ended_at=NULL
                         WHERE run_id=? AND status='waiting_approval' AND latest_cut_id=(SELECT
                         selected_cut_id
                         FROM threads
                         WHERE thread_id=?) RETURNING approval_soft_deadline",
                        params![old, id], |row| row.get::<_, Option<i64>>(0),
                    ).optional()? {
                        subagents::continue_execution(tx, &id, &old)?;
                        crate::schedules::restore_approval(tx, &old, &run)?;
                        reopened_approval = deadline.filter(|deadline| *deadline <= time::OffsetDateTime::now_utc().unix_timestamp()).map(|deadline| (old, deadline));
                    }
                if let Some(answer) = &reply {
                    tx.execute("UPDATE subagent_executions SET answer_excerpt=? WHERE child_run_id=?", params![answer,run])?;
                }
                let maintenance: bool = tx.query_row("SELECT purpose='manual_compact' FROM runs WHERE run_id=?", [&run], |r| r.get(0))?;
                let prediction = if maintenance && status == "completed" {
                    tx.execute("UPDATE acp_sessions SET context_json=NULL,memory_state_json='{}' WHERE thread_id=?", [&id])?;
                    crate::drafts::clear_prediction(tx, format!("thread:{id}"))?
                } else { None };
                if !maintenance { goal::settle(tx, &id, &run, status, marker)?; }
                let deferred = matches!(status, "failed" | "cancelled")
                    && thread_bus::release_before_dispatch(tx, Some(&run))? != 0;
                let coordinator = if waiting || maintenance { None } else {
                    thread_bus::worker_settled(tx, &id, &run, status, &timestamp)?
                        .or(subagents::terminal_message(tx,&id,&run,status,reply.as_deref())?)
                };
                let excerpt = reply.as_deref().filter(|text| !text.trim().is_empty() && text.trim() != "[FINISH_SILENTLY]")
                    .map(|text| text.chars().take(240).collect::<String>());
                let completed = status == "completed" && excerpt.is_some() && tx.execute(
                    "UPDATE threads SET latest_reply_excerpt=?1,reply_kind='final',
                     completion_version=completion_version+1,last_completed_run_id=?2,
                     unread=1,read_state_version=read_state_version+1
                     WHERE thread_id=?3 AND role!='worker' AND thread_id IN (SELECT thread_id FROM ordinary_visible_roots WHERE thread_id=?3)
                     AND last_completed_run_id IS NOT ?2 AND EXISTS (
                         SELECT 1 FROM runs r JOIN thread_configs c USING(thread_id)
                         WHERE r.run_id=?2 AND r.thread_id=?3 AND r.purpose='chat'
                         AND r.writer_epoch=threads.writer_epoch AND r.history_revision=threads.history_revision
                         AND ((r.latest_cut_id=threads.selected_cut_id AND r.latest_cut_id IS NOT NULL)
                              OR (c.agent_runtime='acp' AND EXISTS(SELECT 1 FROM display_runs d WHERE d.run_id=r.run_id AND d.watermark>0)))
                     )",
                    params![excerpt, run, id],
                )? == 1;
                let auxiliary = if status == "completed" && !maintenance && excerpt.is_some() {
                    crate::auxiliary::Source::settled(tx, &id, &run, completed)?
                } else { None };
                if status == "completed" && !maintenance && let Some(excerpt) = excerpt {
                    tx.execute("UPDATE threads SET latest_reply_excerpt=?1,reply_kind='final'
                        WHERE thread_id=?2 AND (role='worker' OR thread_id NOT IN (SELECT thread_id FROM ordinary_visible_roots WHERE thread_id=?2))",
                        params![excerpt,id])?;
                }
                if !maintenance {
                    tx.execute("UPDATE threads SET activity_at=?1,touched_at=?1 WHERE thread_id=?2",
                        params![timestamp, id])?;
                }
                tx.execute(SETTLE_HANDOFFS, params![run, id])?;
                let (latest, revision, error_code): (Option<String>, u64, Option<String>) = tx.query_row(
                    "SELECT latest_cut_id,approval_revision,json_extract(safe_failure_json,'$.code') FROM runs WHERE run_id=?",
                    [&run],
                    |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
                )?;
                let interactions = crate::mcp::interactions::pending(tx, &id)?;
                let notify:bool=(!maintenance && (waiting || !matches!(status,"cancelled") && !quiet && reply.as_deref().is_none_or(|text| text.trim()!="[FINISH_SILENTLY]")))
                    && tx.query_row("SELECT EXISTS(SELECT 1 FROM threads WHERE thread_id=?1 AND archived=0 AND (kind='root' AND role!='worker' AND memory_scope IS NULL OR kind='bot' AND ?2))",params![id,waiting],|r|r.get(0))?;
                let schedule=crate::schedules::settle(tx,&run,status)?;
                let bot=if id==crate::bot::ID && status=="completed" && !quiet { crate::bot::record(tx,&run,reply.as_deref())? } else { false };
                Ok((id, run, approvals, latest, revision, error_code, interactions, coordinator, deferred, completed.then(|| crate::inbox::summary(tx)).transpose()?, deadlines.map(|(soft, _)| soft), prediction, auxiliary, reopened_approval, schedule, bot, notify))
            },
            move |(id, run, approvals, latest, revision, error_code, interactions, coordinator, _, counts, deadline, prediction, _, _, schedule, bot, notify)| {
                if let Some(prediction) = prediction { prediction.publish(&state.hub); }
                drop(draft_guard);
                state.runs.remove(id, run);
                state.interactions.clear_run(run);
                if let Some(id)=schedule { crate::schedules::changed(&state,id); }
                if id==crate::bot::ID { state.bot.notify_one(); }
                if *bot { state.hub.invalidate("bot",crate::bot::ID); state.push.offer(crate::push::Event::bot(run)); }
                if *notify {
                    let event = if waiting { crate::push::Event::human(id, run, &format!("approval:{revision}")) }
                        else { crate::push::Event::run(id, run) };
                    state.push.offer(event);
                }
                state.hub.invalidate_with("run", id, counts.map(|counts| json!(counts)));
                if let Some(coordinator) = coordinator {
                    state.hub.invalidate("thread", coordinator);
                }
                state.hub.focus(
                    id,
                    json!({
                        "op":"focus.approval_state", "run_id":run, "latest_cut_id":latest,
                        "approval_revision":revision, "pending_approvals":approvals, "approval_soft_deadline":deadline,
                        "approval_hard_deadline":deadlines.map(|(_, hard)| hard), "error_code":error_code,
                        "pending_interactions":interactions, "status":status
                    }),
                );
            },
        )
        .await?;
    if let Some(source) = auxiliary {
        source.spawn(app, model, prefix);
    }
    if let Some(deadline) = deadline {
        super::control::expire_approval(app, settled_thread.clone(), settled_run, deadline);
    }
    if let Some((old, deadline)) = reopened {
        super::control::expire_approval(app, settled_thread.clone(), old, deadline);
    }
    if !deferred {
        ThreadBus::schedule(app, settled_thread);
    }
    if let Some(coordinator) = coordinator {
        ThreadBus::schedule(app, coordinator);
    }
    Ok(())
}
