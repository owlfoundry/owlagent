//! Cancellation, prompt ownership and steering.
use super::Live;
use super::LiveControl;
use super::admission::Offer;
use super::admission::spawn;
use super::request::input;
use super::request::reserved_run;
use crate::acp;
use crate::checkpoint;
use crate::drafts;
use crate::goal;
use crate::http::ApiResult;
use crate::http::Shared;
use crate::http::fail;
use crate::http::require;
use crate::now;
use crate::thread_bus;
use crate::threads;
use anyhow::Context;
use anyhow::Result;
use axum::Json;
use axum::extract::Path;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::http::StatusCode as Code;
use owlagent::RunInput;
use owlagent::core::SubmissionId;
use owlagent::harness::steering::HandoffMode;
use owlagent::harness::steering::SteeringAdmission;
use owlagent::harness::steering::SteeringOptions;
use owlagent_protocol::Approval;
use owlagent_protocol::Decision;
use owlagent_protocol::Run;
use owlagent_protocol::Steer;
use owlagent_protocol::{SteerMode, SteeringOutcome, SteeringReceipt};
use rusqlite::OptionalExtension;
use rusqlite::params;
use serde_json::Value;
use serde_json::json;

pub(crate) async fn cancel(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    headers: HeaderMap,
) -> ApiResult<(Code, Json<owlagent_protocol::CancelRun>)> {
    let _gate = app.thread_bus.lock(&id).await;
    let reserved = reserved_run(&headers)?;
    require_prompt_owner(&app, &id, &run, reserved.is_some()).await?;
    let successor = cancel_exact(app, id, run, reserved, false).await?;
    Ok((
        Code::ACCEPTED,
        Json(owlagent_protocol::CancelRun { successor }),
    ))
}

pub(crate) async fn require_prompt_owner(
    app: &Shared,
    id: &str,
    run: &str,
    reserved: bool,
) -> Result<()> {
    let key = id.to_owned();
    let run = run.to_owned();
    let root: Option<String> = app.db.read(move |db| {
        if key == crate::bot::ID {
            require(db.query_row("SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=? AND run_id=?)",[&key,&run],|row|row.get::<_,bool>(0))?,Code::NOT_FOUND)?;
        } else {
            threads::find_visible(db, &key)?;
        }
        Ok(db.query_row("SELECT json_extract(goal_json,'$.prompt_run_id') FROM runs WHERE thread_id=? AND run_id=?
            AND json_extract(goal_json,'$.status') IN ('running','waiting')",
            [&key, &run], |r| r.get(0)).optional()?.flatten())
    }).await?;
    require(
        root.is_none_or(|root| reserved && app.hub.owns_goal(id, &root)),
        Code::CONFLICT,
    )
}

pub(crate) async fn stop_for_delete(app: &Shared, id: &str, run: String) -> Result<()> {
    let _gate = app.thread_bus.lock(id).await;
    let result = cancel_exact(app.clone(), id.to_owned(), run, None, false).await;
    // An active segment may have independently settled while its gate was reacquired.
    match result {
        Ok(_) => Ok(()),
        Err(error) if error.downcast_ref::<Code>() == Some(&Code::CONFLICT) => Ok(()),
        Err(error) => Err(error),
    }
}

// Caller holds the Thread gate and has verified the prompt owner, or has
// established that its exact Focus lease ended.
pub(crate) async fn cancel_exact(
    app: Shared,
    id: String,
    run: String,
    reserved: Option<String>,
    orphaned: bool,
) -> Result<Option<Run>> {
    if let Some(live) = app.runs.active(&id, &run) {
        live.cancel.cancel();
        return Ok(None);
    }
    {
        let prompt_owned = orphaned || reserved.is_some();
        let key = id.clone();
        let prior = run.clone();
        let stopped = app.db.write(move |tx| {
            let thread = threads::find(tx, &key)?;
            if !goal::waiting_head(tx, &thread, &prior, prompt_owned)? {
                return Ok(false);
            }
            tx.execute("UPDATE runs SET goal_json=json_set(goal_json,'$.status','unverified_stop') WHERE run_id=?", [&prior])?;
            Ok(true)
        }).await?;
        if stopped {
            app.hub.invalidate("run", &id);
            app.hub.invalidate("thread", &id);
            return Ok(None);
        }
    }
    let key = id.clone();
    let prior = run.clone();
    let pending = app
        .db
        .read(move |db| {
            db.query_row(
                "SELECT approval_revision, latest_cut_id
                 FROM runs
                 WHERE thread_id=? AND run_id=? AND ended_at IS NULL AND
                 status='waiting_approval'",
                [key, prior],
                |r| {
                    Ok(Approval {
                        expected_approval_revision: r.get(0)?,
                        expected_cut_id: r.get(1)?,
                        decision: Some(Decision::Cancel),
                        entries: None,
                        extend_seconds: None,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| fail(Code::CONFLICT))
        })
        .await?;
    let stop_during_delete = app.thread_bus.closing(&id);
    let successor = spawn(
        app,
        id,
        Offer {
            run_id: reserved,
            approval: Some((run, pending)),
            stop_during_delete,
            ..Offer::default()
        },
    )
    .await?;
    Ok(Some(successor))
}

pub(crate) fn expire_approval(app: &Shared, id: String, run: String, mut deadline: i64) {
    let app = app.clone();
    app.tasks.clone().spawn(async move {
        loop {
            let now = time::OffsetDateTime::now_utc().unix_timestamp();
            let wait = u64::try_from(deadline.saturating_sub(now)).unwrap_or(0);
            tokio::select! {
                biased;
                () = app.stop.cancelled() => return,
                () = tokio::time::sleep(std::time::Duration::from_secs(wait)) => {},
            }
            let _gate = app.thread_bus.lock(&id).await;
            let thread = id.clone();
            let prior = run.clone();
            let current = app.db.read(move |db| {
                Ok(db.query_row("SELECT approval_soft_deadline FROM runs WHERE thread_id=? AND run_id=? AND status='waiting_approval' AND ended_at IS NULL", [&thread, &prior], |r| r.get::<_, Option<i64>>(0)).optional()?.flatten())
            }).await;
            let Ok(Some(current)) = current else { return };
            if current > time::OffsetDateTime::now_utc().unix_timestamp() {
                deadline = current;
                continue;
            }
            if let Err(err) = cancel_exact(app.clone(), id.clone(), run.clone(), None, false).await {
                eprintln!("owlagent: failed to close expired approval {run}: {err:#}");
            }
            return;
        }
    });
}

/// The Thread gate fences the head against concurrent approval or admission.
pub async fn stop_orphaned_goal(
    app: &Shared,
    thread: &owlagent_protocol::Thread,
    active: Option<&str>,
) -> Result<()> {
    let run = if let Some(run) = active {
        run.to_owned()
    } else {
        let id = thread.thread_id.clone();
        let revision = thread.history_revision;
        app.db.read(move |db| Ok(db.query_row(
            "SELECT run_id FROM runs WHERE thread_id=? AND history_revision=? ORDER BY writer_epoch DESC LIMIT 1",
            params![id, revision], |r| r.get(0),
        )?)).await?
    };
    cancel_exact(app.clone(), thread.thread_id.clone(), run, None, true).await?;
    Ok(())
}

pub fn native_steering(app: &Shared, id: &str, run: &str) -> bool {
    app.runs
        .active(id, run)
        .is_some_and(|live| matches!(live.control, LiveControl::Native { .. }))
}

pub(crate) async fn steer(
    State(app): State<Shared>,
    Path((id, run)): Path<(String, String)>,
    Json(s): Json<Steer>,
) -> ApiResult<Json<Value>> {
    require(!s.submission_id.starts_with("mailbox:"), Code::BAD_REQUEST)?;
    let key = id.clone();
    app.db
        .read(move |db| threads::require_root(db, &key))
        .await?;
    Ok(Json(steer_detached(&app, id, run, s, None).await?))
}

pub(crate) async fn steer_child(app: &Shared, id: String, run: String, s: Steer) -> Result<Value> {
    steer_detached(app, id, run, s, None).await
}

pub(crate) async fn steer_detached(
    app: &Shared,
    id: String,
    run: String,
    s: Steer,
    guest: Option<crate::sharing::GuestSession>,
) -> Result<Value> {
    steer_with_authority(app, id, run, s, SteerAuthority::Manual(guest)).await
}

pub(crate) async fn steer_scheduled_bot(app: &Shared, run: String, s: Steer) -> Result<Value> {
    steer_with_authority(
        app,
        crate::bot::ID.into(),
        run,
        s,
        SteerAuthority::BotSchedule,
    )
    .await
}

enum SteerAuthority {
    Manual(Option<crate::sharing::GuestSession>),
    BotSchedule,
}

async fn steer_with_authority(
    app: &Shared,
    id: String,
    run: String,
    s: Steer,
    authority: SteerAuthority,
) -> Result<Value> {
    let state = app.clone();
    app.tasks
        .spawn(async move { submit(&state, id, run, s, authority).await })
        .await
        .context("steer")?
}

pub async fn steer_mailbox(
    app: &Shared,
    id: &str,
    run: &str,
    message: &thread_bus::Pending,
) -> Result<()> {
    let admission = Steer {
        submission_id: format!("mailbox:{}", message.id),
        input_id: message.id.clone(),
        mode: SteerMode::Queued,
        parts: vec![json!(message.text())],
        draft: None,
    };
    submit(
        app,
        id.to_owned(),
        run.to_owned(),
        admission,
        SteerAuthority::Manual(None),
    )
    .await?;
    app.hub.invalidate("thread", id);
    Ok(())
}

async fn accept_steering(
    live: Live,
    prompt: RunInput,
    display: crate::display::UserInput,
    submission: &str,
    mode: SteerMode,
) -> Result<Value> {
    let LiveControl::Native {
        steering,
        text: steering_text,
        ..
    } = live.control
    else {
        unreachable!("ACP commits its own receipt before projecting the accepted text");
    };
    let offer = SteeringAdmission {
        input: prompt,
        submission_id: SubmissionId::new(submission),
        mode: match mode {
            SteerMode::BestEffortPreempt => HandoffMode::BestEffortPreempt,
            SteerMode::Queued => HandoffMode::Queued,
        },
    };
    let receipt = steering
        .submit(
            offer,
            SteeringOptions {
                cancellation: live.cancel,
                ..Default::default()
            },
            |record| {
                steering_text
                    .lock()
                    .unwrap()
                    .insert(record.receipt.position, display);
                Ok(())
            },
        )
        .await
        .map_err(|_| fail(Code::CONFLICT))?;
    Ok(json!(receipt))
}

fn require_guest_steer(
    db: &rusqlite::Connection,
    app: &Shared,
    guest: &crate::sharing::GuestSession,
    thread: &str,
    run: &str,
) -> Result<()> {
    guest.thread(db, app, thread, true, true)?;
    let privileged: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM runs WHERE thread_id=?1 AND run_id=?2 AND ended_at IS NULL AND schedule_authority!='none')", params![thread, run], |r| r.get(0))?;
    if privileged {
        return Err(crate::http::ApiError(
            Code::FORBIDDEN,
            Some("guest_cannot_steer_privileged_run"),
        )
        .into());
    }
    Ok(())
}

#[expect(
    clippy::too_many_lines,
    reason = "one transaction fences and persists the steering offer"
)]
async fn submit(
    app: &Shared,
    id: String,
    run: String,
    s: Steer,
    authority: SteerAuthority,
) -> Result<Value> {
    let digest = checkpoint::hash(&serde_json::to_vec(&s)?);
    let capture = if let Some(capture) = s.draft {
        let parts = s.parts.clone();
        Some(
            tokio::task::spawn_blocking(move || drafts::capture(capture, &parts, None, false))
                .await??,
        )
    } else {
        None
    };
    let (prompt, display, _) = input(app, id.clone(), s.input_id, s.parts).await?;
    let rid = run.clone();
    let tid = id.clone();
    let submission = s.submission_id.clone();
    let control = app.runs.active(&id, &run);
    require(
        !control
            .as_ref()
            .is_some_and(|live| matches!(live.control, LiveControl::Maintenance)),
        Code::CONFLICT,
    )?;
    let is_acp = control
        .as_ref()
        .is_some_and(|live| matches!(live.control, LiveControl::Acp { .. }));
    let (acp_offer, native_prompt) = if is_acp {
        if let SteerAuthority::Manual(Some(guest)) = &authority {
            let guest = guest.clone();
            let state = app.clone();
            let (thread, run) = (id.clone(), run.clone());
            app.db
                .read(move |db| require_guest_steer(db, &state, &guest, &thread, &run))
                .await?;
        }
        require(
            matches!(s.mode, SteerMode::BestEffortPreempt),
            Code::CONFLICT,
        )?;
        (Some((acp::content(prompt)?, Some(display))), None)
    } else {
        (None, Some((prompt, display)))
    };
    let can_offer = control.is_some();
    let gate = if capture.is_some() {
        Some(app.runs.lock_draft(&format!("thread:{id}")).await)
    } else {
        None
    };
    let state = app.clone();
    let saved = app
        .db
        .write(move |tx| {
            match &authority {
                SteerAuthority::Manual(Some(guest)) => {
                    require_guest_steer(tx, &state, guest, &tid, &rid)?;
                }
                SteerAuthority::BotSchedule => {
                    crate::bot::require_dispatchable(&state, tx)?;
                    require(
                        !crate::threads::find(tx, &tid)?
                            .goal
                            .as_ref()
                            .is_some_and(crate::goal::active),
                        Code::CONFLICT,
                    )?;
                }
                SteerAuthority::Manual(None) => (),
            }
            let previous = tx
                .query_row(
                    "SELECT request_digest, receipt_json FROM steering_submissions
                     JOIN runs USING(run_id) WHERE thread_id=? AND run_id=? AND submission_id=?",
                    params![tid, rid, submission],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
                )
                .optional()?;
            if let Some((prior, receipt)) = previous {
                require(prior == digest, Code::CONFLICT)?;
                if let Some(raw) = receipt {
                    return Ok(Some(serde_json::from_str(&raw)?));
                }
                // Only the caller who inserted this row can dispatch or retire
                // the offer. A racing retry must not delete another caller's admission.
                return Err(fail(Code::CONFLICT));
            }
            require(can_offer, Code::CONFLICT)?;
            if let Some(capture) = &capture {
                drafts::verify(tx, &tid, capture)?;
            }
            let (draft_id, clear) = capture.as_ref().map_or((None, None), |capture| {
                let (id, clear) = drafts::steering_delta(capture);
                (Some(id), Some(clear))
            });
            let n = tx.execute(
                "INSERT INTO steering_submissions
                 (run_id, submission_id, request_digest, draft_id, clear_v1)
                 SELECT run_id, ?, ?, ?, ? FROM runs WHERE thread_id=? AND run_id=?
                 AND status='running' AND ended_at IS NULL",
                params![submission, digest, draft_id, clear, tid, rid],
            )?;
            require(n == 1, Code::CONFLICT)?;
            Ok(None)
        })
        .await?;
    drop(gate);
    if let Some(saved) = saved {
        return Ok(saved);
    }
    let live = control.ok_or_else(|| fail(Code::CONFLICT))?;
    if let LiveControl::Acp { steering, .. } = live.control {
        // External ACP can block while an editor continues in the same Thread.
        let (content, text) = acp_offer.context("preflight ACP steering")?;
        match steering.send(content, text, s.submission_id.clone()).await {
            Ok(Some(value)) => return Ok(value),
            Err(error) => {
                close_offer(app, run, s.submission_id, NoReceipt::Unconfirmed).await?;
                return Err(error);
            }
            Ok(None) => {}
        }
        // The local channel refused the offer, so the peer did not see it.
        let receipt = SteeringReceipt::Acp {
            submission_id: s.submission_id.clone(),
            acp_acknowledgement: json!({"accepted":false}),
        };
        return persist_acp_steering(app, id, run, s.submission_id, &receipt).await;
    }
    let (prompt, display) = native_prompt.context("preflight Native steering")?;
    let value = match accept_steering(live, prompt, display, &s.submission_id, s.mode).await {
        Ok(value) => value,
        Err(error) => {
            close_offer(app, run, s.submission_id, NoReceipt::NotAdmitted).await?;
            return Err(error);
        }
    };
    persist_steering(app, id, run, s.submission_id, &value, "accepted").await?;
    Ok(value)
}

enum NoReceipt {
    NotAdmitted,
    Unconfirmed,
}

async fn close_offer(
    app: &Shared,
    run: String,
    submission: String,
    outcome: NoReceipt,
) -> Result<()> {
    let sql = match outcome {
        NoReceipt::NotAdmitted => {
            "DELETE FROM steering_submissions
            WHERE run_id=? AND submission_id=? AND state='pending'"
        }
        NoReceipt::Unconfirmed => {
            "UPDATE steering_submissions SET state='unconfirmed', draft_id=NULL, clear_v1=NULL
            WHERE run_id=? AND submission_id=? AND state='pending'"
        }
    };
    app.db
        .write(move |tx| {
            tx.execute(sql, params![run, submission])?;
            Ok(())
        })
        .await
}

pub(crate) async fn persist_acp_steering(
    app: &Shared,
    id: String,
    run: String,
    submission: String,
    receipt: &SteeringReceipt,
) -> Result<Value> {
    let state = match receipt.outcome() {
        SteeringOutcome::Accepted => "accepted",
        SteeringOutcome::Rejected => "rejected",
        SteeringOutcome::Uncertain => return Err(fail(Code::CONFLICT)),
    };
    let value = serde_json::to_value(receipt)?;
    persist_steering(app, id, run, submission, &value, state).await?;
    Ok(value)
}

async fn persist_steering(
    app: &Shared,
    id: String,
    run: String,
    submission: String,
    value: &Value,
    state: &'static str,
) -> Result<()> {
    let raw = value.to_string();
    let hub = app.hub.clone();
    let guard = app.runs.lock_draft(&format!("thread:{id}")).await;
    app.db.publish(move |tx| {
        let pending = tx.query_row(
            "SELECT draft_id,clear_v1 FROM steering_submissions JOIN runs USING(run_id)
             WHERE thread_id=? AND run_id=? AND submission_id=? AND state='pending'",
            params![id, run, submission], |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<Vec<u8>>>(1)?)),
        ).optional()?;
        let Some((draft_id, clear)) = pending else { return Ok(None) };
        tx.execute("UPDATE steering_submissions SET state=?,receipt_json=?,draft_id=NULL,clear_v1=NULL
            WHERE run_id=? AND submission_id=?", params![state, raw, run, submission])?;
        if state != "accepted" { return Ok(None); }
        if let Some(message) = submission.strip_prefix("mailbox:") {
            thread_bus::delivered(tx, &id, &run, message, &now()?)?;
        }
        draft_id.zip(clear).map(|(draft, clear)| drafts::consume_steering(tx, &id, &draft, &clear)).transpose()
    }, move |draft| {
        if let Some(draft) = draft { draft.publish(&hub); }
        drop(guard);
    }).await.map(|_| ())
}

pub(crate) fn steering_receipt(
    db: &rusqlite::Connection,
    thread: &str,
    run: &str,
    submission: &str,
) -> Result<Value> {
    let raw: Option<String> = db
        .query_row(
            "SELECT receipt_json FROM steering_submissions JOIN runs USING(run_id)
        WHERE thread_id=? AND run_id=? AND submission_id=?",
            params![thread, run, submission],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| fail(Code::NOT_FOUND))?;
    Ok(serde_json::from_str(
        &raw.ok_or_else(|| fail(Code::CONFLICT))?,
    )?)
}

pub(super) async fn steering_receipt_route(
    State(app): State<Shared>,
    Path((thread, run, submission)): Path<(String, String, String)>,
) -> ApiResult<Json<Value>> {
    Ok(Json(
        app.db
            .read(move |db| {
                threads::find_visible(db, &thread)?;
                steering_receipt(db, &thread, &run, &submission)
            })
            .await?,
    ))
}
