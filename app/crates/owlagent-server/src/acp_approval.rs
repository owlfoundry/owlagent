use crate::http::{App, Shared, fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::{
    core::BoxFuture,
    harness::subagents::acp::{Callback, CallbackError, PromptCallbacks},
};
use owlagent_protocol::{Approval, ApprovalChoice, Decision, Run};
use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::sync::{Arc, Weak};
use tokio::{
    sync::{Mutex, oneshot, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

pub struct AcpApprovalBroker {
    app: Weak<App>,
    thread: String,
    run: String,
    epoch: u64,
    cancel: CancellationToken,
    // One visible question at a time, even if a peer asks concurrently.
    queue: Mutex<()>,
    pending: Mutex<Option<Pending>>,
    display: std::sync::Mutex<Option<crate::display::FlushHandle>>,
    prompt_deadline: std::sync::Mutex<Option<Instant>>,
    interaction_generation: std::sync::Mutex<Option<CancellationToken>>,
}

struct Pending {
    request_id: String,
    deadline: watch::Sender<Instant>,
    hard_deadline: Instant,
    options: Vec<OptionChoice>,
    answer: oneshot::Sender<Option<String>>,
    revocation: CancellationToken,
    generation: CancellationToken,
}

#[derive(Clone, Serialize)]
struct OptionChoice {
    id: String,
    name: String,
    kind: String,
}

impl AcpApprovalBroker {
    pub fn new(
        app: &Shared,
        thread: String,
        run: String,
        epoch: u64,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            app: Arc::downgrade(app),
            thread,
            run,
            epoch,
            cancel,
            queue: Mutex::new(()),
            pending: Mutex::new(None),
            display: std::sync::Mutex::default(),
            prompt_deadline: std::sync::Mutex::default(),
            interaction_generation: std::sync::Mutex::default(),
        }
    }

    pub fn attach_display(&self, handle: crate::display::FlushHandle, prompt_deadline: Instant) {
        *self.display.lock().unwrap() = Some(handle);
        *self.prompt_deadline.lock().unwrap() = Some(prompt_deadline);
        *self.interaction_generation.lock().unwrap() = Some(CancellationToken::new());
    }

    /// Replace only prompt-bound permission authority. Retained work has a separate lease.
    pub fn advance_interaction(&self, continues: bool) {
        let mut current = self.interaction_generation.lock().unwrap();
        if let Some(previous) = current.take() {
            previous.cancel();
            *current = continues.then(CancellationToken::new);
        }
    }

    pub(crate) fn interaction(&self) -> Option<CancellationToken> {
        self.interaction_generation.lock().unwrap().clone()
    }

    async fn ask(
        &self,
        callback: Callback,
        generation: Option<CancellationToken>,
    ) -> Result<Option<String>> {
        let choices = callback.params["options"]
            .as_array()
            .into_iter()
            .flatten()
            .take(32)
            .filter_map(|item| {
                let id = item["optionId"].as_str()?.to_owned();
                let kind = item["kind"].as_str()?.to_owned();
                if id.is_empty()
                    || id.len() > 256
                    || !matches!(
                        kind.as_str(),
                        "allow_once" | "allow_always" | "reject_once" | "reject_always"
                    )
                {
                    return None;
                }
                Some(OptionChoice {
                    id,
                    kind,
                    name: item["name"]
                        .as_str()
                        .unwrap_or_default()
                        .chars()
                        .take(160)
                        .collect(),
                })
            })
            .collect::<Vec<_>>();
        let title = callback.params["toolCall"]["title"]
            .as_str()
            .unwrap_or_default()
            .chars()
            .take(240)
            .collect::<String>();
        self.offer(
            callback.request_id.clone(),
            callback.params["toolCall"]["toolCallId"].as_str(),
            "ACP peer permission",
            title,
            choices,
            callback.revocation(),
            generation,
        )
        .await
    }

    pub(crate) async fn allow_file(
        &self,
        operation: &str,
        callback: &Callback,
        action: &str,
        generation: Option<CancellationToken>,
    ) -> Result<bool> {
        let choices = [
            ("allow", "Allow once", "allow_once"),
            ("reject", "Reject", "reject_once"),
        ]
        .into_iter()
        .map(|(id, name, kind)| OptionChoice {
            id: id.into(),
            name: name.into(),
            kind: kind.into(),
        })
        .collect();
        let path = callback.params["path"].as_str().unwrap_or_default();
        let title = format!("{action} {}", path.chars().take(240).collect::<String>());
        Ok(self
            .offer(
                json!(operation),
                None,
                "ACP workspace file",
                title,
                choices,
                callback.revocation(),
                generation,
            )
            .await?
            .as_deref()
            == Some("allow"))
    }

    pub async fn question(
        &self,
        title: &str,
        revocation: CancellationToken,
        generation: Option<CancellationToken>,
    ) -> Result<Option<String>> {
        let choices = [("yes", "Yes", "allow_once"), ("no", "No", "reject_once")]
            .into_iter()
            .map(|(id, name, kind)| OptionChoice {
                id: id.into(),
                name: name.into(),
                kind: kind.into(),
            })
            .collect();
        self.offer(
            json!(crate::threads::new_id("question")),
            None,
            "ACP owner question",
            title.into(),
            choices,
            revocation,
            generation,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        clippy::too_many_lines,
        reason = "keep approval identity, authority, publication and wait together"
    )]
    async fn offer(
        &self,
        request_id: Value,
        tool_call_id: Option<&str>,
        target: &str,
        title: String,
        choices: Vec<OptionChoice>,
        revocation: CancellationToken,
        generation: Option<CancellationToken>,
    ) -> Result<Option<String>> {
        if choices.is_empty() {
            return Ok(None);
        }
        let Some(generation) = generation else {
            return Ok(None);
        };
        let stopped = async {
            tokio::select! {
                () = generation.cancelled() => (),
                () = revocation.cancelled() => (),
                () = self.cancel.cancelled() => (),
            }
        };
        tokio::pin!(stopped);
        let _queue = tokio::select! {
            biased;
            () = &mut stopped => return Ok(None),
            queue = self.queue.lock() => queue,
        };
        let display = self.display.lock().unwrap().clone();
        tokio::select! {
            biased;
            () = &mut stopped => return Ok(None),
            () = async { if let Some(display) = display { display.flush().await; } } => (),
        }
        let app = self.app.upgrade().ok_or_else(|| fail(Code::CONFLICT))?;
        let request_id = request_id
            .as_str()
            .map_or_else(|| request_id.to_string(), str::to_owned);
        let public = json!([{"request_id":request_id,"tool_call_id":tool_call_id,"target":target,"kind":"acp_permission","options":choices,"title":title}]);
        let (answer, mut read) = oneshot::channel();
        let now = Instant::now();
        let hard_deadline = self
            .prompt_deadline
            .lock()
            .unwrap()
            .ok_or_else(|| fail(Code::CONFLICT))?
            .min(now + std::time::Duration::from_mins(15));
        let timeout = app
            .config
            .borrow()
            .resolved
            .root
            .tools
            .interaction_timeout_seconds
            .get();
        let soft_deadline =
            (now + std::time::Duration::from_secs(u64::from(timeout))).min(hard_deadline);
        let wall = time::OffsetDateTime::now_utc().unix_timestamp();
        let to_unix = |deadline: Instant| {
            wall + i64::try_from(deadline.saturating_duration_since(now).as_secs()).unwrap_or(0)
        };
        let (soft_at, hard_at) = (to_unix(soft_deadline), to_unix(hard_deadline));
        let (deadline, mut changes) = watch::channel(soft_deadline);
        let mut pending = self.pending.lock().await;
        let thread = self.thread.clone();
        let run = self.run.clone();
        let epoch = self.epoch;
        let raw = public.to_string();
        let current = revocation.clone();
        let admitted_generation = generation.clone();
        let cancel = self.cancel.clone();
        let state = app.clone();
        app.db.publish(move |tx| {
            require(!current.is_cancelled() && !cancel.is_cancelled() && !admitted_generation.is_cancelled(), Code::CONFLICT)?;
            let revision = tx.query_row(
                "UPDATE runs SET status='waiting_approval',approval_revision=approval_revision+1,pending_approvals_json=?,
                 approval_soft_deadline=?,approval_hard_deadline=? WHERE run_id=? AND thread_id=? AND writer_epoch=? AND status='running' AND ended_at IS NULL
                 RETURNING approval_revision",
                params![raw,soft_at,hard_at,run,thread,epoch], |r| r.get::<_, u64>(0),
            ).optional()?.ok_or_else(|| fail(Code::CONFLICT))?;
            let interactions = crate::mcp::interactions::pending(tx, &thread)?;
            let push = crate::push::human_eligible(tx, &thread)?;
            Ok((thread,run,revision,interactions,push))
        }, move |(thread,run,revision,interactions,push)| {
            if *push { state.push.offer(crate::push::Event::human(thread, run, &format!("approval:{revision}"))); }
            state.hub.invalidate("run", thread);
            state.hub.focus(thread, json!({"op":"focus.approval_state", "run_id":run, "status":"waiting_approval",
                "latest_cut_id":null,"approval_revision":revision,"pending_approvals":public,"pending_interactions":interactions,
                "approval_soft_deadline":soft_at,"approval_hard_deadline":hard_at,"error_code":null}));
        }).await?;
        *pending = Some(Pending {
            options: choices,
            request_id,
            deadline,
            hard_deadline,
            answer,
            revocation: revocation.clone(),
            generation: generation.clone(),
        });
        drop(pending);
        let answer = loop {
            let soft = *changes.borrow_and_update();
            tokio::select! {
                biased;
                () = &mut stopped => break None,
                result = &mut read => break result.unwrap_or(None),
                update = changes.changed() => if update.is_err() { break None; },
                () = tokio::time::sleep_until(soft) => {
                    let mut pending = self.pending.lock().await;
                    if pending.as_ref().is_some_and(|p| *p.deadline.borrow() <= Instant::now()) {
                        self.clear_expired(&app).await?;
                        pending.take();
                        break None;
                    }
                }
            }
        };
        let mut pending = self.pending.lock().await;
        if pending.take().is_some()
            && generation.is_cancelled()
            && self.interaction_generation.lock().unwrap().is_some()
        {
            self.clear_expired(&app).await?;
        }
        Ok(answer)
    }

    async fn clear_expired(&self, app: &Shared) -> Result<()> {
        let thread = self.thread.clone();
        let id = self.run.clone();
        let epoch = self.epoch;
        let hub = app.hub.clone();
        app.db.publish(move |db| {
            let revision = db.query_row(
                "UPDATE runs SET status='running',pending_approvals_json=NULL,approval_soft_deadline=NULL,approval_hard_deadline=NULL WHERE run_id=? AND writer_epoch=?2 AND ended_at IS NULL AND status='waiting_approval' RETURNING approval_revision",
                params![id, epoch], |row| row.get::<_, u64>(0),
            ).optional()?;
            let interactions = crate::mcp::interactions::pending(db, &thread)?;
            Ok((thread, id, revision, interactions))
        }, move |(thread, id, revision, interactions)| {
            if let Some(revision) = revision {
                hub.invalidate("run", thread);
                hub.focus(thread, json!({"op":"focus.approval_state","run_id":id,"status":"running","latest_cut_id":null,
                    "approval_revision":revision,"pending_approvals":[],"pending_interactions":interactions,
                    "approval_soft_deadline":null,"approval_hard_deadline":null,"error_code":null}));
            }
        }).await?;
        Ok(())
    }

    async fn extend(
        &self,
        app: &Shared,
        current: &Pending,
        expected: u64,
        seconds: u32,
    ) -> Result<Run> {
        let old = *current.deadline.borrow();
        let next = old + std::time::Duration::from_secs(u64::from(seconds));
        require(
            seconds > 0 && old > Instant::now() && next <= current.hard_deadline,
            Code::CONFLICT,
        )?;
        let thread = self.thread.clone();
        let id = self.run.clone();
        let epoch = self.epoch;
        let hub = app.hub.clone();
        let generation = current.generation.clone();
        let revocation = current.revocation.clone();
        let (run, _, _) = app.db.publish(move |db| {
            require(!generation.is_cancelled() && !revocation.is_cancelled(), Code::CONFLICT)?;
            let (approval_revision, approvals, goal, soft, hard) = db.query_row(
                "UPDATE runs SET approval_revision=approval_revision+1,approval_soft_deadline=approval_soft_deadline+? WHERE run_id=? AND thread_id=? AND writer_epoch=?
                 AND approval_revision=? AND ended_at IS NULL AND status='waiting_approval'
                 RETURNING approval_revision,pending_approvals_json,goal_json,approval_soft_deadline,approval_hard_deadline",
                params![seconds,id,thread,epoch,expected], |r| Ok((r.get(0)?,crate::threads::json_field::<Value>(r,1,"[]")?,crate::threads::json_field(r,2,"null")?,r.get(3)?,r.get(4)?)),
            ).optional()?.ok_or_else(|| fail(Code::CONFLICT))?;
            let interactions = crate::mcp::interactions::pending(db, &thread)?;
            Ok((Run { run_id:id,thread_id:thread,status:"waiting_approval".to_owned(),latest_cut_id:None,approval_revision,goal,
                approval_soft_deadline:soft,approval_hard_deadline:hard,error_code:None }, approvals, interactions))
        }, move |(run, approvals, interactions)| {
            hub.invalidate("run", &run.thread_id);
            hub.focus(&run.thread_id, json!({"op":"focus.approval_state","run_id":run.run_id,"status":run.status,
                "latest_cut_id":null,"approval_revision":run.approval_revision,"pending_approvals":approvals,"pending_interactions":interactions,
                "approval_soft_deadline":run.approval_soft_deadline,"approval_hard_deadline":run.approval_hard_deadline,"error_code":null}));
        }).await?;
        current.deadline.send_replace(next);
        Ok(run)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep the approval response fences and effects together"
    )]
    pub async fn respond(&self, a: Approval) -> Result<Run> {
        require(
            a.expected_cut_id.is_none() && !self.cancel.is_cancelled(),
            Code::CONFLICT,
        )?;
        let app = self.app.upgrade().ok_or_else(|| fail(Code::CONFLICT))?;
        let mut pending = self.pending.lock().await;
        let current = pending
            .as_ref()
            .filter(|p| {
                !p.answer.is_closed()
                    && !p.revocation.is_cancelled()
                    && !p.generation.is_cancelled()
            })
            .ok_or_else(|| fail(Code::CONFLICT))?;
        if let Some(seconds) = a.extend_seconds {
            return self
                .extend(&app, current, a.expected_approval_revision, seconds)
                .await;
        }
        require(
            *current.deadline.borrow() > Instant::now()
                || matches!(a.decision, Some(Decision::Cancel)),
            Code::CONFLICT,
        )?;
        let choice = match (a.decision, a.entries) {
            (Some(decision), None) => decision,
            (None, Some(entries)) if entries.len() == 1 => {
                let entry = &entries[0];
                require(
                    entry.request_id == current.request_id
                        && entry.edited_arguments.is_none()
                        && entry.deny_reason.is_none(),
                    Code::UNPROCESSABLE_ENTITY,
                )?;
                match entry.decision {
                    ApprovalChoice::Approve => Decision::Approve,
                    ApprovalChoice::Deny => Decision::Deny,
                }
            }
            _ => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
        };
        let selected = match choice {
            Decision::Approve => Some(
                current
                    .options
                    .iter()
                    .find(|item| item.kind == "allow_once")
                    .or_else(|| {
                        current
                            .options
                            .iter()
                            .find(|item| item.kind == "allow_always")
                    })
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?
                    .id
                    .clone(),
            ),
            Decision::Deny => current
                .options
                .iter()
                .find(|item| item.kind == "reject_once")
                .map(|item| item.id.clone()),
            Decision::Answer(value) => Some(
                current
                    .options
                    .iter()
                    .find(|item| value.as_str() == Some(&item.id))
                    .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?
                    .id
                    .clone(),
            ),
            Decision::Cancel => None,
            Decision::Batch(_) => return Err(fail(Code::UNPROCESSABLE_ENTITY)),
        };
        let thread = self.thread.clone();
        let run = self.run.clone();
        let revision = a.expected_approval_revision;
        let epoch = self.epoch;
        let hub = app.hub.clone();
        let revocation = current.revocation.clone();
        let generation = current.generation.clone();
        let cancel = self.cancel.clone();
        let output = app.db.publish(move |tx| {
            require(!revocation.is_cancelled() && !cancel.is_cancelled() && !generation.is_cancelled(), Code::CONFLICT)?;
            require(tx.execute(
                "UPDATE runs SET status='running',pending_approvals_json=NULL,approval_soft_deadline=NULL,approval_hard_deadline=NULL
                 WHERE run_id=? AND thread_id=? AND writer_epoch=? AND status='waiting_approval'
                 AND approval_revision=? AND ended_at IS NULL",
                params![run,thread,epoch,revision],
            )? == 1, Code::CONFLICT)?;
            let interactions = crate::mcp::interactions::pending(tx, &thread)?;
            let goal = tx.query_row("SELECT goal_json FROM runs WHERE run_id=?", [&run], |r| crate::threads::json_field(r, 0, "null"))?;
            Ok((Run { run_id: run, thread_id: thread, approval_revision: revision, latest_cut_id: None, goal, status: "running".into(),
                approval_soft_deadline:None,approval_hard_deadline:None,error_code:None }, interactions))
        }, move |(run,interactions)| {
            hub.invalidate("run", &run.thread_id);
            hub.focus(&run.thread_id, json!({"op":"focus.approval_state","run_id":run.run_id, "status":run.status,
                "latest_cut_id":null,"approval_revision":run.approval_revision,"pending_approvals":[],"pending_interactions":interactions,
                "approval_soft_deadline":null,"approval_hard_deadline":null,"error_code":null}));
        }).await?;
        let current = pending
            .take()
            .expect("pending owner held through compare and swap");
        require(current.answer.send(selected).is_ok(), Code::CONFLICT)?;
        Ok(output.0)
    }
}

impl PromptCallbacks for AcpApprovalBroker {
    fn permission(&self, callback: Callback) -> BoxFuture<'_, Option<String>> {
        let generation = self.interaction();
        Box::pin(async move { self.ask(callback, generation).await.ok().flatten() })
    }

    fn dispatch(&self, _callback: Callback) -> BoxFuture<'_, Result<Value, CallbackError>> {
        Box::pin(async { Err(CallbackError::Unsupported) })
    }
}
