use crate::http::{App, Shared, fail, require};
use anyhow::Result;
use axum::http::StatusCode as Code;
use owlagent::{
    core::BoxFuture,
    harness::subagents::acp::{Callback, CallbackError, PromptCallbacks},
};
use owlagent_protocol::{Approval, Decision, Run};
use rusqlite::{OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};
use std::sync::{Arc, Weak};
use tokio::sync::{Mutex, oneshot};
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
}

struct Pending {
    options: Vec<OptionChoice>,
    answer: oneshot::Sender<Option<String>>,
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
        }
    }

    pub fn attach_display(&self, handle: crate::display::FlushHandle) {
        *self.display.lock().unwrap() = Some(handle);
    }

    async fn ask(&self, callback: Callback) -> Result<Option<String>> {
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
            || callback.admit(),
        )
        .await
    }

    pub(crate) async fn allow_file(
        &self,
        operation: &str,
        callback: &Callback,
        action: &str,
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
                || callback.admit(),
            )
            .await?
            .as_deref()
            == Some("allow"))
    }

    pub async fn question(
        &self,
        title: &str,
        admitted: impl FnOnce() -> bool + Send,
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
            admitted,
        )
        .await
    }

    async fn offer(
        &self,
        request_id: Value,
        tool_call_id: Option<&str>,
        target: &str,
        title: String,
        choices: Vec<OptionChoice>,
        admitted: impl FnOnce() -> bool + Send,
    ) -> Result<Option<String>> {
        if choices.is_empty() {
            return Ok(None);
        }
        let _queue = self.queue.lock().await;
        if !admitted() || self.cancel.is_cancelled() {
            return Ok(None);
        }
        let display = self.display.lock().unwrap().clone();
        if let Some(display) = display {
            display.flush().await?;
        }
        if self.cancel.is_cancelled() {
            return Ok(None);
        }
        let app = self.app.upgrade().ok_or_else(|| fail(Code::CONFLICT))?;
        let public = json!([{"request_id":request_id,"tool_call_id":tool_call_id,"target":target,"kind":"acp_permission","options":choices,"title":title}]);
        let (answer, read) = oneshot::channel();
        let mut pending = self.pending.lock().await;
        let thread = self.thread.clone();
        let run = self.run.clone();
        let epoch = self.epoch;
        let raw = public.to_string();
        let hub = app.hub.clone();
        app.db.publish(move |tx| {
            let revision = tx.query_row(
                "UPDATE runs SET status='waiting_approval',approval_revision=approval_revision+1,pending_approvals_json=?
                 WHERE run_id=? AND thread_id=? AND writer_epoch=? AND status='running' AND ended_at IS NULL
                 RETURNING approval_revision",
                params![raw,run,thread,epoch], |r| r.get::<_, u64>(0),
            ).optional()?.ok_or_else(|| fail(Code::CONFLICT))?;
            let interactions = crate::mcp::interactions::pending(tx, &thread)?;
            Ok((thread,run,revision,interactions))
        }, move |(thread,run,revision,interactions)| {
            hub.invalidate("run", thread);
            hub.focus(thread, json!({"op":"focus.approval_state", "run_id":run, "status":"waiting_approval",
                "latest_cut_id":null,"approval_revision":revision,"pending_approvals":public,"pending_interactions":interactions}));
        }).await?;
        *pending = Some(Pending {
            options: choices,
            answer,
        });
        drop(pending);
        tokio::select! {
            result = read => Ok(result.unwrap_or(None)),
            () = self.cancel.cancelled() => Ok(None),
        }
    }

    pub async fn respond(&self, a: Approval) -> Result<Run> {
        require(
            a.expected_cut_id.is_none() && !self.cancel.is_cancelled(),
            Code::CONFLICT,
        )?;
        let app = self.app.upgrade().ok_or_else(|| fail(Code::CONFLICT))?;
        let mut pending = self.pending.lock().await;
        let current = pending
            .as_ref()
            .filter(|p| !p.answer.is_closed())
            .ok_or_else(|| fail(Code::CONFLICT))?;
        let selected = match a.decision {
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
        let output = app.db.publish(move |tx| {
            require(tx.execute(
                "UPDATE runs SET status='running',pending_approvals_json=NULL
                 WHERE run_id=? AND thread_id=? AND writer_epoch=? AND status='waiting_approval'
                 AND approval_revision=? AND ended_at IS NULL",
                params![run,thread,epoch,revision],
            )? == 1, Code::CONFLICT)?;
            let interactions = crate::mcp::interactions::pending(tx, &thread)?;
            let goal = tx.query_row("SELECT goal_json FROM runs WHERE run_id=?", [&run], |r| crate::threads::json_field(r, 0, "null"))?;
            Ok((Run { run_id: run, thread_id: thread, approval_revision: revision, latest_cut_id: None, goal, status: "running".into() }, interactions))
        }, move |(run,interactions)| {
            hub.invalidate("run", &run.thread_id);
            hub.focus(&run.thread_id, json!({"op":"focus.approval_state","run_id":run.run_id, "status":run.status,
                "latest_cut_id":null,"approval_revision":run.approval_revision,"pending_approvals":[],"pending_interactions":interactions}));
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
        Box::pin(async move { self.ask(callback).await.ok().flatten() })
    }

    fn dispatch(&self, _callback: Callback) -> BoxFuture<'_, Result<Value, CallbackError>> {
        Box::pin(async { Err(CallbackError::Unsupported) })
    }
}
