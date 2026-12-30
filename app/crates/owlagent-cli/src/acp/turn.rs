use super::{CANCELED, Capabilities, Error, Rpc, Service, Wire, input, observe, session};
use futures_util::{StreamExt, future::join_all};
use owlagent_client::{Client, RealtimeSession};
use owlagent_protocol::{
    Approval, Decision, Frame, GoalStatus, InteractionAction, InteractionResponse, Run, RunMode,
    SideEvent, SidePrompt, StartRun, Steer, SteerMode, SteeringReceipt, ThreadRole,
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub(super) struct Cancellation {
    pub request: Value,
    cancel: CancellationToken,
    rpc: Arc<AtomicBool>,
}

impl Cancellation {
    pub fn cancel(&self, rpc: bool) {
        if rpc {
            self.rpc.store(true, Ordering::Release);
        }
        self.cancel.cancel();
    }
}

pub(super) struct Active {
    cancellation: Cancellation,
    settled: Arc<AtomicBool>,
    run: watch::Receiver<Option<Run>>,
    task: JoinHandle<()>,
}

impl Active {
    pub fn request(&self) -> &Value {
        &self.cancellation.request
    }
    pub fn cancel(&self, rpc: bool) {
        self.cancellation.cancel(rpc);
    }
    pub fn finished(&self) -> bool {
        self.settled.load(Ordering::Acquire) || self.task.is_finished()
    }
    pub async fn join(self) {
        let _ = self.task.await;
    }
}

struct Turn {
    ancestry: Vec<String>,
    client: Client,
    thread: String,
    request: Value,
    wire: Wire,
    cancel: CancellationToken,
    unattended: bool,
    caps: Capabilities,
    active: watch::Sender<Option<Run>>,
    abandoned: Mutex<Vec<String>>,
}

enum Prompt {
    Run {
        parts: Vec<input::Part>,
        goal: bool,
        reset_mode: bool,
    },
    Side(String),
    Status,
    Clear,
}

#[expect(
    clippy::too_many_lines,
    reason = "admit a prompt and establish its cancellation owner together"
)]
pub(super) async fn start(service: &mut Service, request: &Value, params: &Value) -> Rpc<()> {
    let thread = session::id(params)?;
    service.idle(thread)?;
    let scope = service
        .sessions
        .get(thread)
        .ok_or_else(Error::missing)?
        .clone();
    let mut parts = input::decode(&params["prompt"])?;
    let command = match parts.as_slice() {
        [input::Part::Text(text)] => text.trim(),
        _ => "",
    };
    let prompt = match command {
        "/status" => Prompt::Status,
        "/clear" => Prompt::Clear,
        "/goal" => {
            service.sessions.get_mut(thread).unwrap().goal = true;
            service
                .wire
                .update(
                    thread,
                    json!({"sessionUpdate":"current_mode_update","currentModeId":"goal"}),
                )
                .await?;
            return service.wire.reply(request, Ok(end())).await;
        }
        "/btw" => return Err(Error::invalid("/btw requires a question")),
        text if text.starts_with("/btw ") => Prompt::Side(text[5..].trim().to_owned()),
        text if text.starts_with("/goal ") => {
            parts = vec![input::Part::Text(text[6..].trim().to_owned())];
            Prompt::Run {
                parts,
                goal: true,
                reset_mode: scope.goal,
            }
        }
        _ => Prompt::Run {
            parts,
            goal: scope.goal,
            reset_mode: scope.goal,
        },
    };
    if matches!(
        &prompt,
        Prompt::Run {
            reset_mode: true,
            ..
        }
    ) {
        service.sessions.get_mut(thread).unwrap().goal = false;
    }
    let cancel = service.wire.disconnected.child_token();
    let cancellation = Cancellation {
        request: request.clone(),
        cancel: cancel.clone(),
        rpc: Arc::default(),
    };
    let request_cancel = cancellation.rpc.clone();
    let settled = Arc::new(AtomicBool::new(false));
    let settled_flag = settled.clone();
    service
        .wire
        .controls
        .lock()
        .unwrap()
        .insert(thread.to_owned(), cancellation.clone());
    let (active, run) = watch::channel(None);
    let turn = Turn {
        ancestry: service.ancestry.clone(),
        client: service.client.clone(),
        thread: thread.to_owned(),
        request: request.clone(),
        wire: service.wire.clone(),
        cancel: cancel.clone(),
        unattended: service.unattended,
        caps: service.caps,
        active,
        abandoned: Mutex::default(),
    };
    let task = tokio::spawn(async move {
        let result = turn.run(prompt, scope).await;
        turn.wire.controls.lock().unwrap().remove(&turn.thread);
        let result = if request_cancel.load(Ordering::Acquire) {
            Err(Error(CANCELED, "Request cancelled"))
        } else {
            result
        };
        settled_flag.store(true, Ordering::Release);
        let abandoned = std::mem::take(&mut *turn.abandoned.lock().unwrap());
        for id in abandoned {
            let _ = turn
                .wire
                .send_wait(
                    json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":id}}),
                )
                .await;
        }
        let _ = turn.wire.reply(&turn.request, result).await;
    });
    service.turns.insert(
        thread.to_owned(),
        Active {
            cancellation,
            settled,
            run,
            task,
        },
    );
    Ok(())
}

pub(super) async fn steer(service: &Service, params: &Value) -> Rpc {
    let thread = session::id(params)?;
    let ((Some(blocks), None) | (None, Some(blocks))) =
        (params.get("prompt"), params.get("content"))
    else {
        return Err(Error::invalid(
            "Steering requires exactly one of prompt or content",
        ));
    };
    if !service.sessions.contains_key(thread) {
        return Err(Error::missing());
    }
    let Some(turn) = service
        .turns
        .get(thread)
        .filter(|turn| !turn.cancellation.cancel.is_cancelled() && !turn.finished())
    else {
        return Ok(prompt_required());
    };
    let Some(run) = turn.run.borrow().clone() else {
        return Ok(prompt_required());
    };
    let parts = input::decode(blocks)?;
    let parts = input::upload(&service.client, thread, parts, &turn.cancellation.cancel).await?;
    if turn.cancellation.cancel.is_cancelled() {
        return Ok(prompt_required());
    }
    let request = Steer {
        submission_id: uuid::Uuid::new_v4().to_string(),
        input_id: uuid::Uuid::new_v4().to_string(),
        parts,
        mode: SteerMode::BestEffortPreempt,
        consume_draft_revision: None,
    };
    match service.client.steer(&run, &request).await {
        Ok(SteeringReceipt::Native { .. }) => Ok(steer_outcome("injected")),
        Ok(SteeringReceipt::Acp {
            acp_acknowledgement,
            ..
        }) => match owlagent_server::acp_scope::steering_outcome(&acp_acknowledgement) {
            Some("injected") => Ok(steer_outcome("injected")),
            None if acp_acknowledgement["accepted"] == true => Ok(steer_outcome("injected")),
            None if acp_acknowledgement["accepted"] == false => Ok(prompt_required()),
            Some("promptRequired") => Ok(prompt_required()),
            _ => Err(Error(-32603, "Peer did not confirm steering delivery")),
        },
        Err(_) => Err(Error(
            -32603,
            "Steering delivery is unconfirmed; do not retry automatically",
        )),
    }
}

fn prompt_required() -> Value {
    steer_outcome("promptRequired")
}
fn steer_outcome(outcome: &str) -> Value {
    json!({"outcome":outcome,"status":outcome})
}
fn reserved_run() -> String {
    format!("run_{}", uuid::Uuid::new_v4().simple())
}

fn question_schema(arguments: &Value) -> Value {
    let mut properties = json!({});
    if let Some(options) = arguments["options"]
        .as_array()
        .filter(|items| !items.is_empty())
    {
        properties["choices"] = json!({"type":"array", "items":{"type":"string","enum":options}, "uniqueItems":true,
            "minItems":arguments["min_selections"].as_u64().unwrap_or(0),
            "maxItems":arguments["max_selections"].as_u64().unwrap_or(32)});
    }
    if arguments["allow_free_form"] == true {
        properties["text"] = json!({"type":"string","maxLength":4096});
    }
    let mut schema = json!({"type":"object","properties":properties});
    if schema["properties"].get("choices").is_some() {
        if arguments["min_selections"].as_u64().unwrap_or(0) > 0 {
            schema["required"] = json!(["choices"]);
        }
    } else if schema["properties"].get("text").is_some() {
        schema["required"] = json!(["text"]);
    }
    schema
}

fn cancelled() -> Value {
    json!({"stopReason":"cancelled"})
}
fn end() -> Value {
    json!({"stopReason":"end_turn"})
}

struct Decisions {
    run: Run,
    approvals: Vec<Value>,
    interactions: Vec<Value>,
}

impl Turn {
    async fn run(&self, prompt: Prompt, scope: session::Session) -> Rpc {
        if self.cancel.is_cancelled() {
            return Ok(cancelled());
        }
        let thread = self.client.thread(&self.thread).await?;
        if thread.archived
            || thread.kind != owlagent_protocol::ThreadKind::Root
            || thread.role != ThreadRole::Ordinary
        {
            return Err(Error::missing());
        }
        match prompt {
            Prompt::Run {
                parts,
                goal,
                reset_mode,
            } => {
                if reset_mode {
                    self.wire
                        .update(
                            &self.thread,
                            json!({"sessionUpdate":"current_mode_update","currentModeId":"normal"}),
                        )
                        .await?;
                }
                let parts = input::upload(&self.client, &self.thread, parts, &self.cancel).await;
                if self.cancel.is_cancelled() {
                    return Ok(cancelled());
                }
                self.run_prompt(StartRun {
                    parts: parts?,
                    mode: goal.then_some(owlagent_protocol::RunMode::Goal),
                    workspace_roots_override: Some(scope.roots),
                    system_prompt_append: scope.append,
                    acp_ancestry: Some(self.ancestry.clone()),
                    ..StartRun::default()
                })
                .await
            }
            Prompt::Side(question) => self.side(question).await,
            Prompt::Status => {
                self.wire
                    .update(
                        &self.thread,
                        observe::chunk(
                            "agent_message_chunk",
                            "status",
                            &format!(
                                "Thread {} · Agent {} · {} messages pending",
                                self.thread, thread.config.agent_id, thread.pending_mailbox_count
                            ),
                        ),
                    )
                    .await?;
                Ok(end())
            }
            Prompt::Clear => {
                self.client.clear_context(&thread).await?;
                Ok(end())
            }
        }
    }

    async fn run_prompt(&self, input: StartRun) -> Rpc {
        let reserved = reserved_run();
        let mut ws = if input.mode == Some(RunMode::Goal) {
            self.client
                .realtime_for_goal(&self.thread, &reserved)
                .await?
        } else {
            self.client.realtime().await?
        };
        let result = self.on_focus(&mut ws, input, &reserved).await;
        let active = self.active.borrow().clone();
        if result.is_err()
            && let Some(run) = active
        {
            // Do not infer ownership from the current Thread slot on stream loss.
            let _ = self.cancel_run(&run).await;
        }
        ws.shutdown().await;
        result
    }

    async fn on_focus(&self, ws: &mut RealtimeSession, input: StartRun, reserved: &str) -> Rpc {
        ws.focus(Some(&self.thread))?;
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Ok(cancelled()),
                frame = ws.recv_terminal() => match frame? {
                    Frame::Ready { .. } => break,
                    Frame::Snapshot { active_run:Some(_), .. } => return Err(Error::busy()),
                    Frame::Reset { .. } => return Err(Error::output_lost()),
                    _ => (),
                },
            }
        }
        if self.cancel.is_cancelled() {
            return Ok(cancelled());
        }
        // Once dispatched, hold the admission future even after cancellation. It
        // supplies the only authority to cancel the correctly admitted Run.
        let run = self
            .reconcile(
                reserved,
                self.client
                    .admit_owned(&self.thread, &input, reserved)
                    .await,
            )
            .await?;
        self.observe(ws, run).await
    }

    async fn reconcile(&self, reserved: &str, response: anyhow::Result<Run>) -> Rpc<Run> {
        match response {
            Ok(run) => Ok(run),
            Err(error) => match self.client.lookup_run(&self.thread, reserved).await {
                Ok(Some(run)) => Ok(run),
                _ => Err(error.into()),
            },
        }
    }

    async fn cancel_run(&self, run: &Run) -> Rpc<Option<Run>> {
        let reserved = reserved_run();
        match self.client.cancel_owned(run, &reserved).await {
            Ok(receipt) => Ok(receipt.successor),
            Err(error) => self.reconcile(&reserved, Err(error)).await.map(Some),
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one serial owner advances the Run and cancellation fences"
    )]
    async fn observe(&self, ws: &mut RealtimeSession, mut run: Run) -> Rpc {
        let goal = run
            .goal
            .as_ref()
            .and_then(|goal| goal.prompt_run_id.as_ref())
            .filter(|id| **id == run.run_id)
            .cloned();
        let mut projection = observe::Projection::default();
        let mut interact = HashSet::new();
        let mut cancel_sent = false;
        let mut cancel_accepted = false;
        let mut closing = false;
        let mut rejected = false;
        let mut reconnect = ws.reconnecting();
        let mut deadline = None;
        self.active.send_replace(Some(run.clone()));
        loop {
            if self.cancel.is_cancelled() && deadline.is_none() {
                deadline = Some(tokio::time::Instant::now() + Duration::from_secs(30));
            }
            let frame = tokio::select! {
                biased;
                () = self.cancel.cancelled(), if !cancel_sent && !closing => {
                    cancel_sent = true;
                    if let Ok(successor) = self.cancel_run(&run).await {
                        cancel_accepted = true;
                        if let Some(successor) = successor {
                            run = successor;
                            self.active.send_replace(Some(run.clone()));
                            closing = true;
                        }
                    }
                    continue;
                }
                () = async { tokio::time::sleep_until(deadline.unwrap()).await }, if deadline.is_some() => {
                    return Err(Error(-32603, "Daemon cancellation settlement was not observed"));
                }
                _ = reconnect.changed() => return Err(Error::output_lost()),
                frame = ws.recv_terminal() => frame?,
            };
            match frame {
                // A same-connection Ready can finish replay after lag; only a gap
                // or a replacement snapshot invalidates the output already sent to ACP.
                Frame::Reset { .. } | Frame::Snapshot { .. } => return Err(Error::output_lost()),
                Frame::Event {
                    run_id,
                    position,
                    event,
                    ..
                } if run_id == run.run_id => {
                    tokio::select! {
                        biased;
                        () = self.cancel.cancelled() => (),
                        result = projection.event(&self.wire, &self.thread, &position, &event) => result?,
                    }
                }
                Frame::ApprovalState {
                    run_id,
                    status,
                    latest_cut_id,
                    approval_revision,
                    pending_approvals,
                    pending_interactions,
                    ..
                } if run_id == run.run_id => {
                    run.status = status;
                    run.latest_cut_id = latest_cut_id;
                    run.approval_revision = approval_revision;
                    self.active.send_replace(Some(run.clone()));
                    match run.status.as_str() {
                        "completed" | "cancelled" => {
                            if let Some(owner) = &goal
                                && run.status == "completed"
                                && let Some(next) = self.advance_goal(&run, owner).await?
                            {
                                projection.next_run();
                                interact.clear();
                                run = next;
                                self.active.send_replace(Some(run.clone()));
                                cancel_sent = false;
                                continue;
                            }
                            return if rejected {
                                Err(Error(-32603, "Unattended turn requires interaction"))
                            } else if self.cancel.is_cancelled() || run.status == "cancelled" {
                                Ok(cancelled())
                            } else {
                                Ok(end())
                            };
                        }
                        "preparing" | "running" | "waiting_approval" => (),
                        "failed" | "provider_suspended"
                            if self.cancel.is_cancelled() && cancel_accepted && !closing =>
                        {
                            return Ok(cancelled());
                        }
                        _ => return Err(Error(-32603, "Daemon Run failed or suspended")),
                    }
                    let mut decisions = Decisions {
                        run: run.clone(),
                        approvals: pending_approvals,
                        interactions: pending_interactions
                            .into_iter()
                            .filter(|entry| entry["run_id"] == run.run_id)
                            .collect(),
                    };
                    for approval in &mut decisions.approvals {
                        if let Some(tool) = approval["request_id"]
                            .as_str()
                            .and_then(|id| projection.interrupt_tools.get(id))
                        {
                            approval["_toolCallId"] = json!(tool);
                        }
                    }
                    if !decisions.interactions.is_empty() && self.unattended {
                        rejected = true;
                        self.cancel.cancel();
                    }
                    if !self.cancel.is_cancelled() {
                        self.interactions(&decisions.interactions, &mut interact, goal.as_deref())
                            .await?;
                    }
                    if decisions.run.status != "waiting_approval" {
                        continue;
                    }
                    if decisions.approvals.is_empty() {
                        return Err(Error::output_lost());
                    }
                    if self.unattended {
                        rejected = true;
                        self.cancel.cancel();
                    }
                    let mut decision = if self.cancel.is_cancelled() {
                        Decision::Cancel
                    } else {
                        self.permission(&decisions).await
                    };
                    if self.cancel.is_cancelled() {
                        decision = Decision::Cancel;
                    }
                    let cancelling =
                        matches!(decision, Decision::Cancel) && self.cancel.is_cancelled();
                    let native = run.latest_cut_id.is_some();
                    if cancelling && !native {
                        if !cancel_sent {
                            cancel_accepted = self.cancel_run(&run).await.is_ok();
                            cancel_sent = true;
                        }
                        continue;
                    }
                    let approval = Approval {
                        expected_cut_id: run.latest_cut_id.clone(),
                        expected_approval_revision: run.approval_revision,
                        decision,
                    };
                    let reserved = reserved_run();
                    let response = self.client.approve_owned(&run, &approval, &reserved).await;
                    let next = self.reconcile(&reserved, response).await?;
                    if next.run_id != run.run_id {
                        projection.next_run();
                        closing = cancelling;
                        cancel_accepted = cancelling;
                        cancel_sent = false;
                    }
                    run = next;
                    self.active.send_replace(Some(run.clone()));
                }
                _ => (),
            }
        }
    }

    async fn advance_goal(&self, run: &Run, owner: &str) -> Rpc<Option<Run>> {
        let settled = self
            .client
            .lookup_run(&self.thread, &run.run_id)
            .await?
            .ok_or_else(Error::output_lost)?;
        let goal = settled
            .goal
            .as_ref()
            .filter(|goal| goal.prompt_run_id.as_deref() == Some(owner))
            .ok_or_else(Error::output_lost)?;
        if goal.status != GoalStatus::Waiting {
            return Ok(None);
        }
        if self.cancel.is_cancelled() {
            self.cancel_run(&settled).await?;
            return Ok(None);
        }
        let reserved = reserved_run();
        let next = self
            .reconcile(
                &reserved,
                self.client
                    .admit_owned(
                        &self.thread,
                        &StartRun {
                            goal_predecessor: Some(run.run_id.clone()),
                            ..StartRun::default()
                        },
                        &reserved,
                    )
                    .await,
            )
            .await?;
        Ok(Some(next))
    }

    async fn permission(&self, state: &Decisions) -> Decision {
        if state.approvals[0]["kind"] == "acp_permission" {
            let approval = &state.approvals[0];
            let options: Vec<_> = approval["options"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|choice| {
                    let id = choice["id"].as_str()?;
                    let kind = choice["kind"].as_str()?;
                    matches!(kind, "allow_once" | "reject_once")
                        .then(|| json!({"optionId":id,"kind":kind,"name":choice["name"]}))
                })
                .collect();
            let selected = self
                .ask_permission(
                    approval["tool_call_id"]
                        .as_str()
                        .or_else(|| approval["request_id"].as_str())
                        .unwrap_or_default(),
                    approval["title"].as_str().unwrap_or("Tool permission"),
                    &options,
                )
                .await;
            return selected.map_or(Decision::Cancel, |id| Decision::Answer(Value::String(id)));
        }
        if state.approvals.len() == 1
            && let Some(question) = state.approvals[0]["kind"].get("external_result")
        {
            let fields = &question["arguments"];
            let Some(message) = fields["question"].as_str() else {
                return Decision::Cancel;
            };
            let schema = question_schema(fields);
            let response = self
                .elicit(
                    json!({"mode":"form","message":message,"requestedSchema":schema}),
                    self.caps.form,
                )
                .await;
            return if matches!(response.action, InteractionAction::Accept) {
                response.content.map_or(Decision::Cancel, Decision::Answer)
            } else {
                Decision::Cancel
            };
        }
        if state
            .approvals
            .iter()
            .any(|approval| approval["kind"].get("approval").is_none())
        {
            return Decision::Cancel;
        }
        let options = vec![
            json!({"optionId":"allow","kind":"allow_once","name":"Allow once"}),
            json!({"optionId":"deny","kind":"reject_once","name":"Deny"}),
        ];
        let pending = state.approvals.iter().map(|approval| async {
            let id = approval["request_id"].as_str().unwrap_or_default();
            let target = approval["target"]
                .as_str()
                .or_else(|| approval["target"]["qualified_name"].as_str())
                .unwrap_or("Tool permission");
            let tool = approval["_toolCallId"].as_str().unwrap_or(id);
            let allow = if approval["kind"].get("approval").is_some() {
                self.ask_permission(tool, target, &options).await.as_deref() == Some("allow")
            } else {
                false
            };
            (id.to_owned(), allow)
        });
        Decision::Batch(join_all(pending).await.into_iter().collect())
    }

    async fn ask_permission(&self, tool: &str, title: &str, options: &[Value]) -> Option<String> {
        if options.is_empty() {
            return None;
        }
        let response = self
            .wire
            .callback(
                "session/request_permission",
                json!({"sessionId":self.thread,
            "toolCall":{"toolCallId":tool,"title":title,"status":"pending"},"options":options}),
                &self.cancel,
                &self.abandoned,
            )
            .await?;
        let choice = &response["outcome"];
        let id = choice["optionId"].as_str()?;
        (choice["outcome"] == "selected" && options.iter().any(|option| option["optionId"] == id))
            .then(|| id.to_owned())
    }

    async fn elicit(&self, mut request: Value, supported: bool) -> InteractionResponse {
        request["sessionId"] = json!(self.thread);
        let response = if supported {
            self.wire
                .callback("elicitation/create", request, &self.cancel, &self.abandoned)
                .await
        } else {
            None
        };
        match response {
            Some(value) if !self.cancel.is_cancelled() => InteractionResponse {
                action: match value["action"].as_str() {
                    Some("accept") => InteractionAction::Accept,
                    Some("decline") => InteractionAction::Decline,
                    _ => InteractionAction::Cancel,
                },
                content: value.get("content").cloned(),
            },
            _ => InteractionResponse {
                action: InteractionAction::Cancel,
                content: None,
            },
        }
    }

    async fn interactions(
        &self,
        pending: &[Value],
        seen: &mut HashSet<String>,
        goal: Option<&str>,
    ) -> Rpc<()> {
        for entry in pending {
            let Some(id) = entry["interaction_id"].as_str() else {
                return Err(Error::output_lost());
            };
            if !seen.insert(id.to_owned()) {
                continue;
            }
            let form = &entry["prompt"];
            let (request, supported) = match form["kind"].as_str() {
                Some("form") => (
                    json!({"mode":"form","message":entry["message"],"requestedSchema":form["schema"]}),
                    self.caps.form,
                ),
                Some("url") => (
                    json!({"mode":"url","message":entry["message"],"url":form["url"],"elicitationId":id}),
                    self.caps.url,
                ),
                _ => return Err(Error::output_lost()),
            };
            let answer = self.elicit(request, supported).await;
            if self.cancel.is_cancelled() {
                break;
            }
            if let Some(root) = goal {
                self.client
                    .respond_to_owned_interaction(&self.thread, id, &answer, root)
                    .await?;
            } else {
                self.client
                    .respond_to_interaction(&self.thread, id, &answer)
                    .await?;
            }
        }
        Ok(())
    }

    async fn side(&self, question: String) -> Rpc {
        let id = uuid::Uuid::new_v4().to_string();
        let prompt = SidePrompt {
            question,
            request_id: Some(id.clone()),
            acp_ancestry: Some(self.ancestry.clone()),
        };
        let stream = self.client.side_stream(&self.thread, prompt);
        tokio::pin!(stream);
        let body = tokio::select! {
            biased;
            () = self.cancel.cancelled() => {
                self.client.cancel_side_request(&self.thread, id).await?;
                return Ok(cancelled());
            }
            stream = &mut stream => stream?,
        };
        tokio::pin!(body);
        let mut cancelling = false;
        loop {
            let event = tokio::select! {
                biased;
                () = self.cancel.cancelled(), if !cancelling => {
                    self.client.cancel_side_request(&self.thread, id.clone()).await?;
                    cancelling = true;
                    continue;
                }
                item = body.next() => item.ok_or_else(Error::output_lost)??,
            };
            match event {
                SideEvent::Text { delta } if !cancelling => {
                    let update = self.wire.update(
                        &self.thread,
                        observe::chunk("agent_message_chunk", &id, &delta),
                    );
                    tokio::select! {
                        biased;
                        () = self.cancel.cancelled() => (),
                        result = update => result?,
                    }
                }
                SideEvent::Text { .. } => (),
                SideEvent::Done if !cancelling => return Ok(end()),
                SideEvent::Done | SideEvent::Cancelled => return Ok(cancelled()),
                SideEvent::Failed { .. } => return Err(Error(-32603, "Daemon side chat failed")),
            }
        }
    }
}
