//! Drive one ACP prompt and project root observations and steering into durable display.
use super::{AcpApprovalBroker, Plan, pool::Peer};
use crate::{
    acp_bridge::{self as bridge, Dispatcher},
    acp_environment::{FileHost, Workspace},
    display::DisplaySink,
    http::{Shared, fail},
};
use anyhow::Result;
use axum::http::StatusCode as Code;
use futures_util::{StreamExt, stream::FuturesUnordered};
use owlagent::{
    harness::subagents::acp::{
        AcpError, Observation, ObservedSession, Prompt, PromptControls, Steer as PeerSteer,
        SteeringEvidence, StopReason,
    },
    stream_protocol::{
        acp::AcpRunStream,
        wire::{BaseEvent, Event},
    },
};
use rusqlite::params;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SetupStop {
    #[error("ACP setup cancelled")]
    Cancelled,
    #[error("ACP setup reached the Run deadline")]
    Deadline,
}

pub(super) struct AcpWindow {
    pub(super) deadline: tokio::time::Instant,
    pub(super) cancel: CancellationToken,
}

impl AcpWindow {
    pub(super) fn remaining(&self) -> Result<Duration> {
        if self.cancel.is_cancelled() {
            return Err(SetupStop::Cancelled.into());
        }
        self.deadline
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| SetupStop::Deadline.into())
    }

    pub(super) async fn wait<T>(
        &self,
        future: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        self.remaining()?;
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(SetupStop::Cancelled.into()),
            () = tokio::time::sleep_until(self.deadline) => Err(SetupStop::Deadline.into()),
            result = future => result,
        }
    }
}

#[derive(Clone)]
pub struct Steer(mpsc::Sender<SteeringOffer>);

struct SteeringOffer {
    content: Vec<Value>,
    text: Option<crate::display::UserInput>,
    submission: String,
    reply: oneshot::Sender<Result<Option<Value>>>,
}

pub struct SteeringOffers {
    peer: PeerSteer,
    receive: mpsc::Receiver<SteeringOffer>,
}

impl SteeringOffers {
    fn reject_buffered(receive: &mut mpsc::Receiver<SteeringOffer>) {
        receive.close();
        // Only buffered offers are known not to have reached the peer. Offers
        // already handed to the SDK keep its acknowledgement/uncertainty semantics.
        while let Ok(offer) = receive.try_recv() {
            let _ = offer.reply.send(Ok(None));
        }
    }
}

impl Drop for SteeringOffers {
    fn drop(&mut self) {
        Self::reject_buffered(&mut self.receive);
    }
}

impl Steer {
    pub fn channel(peer: PeerSteer) -> (Self, SteeringOffers) {
        let (send, receive) = mpsc::channel(1);
        (Self(send), SteeringOffers { peer, receive })
    }

    pub async fn send(
        &self,
        content: Vec<Value>,
        text: Option<crate::display::UserInput>,
        submission: String,
    ) -> Result<Option<Value>> {
        let (reply, answer) = oneshot::channel();
        if self
            .0
            .try_send(SteeringOffer {
                content,
                text,
                submission,
                reply,
            })
            .is_err()
        {
            return Ok(None);
        }
        answer.await.map_err(|_| fail(Code::CONFLICT))?
    }
}

pub struct Turn {
    pub plan: Plan,
    pub scope: owlagent::HistoryScope,
    pub run: owlagent::RunId,
    pub epoch: u64,
    pub content: Vec<Value>,
    pub initial: Option<crate::display::UserInput>,
    pub controls: PromptControls,
    pub steering: SteeringOffers,
    pub broker: Arc<AcpApprovalBroker>,
    pub cancel: CancellationToken,
    pub child_limits: Option<owlagent::harness::subagents::PlanLimits>,
    pub(crate) workspace: Option<Workspace>,
    pub allow_silent: bool,
    pub inbox_reminder: bool,
    pub goal_active: bool,
}

impl Turn {
    #[expect(
        clippy::too_many_lines,
        reason = "one ACP prompt keeps transport, approval and display lifetimes together"
    )]
    pub async fn drive(
        self,
        app: &Shared,
    ) -> Result<(StopReason, String, Option<crate::goal::Marker>, bool)> {
        let _cancel_on_exit = self.cancel.clone().drop_guard();
        let thread = self.scope.thread_id.as_str().to_owned();
        let run = self.run.as_str().to_owned();
        let budget = self
            .child_limits
            .as_ref()
            .and_then(|limits| limits.wall_time)
            .unwrap_or(Duration::from_hours(1))
            .min(Duration::from_hours(1));
        let window = AcpWindow {
            deadline: tokio::time::Instant::now() + budget,
            cancel: self.cancel.clone(),
        };
        let mut sink = DisplaySink::new(app, &self.scope, &self.run);
        let (mut initial_stream, start) = AcpRunStream::start(
            thread.clone(),
            run.clone(),
            String::new(),
            String::new(),
            0,
            None,
        );
        let projecting = sink
            .write(app, vec![start], &[], Vec::new(), self.initial.as_ref())
            .await
            .is_ok();
        if !projecting {
            sink.reset(app);
        }
        let setup = async {
            let existing = window.wait(self.plan.existing(app)).await?;
            self.plan.connect(app, existing, Some(&window)).await
        }
        .await;
        let mut peer = match setup {
            Ok(peer) => peer,
            Err(error) => {
                if projecting {
                    setup_error(app, &mut sink, &mut initial_stream, &error).await;
                }
                return Err(error);
            }
        };
        let mut started_prompt = false;
        let mut restored_options = true;
        let result = match window
            .wait(self.plan.configure(app, &run, self.epoch, &mut peer))
            .await
        {
            Ok((session, prompt_options)) => {
                async {
                    let mut surface = self.plan.surface;
                    if let Some(limits) = self.child_limits {
                        surface.network = surface.network.min(limits.private_network_access);
                    }
                    let mut content = self.content;
                    let mut memory_delivery = None;
                    let (tool_activities, activities) = mpsc::channel(64);
                    let prompt_bridge = window
                        .wait(async {
                            if surface.specs().is_empty() {
                                return Ok(None);
                            }
                            if surface.file_memory && peer.file_memory.is_none() {
                                peer.file_memory = Some(
                                    crate::acp_memory::Session::open(
                                        app,
                                        &thread,
                                        self.plan.project_id.as_deref(),
                                        &session,
                                    )
                                    .await?,
                                );
                            }
                            let memory = if surface.file_memory {
                                peer.file_memory.clone()
                            } else {
                                None
                            };
                            let dispatcher = Arc::new(Dispatcher {
                                app: app.clone(),
                                db: app.db.clone(),
                                thread: thread.clone(),
                                writer: run.clone(),
                                epoch: self.epoch,
                                identity: owlagent::RunIdentity {
                                    history: self.scope.clone(),
                                    run_id: self.run.clone(),
                                    principal: "owner".into(),
                                },
                                execution: surface.execution,
                                tool_activities,
                                run_cancel: self.cancel.clone(),
                                browser_keys: self.plan.browser_keys.clone(),
                                memory,
                                peer: session.clone(),
                                broker: self.broker.clone(),
                                network: surface.network,
                                bot_reports: surface
                                    .collaboration
                                    .is_some_and(|access| access.bot_reports),
                                web: if surface.web {
                                    Some(crate::native_web::ServerWebProvider::bind(app, None)?)
                                } else {
                                    None
                                },
                            });
                            if let Some(memory) = &dispatcher.memory {
                                let (memory_blocks, cursors) = memory.context().await?;
                                content.splice(0..0, memory_blocks);
                                memory_delivery = Some((dispatcher.memory_fence(), cursors));
                            }
                            Ok(Some(bridge::prompt_bridge(
                                surface,
                                dispatcher,
                                peer.bridge.as_ref(),
                            )?))
                        })
                        .await?;
                    let previous_options = window
                        .wait(Plan::apply_run_options(&mut peer, &prompt_options))
                        .await?;
                    let (observations, receiver) = mpsc::channel(64);
                    let (flush, flushes) = crate::display::FlushHandle::channel();
                    self.broker.attach_display(flush, window.deadline);
                    let (callbacks, file_host) = if let Some(workspace) = self.workspace {
                        let (environment, callbacks, host) = workspace.open(FileHost::new(
                            app,
                            self.broker.clone(),
                            thread.clone(),
                            run.clone(),
                            self.epoch,
                            self.cancel.clone(),
                        ));
                        peer.environment = Some(environment);
                        (callbacks, Some(host))
                    } else {
                        (
                            self.broker.clone()
                                as Arc<dyn owlagent::harness::subagents::acp::PromptCallbacks>,
                            None,
                        )
                    };
                    let host_server = (prompt_bridge.is_some() && peer.bridge.is_some())
                        .then(|| bridge::SERVER.to_owned());
                    let goal_offer = if self.goal_active {
                        crate::goal::offer(app, &thread, &run, true).await?
                    } else {
                        None
                    };
                    if let Some(guidance) = &goal_offer {
                        content.push(json!({"type":"text","text":guidance.text}));
                    }
                    peer.client.check_prompt(&content)?;
                    let timeout = window.remaining()?;
                    let cancel = self.cancel.clone();
                    let dispatch_run = run.clone();
                    app.db
                        .write(move |db| {
                            if cancel.is_cancelled() {
                                return Err(SetupStop::Cancelled.into());
                            }
                            crate::http::require(
                            db.execute(
                                "UPDATE runs SET dispatched=1,goal_boundary_json=goal_json WHERE run_id=? AND ended_at IS NULL",
                                [&dispatch_run],
                            )? == 1,
                            Code::CONFLICT,
                        )
                        })
                        .await?;
                    let mut observed_prompt = false;
                    let prompt = Prompt {
                        content,
                        timeout,
                        callbacks: Some(callbacks),
                        bridge: prompt_bridge,
                        observations,
                    };
                    let model = effective_model(peer.client.config_options());
                    let observe = observe(
                        app,
                        &mut sink,
                        receiver,
                        flushes,
                        activities,
                        Some(&self.broker),
                        self.steering,
                        thread,
                        run.clone(),
                        session,
                        model,
                        projecting,
                        host_server,
                        self.allow_silent,
                        self.inbox_reminder,
                        &mut observed_prompt,
                    );
                    let prompt = async {
                        if self.cancel.is_cancelled() {
                            return Ok(StopReason::Cancelled);
                        }
                        started_prompt = true;
                        let mut controls = self.controls;
                        // Forward cancellation only after the first poll has passed the
                        // SDK's silent pre-dispatch cancellation check.
                        let cancel = CancellationToken::new();
                        controls.cancellation = cancel.clone();
                        let turn = peer.client.prompt(prompt, controls);
                        tokio::pin!(turn);
                        let result = tokio::select! {
                            biased;
                            result = &mut turn => result,
                            () = self.cancel.cancelled() => {
                                cancel.cancel();
                                turn.await
                            }
                        };
                        self.broker.advance_interaction(false);
                        result
                    };
                    let (result, (stream, answer, marker, supports_compact, quiet)) =
                        tokio::join!(prompt, observe);
                    if !started_prompt || matches!(&result, Err(AcpError::Unsupported | AcpError::Setup)) {
                        clear_unsent_dispatch(app, run.clone()).await?;
                    }
                    // A successful non-cancelled reply or a prompt-bound observation proves delivery.
                    if let Some(guidance) = goal_offer
                        && (observed_prompt
                            || result.as_ref().is_ok_and(|reason| {
                                *reason != StopReason::Cancelled || !self.cancel.is_cancelled()
                            }))
                    {
                        let run = run.clone();
                        app.db.write(move |db| crate::goal::record_delivery(db, &run, guidance.offered)).await?;
                    }
                    // Updates alone do not prove that an interrupted peer retained the input.
                    if let Some((source, count)) = self.initial.as_ref().and_then(|input| input.source.clone())
                        && result.as_ref().is_ok_and(|reason| *reason != StopReason::Cancelled || !self.cancel.is_cancelled())
                    {
                        let run = run.clone();
                        app.db.write(move |db| crate::runs::pending::select_acp(db, &run, &source, count)).await?;
                    }
                    if let Some(supports_compact) = supports_compact {
                        peer.supports_compact = supports_compact;
                    }
                    if result
                        .as_ref()
                        .is_ok_and(|reason| *reason != StopReason::Cancelled)
                        && let Some((fence, cursors)) = memory_delivery
                    {
                        let _ = crate::acp_memory::record_context_delivery(fence, cursors).await;
                    }
                    // The SDK finishes callbacks before returning a successful prompt.
                    // Failed prompts keep the session on the retiring peer until SDK cleanup.
                    if !previous_options.is_empty() {
                        restored_options = result
                            .as_ref()
                            .is_ok_and(|reason| *reason != StopReason::Cancelled)
                            && window
                                .wait(Plan::set_options(&mut peer, &previous_options))
                                .await
                                .is_ok();
                    }
                    let result = match result {
                        Ok(reason) => peer.close_environment().await.and_then(|()| {
                            if let Some(host) = file_host {
                                host.verify()?;
                            }
                            Ok(reason)
                        }),
                        Err(error) => Err(error.into()),
                    };
                    if let Some((mut stream, mut messages)) = stream {
                        let frames = match result {
                            Ok(reason) => stream.finish(reason).unwrap_or_default(),
                            Err(_) => vec![Event::RunError {
                                header: BaseEvent::default(),
                                message: "ACP prompt outcome unknown".into(),
                                code: Some("acp_unknown".into()),
                                usage: None,
                            }],
                        };
                        if sink
                            .write(app, messages.project(frames), &[], Vec::new(), None)
                            .await
                            .is_err()
                        {
                            sink.reset(app);
                        }
                    }
                    result.map(|reason| (reason, answer, marker, quiet))
                }
                .await
            }
            Err(err) => Err(err),
        };
        if projecting
            && !started_prompt
            && let Err(error) = &result
        {
            setup_error(app, &mut sink, &mut initial_stream, error).await;
        }
        if result
            .as_ref()
            .is_ok_and(|(reason, _, _, _)| *reason != StopReason::Cancelled)
            && !self.cancel.is_cancelled()
            && restored_options
        {
            app.acp.put(peer, self.plan.generation).await;
        } else {
            self.cancel.cancel();
            app.acp.retire(peer).await;
        }
        result
    }
}

// Clear only when local evidence proves that no prompt reached the transport.
async fn clear_unsent_dispatch(app: &Shared, run: String) -> Result<()> {
    app.db.write(move |db| {
        db.execute("UPDATE runs SET dispatched=0,goal_boundary_json=NULL WHERE run_id=? AND ended_at IS NULL", [&run])?;
        Ok(())
    }).await
}

async fn setup_error(
    app: &Shared,
    sink: &mut DisplaySink,
    stream: &mut AcpRunStream,
    error: &anyhow::Error,
) {
    let frames = match error.downcast_ref::<SetupStop>() {
        Some(SetupStop::Cancelled) => stream.finish(StopReason::Cancelled).unwrap_or_default(),
        stopped => vec![Event::RunError {
            header: BaseEvent::default(),
            message: if stopped.is_some() {
                "ACP setup reached the Run deadline"
            } else {
                "ACP peer unavailable"
            }
            .into(),
            code: Some(
                if stopped.is_some() {
                    "acp_deadline"
                } else {
                    "acp_unavailable"
                }
                .into(),
            ),
            usage: None,
        }],
    };
    if sink
        .write(app, frames, &[], Vec::new(), None)
        .await
        .is_err()
    {
        sink.reset(app);
    }
}

// The SDK groups successive chunks under the same assistant ID. A steering acknowledgement is
// an application display boundary; split only that root message, without changing peer ownership.
#[derive(Default)]
struct AssistantMessages(Option<AssistantMessage>);

struct AssistantMessage {
    original: String,
    displayed: String,
    header: BaseEvent,
    part: u64,
    open: bool,
}

impl AssistantMessages {
    fn interrupt(&mut self) -> Vec<Event> {
        let Some(text) = self.0.as_mut().filter(|text| text.open) else {
            return vec![];
        };
        text.open = false;
        vec![Event::TextMessageEnd {
            header: text.header.clone(),
            subagent_run_id: None,
            message_id: text.displayed.clone(),
        }]
    }

    fn project(&mut self, frames: Vec<Event>) -> Vec<Event> {
        let mut display = Vec::with_capacity(frames.len());
        for mut frame in frames {
            match &mut frame {
                Event::TextMessageStart {
                    header,
                    subagent_run_id: None,
                    message_id,
                    ..
                } => {
                    self.0 = Some(AssistantMessage {
                        original: message_id.clone(),
                        displayed: message_id.clone(),
                        header: header.clone(),
                        part: 0,
                        open: true,
                    });
                }
                Event::TextMessageContent {
                    subagent_run_id: None,
                    message_id,
                    ..
                } if let Some(text) =
                    self.0.as_mut().filter(|text| text.original == *message_id) =>
                {
                    if !text.open {
                        text.part += 1;
                        text.displayed = format!("{}:steer:{}", text.original, text.part);
                        text.open = true;
                        display.push(Event::TextMessageStart {
                            header: text.header.clone(),
                            subagent_run_id: None,
                            message_id: text.displayed.clone(),
                            role: None,
                            name: None,
                        });
                    }
                    message_id.clone_from(&text.displayed);
                }
                Event::TextMessageEnd {
                    subagent_run_id: None,
                    message_id,
                    ..
                } if self
                    .0
                    .as_ref()
                    .is_some_and(|text| text.original == *message_id) =>
                {
                    let text = self.0.take().expect("tracked root text");
                    if !text.open {
                        continue;
                    }
                    *message_id = text.displayed;
                }
                _ => (),
            }
            display.push(frame);
        }
        display
    }
}

fn is_root(item: &Observation, session: &str) -> bool {
    item.session_id == session && item.session == ObservedSession::Root
}

pub(super) fn root_text<'a>(item: &'a Observation, session: &str) -> Option<&'a str> {
    if is_root(item, session)
        && item.update["sessionUpdate"] == "agent_message_chunk"
        && item.update["content"]["type"] == "text"
    {
        item.update["content"]["text"].as_str()
    } else {
        None
    }
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "the projection driver owns a single scoped ACP observation stream"
)]
async fn observe(
    app: &Shared,
    sink: &mut DisplaySink,
    mut receive: mpsc::Receiver<Observation>,
    mut flushes: mpsc::Receiver<oneshot::Sender<()>>,
    mut activities: mpsc::Receiver<Value>,
    broker: Option<&AcpApprovalBroker>,
    mut steering: SteeringOffers,
    thread: String,
    run: String,
    session: String,
    mut model: Option<String>,
    mut projecting: bool,
    host_server: Option<String>,
    allow_silent: bool,
    mut inbox_reminder: bool,
    observed_prompt: &mut bool,
) -> (
    Option<(AcpRunStream, AssistantMessages)>,
    String,
    Option<crate::goal::Marker>,
    Option<bool>,
    bool,
) {
    let mut quiet = false;
    let mut stream = None;
    let mut supports_compact = None;
    let mut messages = AssistantMessages::default();
    let mut answer = String::new();
    let mut remaining = 8_192usize;
    let mut tail = crate::goal::Tail::default();
    let mut pending =
        FuturesUnordered::<owlagent::BoxFuture<'_, (SteeringOffer, SteeringEvidence)>>::new();
    let mut observing = true;
    let mut offering = true;
    let mut flush_open = true;
    let mut activities_open = true;
    let mut flush = None::<(usize, oneshot::Sender<()>)>;
    let mut prefix = allow_silent.then(|| (String::new(), Vec::<Observation>::new()));
    let timer = tokio::time::sleep(Duration::from_mins(10));
    tokio::pin!(timer);
    let mut reminder = None;
    while observing || !pending.is_empty() {
        let ready = if let Some((remaining, _)) = &mut flush {
            // A visible permission ends the silent prefix. Drain only the observations
            // already queued at the barrier; later peer output cannot delay its ACK.
            if let Some((_, buffered)) = prefix.take() {
                buffered
            } else if *remaining != 0 {
                *remaining -= 1;
                vec![receive.try_recv().expect("frozen observation prefix")]
            } else {
                let (_, ack) = flush.take().expect("active flush barrier");
                if projecting && sink.flush(app).await.is_err() {
                    projecting = false;
                    sink.reset(app);
                }
                let _ = ack.send(());
                continue;
            }
        } else {
            let deadline = if projecting { sink.deadline() } else { None };
            let item = tokio::select! {
                biased;
                ack = flushes.recv(), if flush_open => {
                    if let Some(ack) = ack {
                        flush = Some((receive.len(), ack));
                    } else {
                        flush_open = false;
                    }
                    continue;
                }
                activity = activities.recv(), if activities_open => {
                    match activity {
                        Some(value) if projecting => {
                            if sink.write(app, vec![crate::display::tool_activity(value)], &[], vec![], None).await.is_err() {
                                projecting = false;
                                sink.reset(app);
                            }
                        }
                        Some(_) => {},
                        None => activities_open = false,
                    }
                    continue;
                }
                () = crate::display::due(deadline) => {
                    if sink.flush(app).await.is_err() {
                        projecting = false;
                        sink.reset(app);
                    }
                    continue;
                }
                Some((offer, evidence)) = pending.next(), if !pending.is_empty() => {
                    let result = async {
                        let ack = match evidence {
                            SteeringEvidence::Acknowledged(ack) => ack,
                            SteeringEvidence::Rejected | SteeringEvidence::Unsupported => json!({"accepted":false}),
                            SteeringEvidence::Unknown => return Err(fail(Code::CONFLICT)),
                        };
                        let receipt = owlagent_protocol::SteeringReceipt::Acp {
                            submission_id: offer.submission.clone(), acp_acknowledgement: ack,
                        };
                        if receipt.outcome() == owlagent_protocol::SteeringOutcome::Accepted && observing && let Some(broker) = broker {
                            broker.advance_interaction(true);
                        }
                        // The receipt and draft must commit before the accepted text becomes observable.
                        let value = crate::runs::persist_acp_steering(app, thread.clone(), run.clone(), offer.submission, &receipt).await?;
                        if receipt.outcome() == owlagent_protocol::SteeringOutcome::Accepted && projecting && let Some(text) = offer.text.as_ref()
                            && sink.write(app, messages.interrupt(), &[], vec![], Some(text)).await.is_err()
                        {
                            projecting = false;
                            sink.reset(app);
                        }
                        Ok(value)
                    }.await;
                    let _ = offer.reply.send(result.map(Some));
                    continue;
                }
                offer = steering.receive.recv(), if observing && offering => {
                    if let Some(mut offer) = offer {
                        let peer = &steering.peer;
                        pending.push(Box::pin(async move {
                            let evidence = peer.send(std::mem::take(&mut offer.content)).await;
                            (offer, evidence)
                        }));
                    } else {
                        offering = false;
                    }
                    continue;
                }
                () = &mut timer, if observing && inbox_reminder => {
                    inbox_reminder = false;
                    reminder = Some(Box::pin(steering.peer.send(vec![json!({"type":"text", "text":crate::collaboration::INBOX_REMINDER})])));
                    continue;
                }
                () = async { let _ = reminder.as_mut().expect("scheduled reminder").await; }, if reminder.is_some() => {
                    reminder = None;
                    continue;
                }
                item = receive.recv(), if observing => item,
            };
            if let Some(item) = item {
                *observed_prompt = true;
                if let Some((mut text, mut buffered)) = prefix.take() {
                    if let Some(chunk) = root_text(&item, &session) {
                        text.push_str(chunk);
                        buffered.push(item);
                        if text.len() <= 128
                            && ("[FINISH_SILENTLY]".starts_with(text.trim_start())
                                || text.trim() == "[FINISH_SILENTLY]")
                        {
                            prefix = Some((text, buffered));
                            continue;
                        }
                        buffered
                    } else if !buffered.is_empty()
                        && is_root(&item, &session)
                        && item.update["sessionUpdate"] == "tool_call"
                    {
                        buffered.push(item);
                        buffered
                    } else {
                        // Usage, mode and other sessions do not end a root text prefix.
                        prefix = Some((text, buffered));
                        vec![item]
                    }
                } else {
                    vec![item]
                }
            } else {
                observing = false;
                SteeringOffers::reject_buffered(&mut steering.receive);
                prefix.take().map_or_else(Vec::new, |(text, buffered)| {
                    if text.trim() == "[FINISH_SILENTLY]" {
                        quiet = true;
                        vec![]
                    } else {
                        buffered
                    }
                })
            }
        };
        for item in ready {
            *observed_prompt = true;
            if is_root(&item, &session) {
                update_model(&mut model, &item.update);
                let advertisement = record_session_update(
                    app,
                    &thread,
                    &run,
                    &session,
                    model.as_deref(),
                    &item.update,
                )
                .await;
                if advertisement.is_some() {
                    supports_compact = advertisement;
                }
            }
            if let Some(chunk) = root_text(&item, &session) {
                tail.push(chunk);
                for ch in chunk.chars().take(remaining) {
                    answer.push(ch);
                    remaining -= 1;
                }
            }
            // The SDK admits and labels the observation after verifying its prompt owner.
            // Keep draining even when display storage fails; it does not own the turn.
            if projecting {
                let stream = stream.get_or_insert_with(|| {
                    AcpRunStream::start(
                        thread.clone(),
                        run.clone(),
                        session.clone(),
                        item.incarnation.clone(),
                        item.prompt_request,
                        host_server.clone(),
                    )
                    .0
                });
                let saved = match stream.observe(&item) {
                    Ok(batch) => sink
                        .write(app, messages.project(batch), &[], Vec::new(), None)
                        .await
                        .is_ok(),
                    Err(_) => false,
                };
                if !saved {
                    projecting = false;
                    sink.reset(app);
                }
            }
        }
    }
    if projecting && sink.flush(app).await.is_err() {
        projecting = false;
        sink.reset(app);
    }
    let stream = projecting.then(|| {
        stream
            .unwrap_or_else(|| AcpRunStream::start(thread, run, session, String::new(), 0, None).0)
    });
    (
        stream.map(|stream| (stream, messages)),
        answer,
        tail.marker(),
        supports_compact,
        quiet,
    )
}

fn effective_model(options: &[Value]) -> Option<String> {
    options.iter().find_map(|option| {
        (option["category"] == "model")
            .then(|| option["currentValue"].as_str())
            .flatten()
            .filter(|model| !model.is_empty())
            .map(str::to_owned)
    })
}

fn update_model(model: &mut Option<String>, update: &Value) {
    if update["sessionUpdate"] == "config_option_update"
        && let Some(options) = update["configOptions"].as_array()
    {
        *model = effective_model(options);
    }
}

async fn record_session_update(
    app: &Shared,
    thread: &str,
    run: &str,
    session: &str,
    model: Option<&str>,
    update: &Value,
) -> Option<bool> {
    let (advertisement, measured) = session_update(update, run);
    let usage = crate::usage_ledger::AcpUsage::from_update(update);
    if advertisement.is_some() || measured.is_some() || usage.is_some() {
        let (thread, run, session) = (thread.to_owned(), run.to_owned(), session.to_owned());
        let model = model.map(str::to_owned);
        let _ = app
            .db
            .write(move |db| {
                let matched = db.execute(
                    "UPDATE acp_sessions SET supports_compact=coalesce(?1,supports_compact),
                context_json=coalesce(?2,context_json) WHERE thread_id=?3 AND peer_session_id=?4
                AND EXISTS(SELECT 1 FROM runs r JOIN threads t USING(thread_id)
                    WHERE r.thread_id=?3 AND r.run_id=?5 AND r.ended_at IS NULL
                    AND r.writer_epoch=t.writer_epoch)",
                    params![
                        advertisement,
                        measured
                            .map(|value| serde_json::to_string(&value))
                            .transpose()?,
                        thread,
                        session,
                        run
                    ],
                )?;
                if matched == 1
                    && let Some(usage) = usage
                {
                    usage.record(db, &thread, &session, &run, model.as_deref())?;
                }
                Ok(())
            })
            .await;
    }
    advertisement
}

fn session_update(
    update: &Value,
    run: &str,
) -> (Option<bool>, Option<owlagent_protocol::ThreadContext>) {
    match update["sessionUpdate"].as_str() {
        Some("available_commands_update") => (
            update["availableCommands"].as_array().map(|commands| {
                commands
                    .iter()
                    .any(|command| command["name"].as_str() == Some("compact"))
            }),
            None,
        ),
        Some("usage_update") => {
            let used = update["used"].as_u64();
            let size = update["size"].as_u64();
            let measured =
                (used.is_some() || size.is_some()).then(|| owlagent_protocol::ThreadContext {
                    as_of_run: Some(run.to_owned()),
                    method: Some("acp_usage_update".into()),
                    input_tokens: used,
                    context_limit: size,
                    remaining_tokens: used.zip(size).map(|(used, size)| size.saturating_sub(used)),
                    ..owlagent_protocol::ThreadContext::default()
                });
            (None, measured)
        }
        _ => (None, None),
    }
}

pub(crate) struct CompactionSession {
    plan: Plan,
    peer: Peer,
}

impl CompactionSession {
    pub(crate) async fn take(app: &Shared, plan: Plan) -> Result<Self> {
        let association = plan.existing(app).await?;
        let peer = app
            .acp
            .take(association.as_ref(), &plan.generation, &plan.scope)
            .await
            .ok_or_else(|| fail(Code::UNPROCESSABLE_ENTITY))?;
        let result = Self { plan, peer };
        if !result.peer.supports_compact {
            result.release(app).await;
            return Err(fail(Code::UNPROCESSABLE_ENTITY));
        }
        Ok(result)
    }

    pub(crate) async fn release(self, app: &Shared) {
        app.acp.put(self.peer, self.plan.generation).await;
    }

    pub(crate) async fn compact(
        mut self,
        app: &Shared,
        run: &str,
        instruction: Option<&str>,
        cancel: CancellationToken,
    ) -> Result<StopReason> {
        let writer = run.to_owned();
        let association = self.peer.association.as_ref();
        let scope = association.map(|a| (a.key.thread.as_str().to_owned(), a.session_id.clone()));
        if let Err(error) = app
            .db
            .write(move |db| {
                crate::http::require(
                    db.execute(
                        "UPDATE runs SET dispatched=1 WHERE run_id=?
                AND ended_at IS NULL AND purpose='manual_compact'",
                        [&writer],
                    )? == 1,
                    Code::CONFLICT,
                )?;
                // The peer may compact successfully even if we lose its reply. Do
                // not restore old delivery cursors after this dispatch boundary.
                if let Some((thread, peer)) = scope {
                    db.execute("UPDATE acp_sessions SET memory_state_json='{}' WHERE thread_id=? AND peer_session_id=?",
                        params![thread, peer])?;
                }
                Ok(())
            })
            .await
        {
            self.release(app).await;
            return Err(error);
        }
        let text = instruction.map_or_else(|| "/compact".into(), |text| format!("/compact {text}"));
        let (observations, mut receiver) = mpsc::channel(32);
        let (controls, _steering) = PromptControls::new(cancel);
        let prompt = Prompt {
            content: vec![json!({"type":"text", "text":text})],
            timeout: Duration::from_secs(45),
            callbacks: None,
            bridge: None,
            observations,
        };
        let mut model = effective_model(self.peer.client.config_options());
        let drain = async {
            while let Some(item) = receiver.recv().await {
                if let Some(association) = association
                    && is_root(&item, &association.session_id)
                {
                    update_model(&mut model, &item.update);
                    record_session_update(
                        app,
                        association.key.thread.as_str(),
                        run,
                        &association.session_id,
                        model.as_deref(),
                        &item.update,
                    )
                    .await;
                }
            }
        };
        let (result, ()) = tokio::join!(self.peer.client.prompt(prompt, controls), drain);
        if matches!(result, Ok(StopReason::EndTurn)) {
            if let Some(memory) = &self.peer.file_memory {
                memory.reset().await;
            }
            self.release(app).await;
        } else {
            app.acp.retire(self.peer).await;
        }
        Ok(result?)
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
