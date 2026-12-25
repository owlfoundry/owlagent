use std::{
    collections::BTreeMap,
    future::{Future, pending},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use owlagent_core::{
    CallArguments, CallDisposition, CallKey, Content, EffectDisposition, ErrorKind, Message,
    RequestPart, ResponseId, ResponsePart, SafeFailure, ToolCallPart,
};
use owlagent_model::{
    AdmittedGeneration, CancellationToken, FinishReason, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationEvidence, GenerationLimits,
    ModelFuture, NewGenerationReason, ResponseCandidate, StreamMetadata, ToolKind, ToolSchemaSpec,
    Transport,
    realtime::{
        CodexLiveModel, InputReceipt, LiveCall, OutputMode, OutputPart, Playback, RealtimeBinding,
        RealtimeClose, RealtimeConfig, RealtimeEvent, RealtimeHandle, RealtimeInput,
        RealtimeSession, ResponseEnd, ResponseOutcome, ResultDelivery,
    },
};
use serde_json::{Value, json};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot, watch};

use super::{
    AttemptFacts, EnteredRun, HarnessObservation, HarnessRunEvent, HarnessRunResult,
    HarnessRunStream, ModelRequestFacts, ModelResponseFacts, RunDisposition, StepFacts,
    StreamTruncated,
    bindings::{
        AdmissionState, GateExpectation, GenerationGate, LiveRun, check_running, interrupted,
    },
    driver::{RunDriver, StepEnd},
    generation::{GenerationPurpose, usage_limit, valuation},
    step::{Entry, Exit},
};
use crate::{
    capability::CapabilityId,
    composition::AcceptedOutput,
    environment::Environment,
    failure,
    realtime::{
        DesktopController, DesktopError, InputBatch, LiveDesktopConfig, OverlayUpdate,
        desktop::{InputBasis, Stamp},
    },
    steering::Phase,
    tools::{
        OrderingPolicy, ToolDeclaration, ToolSource,
        registration::{RegisteredTool, ToolResult},
        surface::{Candidate, NATIVE_OWNER, PreparedSurface, identity},
    },
    usage::{GenerationAccounting, RECORD_RESERVATION, UsageRecoveryHandle},
};

const OVERLAY: &str = "overlay_set";
const BATCH: &str = "computer_batch";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LiveOutput {
    Text { part: OutputPart, text: String },
    Audio { part: OutputPart, pcm16: Bytes },
    Transcript { part: OutputPart, text: String },
    TextFinal { part: OutputPart, text: String },
    TranscriptFinal { part: OutputPart, text: String },
    AudioFinal { part: OutputPart },
}

/// Poll this stream while issuing input through its separate handle. The Run result uses
/// the ordinary terminal boundary; live media is not the Agent's typed business output.
pub struct LiveSession<O> {
    stream: HarnessRunStream<O>,
    handle: LiveHandle,
}

impl<O> LiveSession<O> {
    pub(crate) fn new(stream: HarnessRunStream<O>, handle: LiveHandle) -> Self {
        Self { stream, handle }
    }

    #[must_use]
    pub fn handle(&self) -> LiveHandle {
        self.handle.clone()
    }

    /// Set the provider output before polling the session.
    ///
    /// # Panics
    /// Panics if the internal configuration lock was poisoned.
    #[must_use]
    pub fn with_output_mode(self, mode: OutputMode) -> Self {
        *self.handle.shared.output.lock().expect("live output mode") = mode;
        self
    }

    /// # Errors
    /// The stream closed without a terminal result.
    pub async fn collect(mut self) -> Result<HarnessRunResult<O>, StreamTruncated> {
        while let Some(event) = self.next().await {
            if let HarnessRunEvent::Result(event) = event {
                return Ok(event.result);
            }
        }
        Err(StreamTruncated)
    }
}

impl<O> Stream for LiveSession<O> {
    type Item = HarnessRunEvent<O>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.get_mut().stream).poll_next(cx)
    }
}

impl<O> Drop for LiveSession<O> {
    fn drop(&mut self) {
        self.handle.close();
    }
}

#[derive(Clone)]
pub struct LiveHandle {
    shared: Arc<LiveControl>,
    requests: mpsc::Sender<Generate>,
    connected: watch::Receiver<Option<Connection>>,
    close_evidence: watch::Receiver<Option<Arc<RealtimeClose>>>,
}

struct LiveControl {
    desktop: Option<DesktopController>,
    closing: CancellationToken,
    current: Mutex<Option<Current>>,
    output: Mutex<OutputMode>,
}

#[derive(Clone)]
struct Current {
    response: ResponseId,
    fence: CancellationToken,
    steering: CancellationToken,
    stamp: Option<Stamp>,
    basis: Option<InputBasis>,
}

#[derive(Clone)]
struct Connection {
    handle: RealtimeHandle,
    run: LiveRun,
}

type Generate = oneshot::Sender<Result<ResponseId, SafeFailure>>;

impl LiveHandle {
    #[must_use]
    pub fn desktop(&self) -> Option<DesktopController> {
        self.shared.desktop.clone()
    }

    #[must_use]
    pub fn close_evidence(&self) -> Option<Arc<RealtimeClose>> {
        self.close_evidence.borrow().clone()
    }

    /// Wait for the authorized manual model session to become ready.
    ///
    /// # Errors
    /// Binding, connection or session shutdown prevented readiness.
    pub async fn ready(&self) -> Result<(), SafeFailure> {
        self.connection().await.map(|_| ())
    }

    async fn connection(&self) -> Result<Connection, SafeFailure> {
        let mut connected = self.connected.clone();
        let ready = tokio::select! {
            biased;
            () = self.shared.closing.cancelled() => return Err(live_error("realtime_closed")),
            ready = connected.wait_for(Option::is_some) => ready,
        };
        ready
            .ok()
            .and_then(|ready| ready.clone())
            .ok_or_else(|| live_error("realtime_closed"))
    }

    /// Send manual input. Desktop images use `DesktopController::offer_frame`.
    ///
    /// # Errors
    /// The session is closed, input is invalid, or current model authority was revoked.
    pub async fn send(&self, input: RealtimeInput) -> Result<InputReceipt, SafeFailure> {
        if self.shared.desktop.is_some() && matches!(input, RealtimeInput::Image { .. }) {
            return Err(live_error("desktop_frame_offer_required"));
        }
        let connection = self.connection().await?;
        if !connection.run.model_authorized() {
            return Err(live_error("generation_route_denied"));
        }
        connection.handle.send(input).await
    }

    /// Request one admitted response. A returned ID means the request was sent, not completed.
    ///
    /// # Errors
    /// The Run has an active response, has closed, or denies generation.
    pub async fn create_response(&self) -> Result<ResponseId, SafeFailure> {
        let (reply, result) = oneshot::channel();
        self.requests
            .send(reply)
            .await
            .map_err(|_| live_error("realtime_closed"))?;
        result.await.map_err(|_| live_error("realtime_closed"))?
    }

    /// Barge in or yield control. Old input authority goes away before awaiting playback drain.
    ///
    /// # Errors
    /// The response is no longer current or the provider cannot confirm interruption.
    ///
    /// # Panics
    /// Panics if the internal response lock was poisoned.
    pub async fn interrupt(
        &self,
        response: ResponseId,
        playback: Option<Playback>,
    ) -> Result<(), SafeFailure> {
        {
            let current = self.shared.current.lock().expect("realtime response");
            let current = current
                .as_ref()
                .filter(|current| current.response == response)
                .ok_or_else(|| live_error("realtime_response_stale"))?;
            if let Some(desktop) = &self.shared.desktop {
                desktop.pause();
            }
            current.fence.cancel();
        }
        self.connection()
            .await?
            .handle
            .interrupt(response, playback)
            .await
    }

    /// Synchronously close input admission and request graceful Run closure.
    ///
    /// # Panics
    /// Panics if the internal response lock was poisoned.
    pub fn close(&self) {
        self.shared.close();
    }
}

impl LiveControl {
    fn install(&self, response: ResponseId, steering: CancellationToken) -> Option<Current> {
        let mut slot = self.current.lock().expect("realtime response");
        if self.closing.is_cancelled() {
            return None;
        }
        let desktop = self.desktop.as_ref().map(DesktopController::response_basis);
        let current = Current {
            response,
            fence: steering.child_token(),
            steering,
            stamp: desktop.as_ref().map(|(stamp, _)| *stamp),
            basis: desktop.and_then(|(_, basis)| basis),
        };
        *slot = Some(current.clone());
        Some(current)
    }

    fn close(&self) {
        let mut current = self.current.lock().expect("realtime response");
        if let Some(desktop) = &self.desktop {
            desktop.close();
        }
        if let Some(current) = current.take() {
            current.fence.cancel();
        }
        self.closing.cancel();
    }
}

pub(crate) struct LiveStart {
    model: Arc<CodexLiveModel>,
    requests: mpsc::Receiver<Generate>,
    control: Arc<LiveControl>,
    connected: watch::Sender<Option<Connection>>,
    close_evidence: watch::Sender<Option<Arc<RealtimeClose>>>,
}

impl LiveStart {
    pub(crate) fn new(
        model: Arc<CodexLiveModel>,
        desktop: Option<LiveDesktopConfig>,
    ) -> (Self, LiveHandle) {
        let (request, requests) = mpsc::channel(1);
        let (connected, read) = watch::channel(None);
        let (close_evidence, evidence) = watch::channel(None);
        let control = Arc::new(LiveControl {
            desktop: desktop.map(DesktopController::new),
            current: Mutex::new(None),
            closing: CancellationToken::new(),
            output: Mutex::new(OutputMode::Text),
        });
        let start = Self {
            model,
            requests,
            control: control.clone(),
            connected,
            close_evidence,
        };
        (
            start,
            LiveHandle {
                shared: control,
                requests: request,
                connected: read,
                close_evidence: evidence,
            },
        )
    }
}

impl Drop for LiveStart {
    fn drop(&mut self) {
        self.control.close();
    }
}

struct Reserved {
    binding: GenerationBinding,
    fence: CancellationToken,
    #[cfg(feature = "otel")]
    dispatch: Option<Arc<super::generation::DispatchSpan>>,
}

struct LiveAdmission {
    run: LiveRun,
    ledger: UsageRecoveryHandle,
    next: Mutex<Option<Reserved>>,
}

impl GenerationAdmission for LiveAdmission {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> ModelFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let reserved = self
                .next
                .lock()
                .expect("realtime reservation")
                .take()
                .filter(|reserved| reserved.binding == request.binding)
                .ok_or_else(|| live_error("generation_permit_denied"))?;
            let mut run = self.run.clone();
            run.cancellation = reserved.fence;
            let expected = GateExpectation {
                binding: &reserved.binding,
                reason: NewGenerationReason::Realtime,
                ledger: &self.ledger,
                admission: Mutex::new(AdmissionState::Unchecked),
            };
            let usage = self.ledger.lock().totals();
            let permit = GenerationGate {
                run: &run,
                model: &run.model,
                disclose: None,
                usage,
                expected: Some(&expected),
            }
            .admit(request)
            .await?;
            #[cfg(feature = "otel")]
            if let Some(dispatch) = reserved.dispatch {
                dispatch.admitted();
            }
            Ok(permit)
        })
    }
}

struct FunctionCall {
    call: LiveCall,
    name: String,
    arguments: String,
}

struct Active {
    current: Current,
    binding: GenerationBinding,
    calls: Vec<FunctionCall>,
    parts: Vec<ResponsePart>,
    surface: Arc<PreparedSurface>,
    hooks: LiveHooks,
}

struct LiveRounds {
    first: Option<LiveHooks>,
    active: Option<Active>,
}

struct LiveHooks {
    step: StepFacts,
    step_entered: Option<usize>,
    attempt: Option<(AttemptFacts, usize)>,
    #[cfg(feature = "otel")]
    dispatch: Option<Arc<super::generation::DispatchSpan>>,
    #[cfg(feature = "otel")]
    attempt_span: Option<crate::otel::Operation>,
    issue_base: usize,
}

#[derive(PartialEq)]
struct LiveDeclaration {
    instructions: String,
    tools: Vec<ToolSchemaSpec>,
    overlay: bool,
}

impl RunDriver {
    #[expect(
        clippy::too_many_lines,
        reason = "connection admission and cleanup share one Run lifecycle"
    )]
    pub(super) fn live_steps<'a>(
        &'a mut self,
        entered: &'a mut EnteredRun,
        mut start: LiveStart,
    ) -> ModelFuture<'a, Result<Option<AcceptedOutput>, SafeFailure>> {
        Box::pin(async move {
            let live = entered.live().clone();
            let profile = start.model.profile();
            if !live.model_authorized()
                || profile.route != live.model.profile.route
                || profile.route.model_id != live.configuration.model().id
                || !profile
                    .capabilities
                    .is_narrower_than(&live.model.profile.capabilities)
                || live
                    .configuration
                    .limits()
                    .allowed_hosts
                    .as_ref()
                    .is_some_and(|hosts| {
                        !start.model.permits_egress(hosts.iter().map(String::as_str))
                    })
                || start.model.private_network_access()
                    > live.configuration.private_network_access()
            {
                return Err(live_error("realtime_profile_denied"));
            }
            let environment = desktop_environment(&live);
            let desktop = start.control.desktop.clone();
            let admission = Arc::new(LiveAdmission {
                run: live.clone(),
                ledger: self.recovery.clone(),
                next: Mutex::new(None),
            });
            let cancel = self.cancellation.child_token();
            let mut first = self.live_hooks();
            let connected = self
                .connect_live(
                    entered,
                    &start,
                    admission.clone(),
                    cancel.clone(),
                    &mut first,
                )
                .await;
            let (mut session, declared) = match connected {
                Ok(Some(connected)) => connected,
                other => {
                    let disposition = other
                        .as_ref()
                        .err()
                        .map_or(RunDisposition::Cancelled, |error| {
                            self.disposition(Some(error))
                        });
                    self.exit_live_round(entered, &mut first, disposition).await;
                    return other.map(|_| None);
                }
            };
            let mut rounds = LiveRounds {
                first: Some(first),
                active: None,
            };
            let handle = session.handle();
            let count = self
                .send_initial(&live, &handle, &mut session, &start.control)
                .await;
            start.connected.send_replace(Some(Connection {
                handle: handle.clone(),
                run: live.clone(),
            }));
            let mut screen = desktop.as_ref().map(|desktop| {
                let desktop = desktop.clone();
                let cancel = cancel.clone();
                tokio::spawn(async move { desktop.screen(environment, cancel).await })
            });
            let result = match count {
                Ok(()) => {
                    Box::pin(self.live_loop(
                        entered,
                        &mut start,
                        &declared,
                        &admission,
                        &mut session,
                        &mut rounds,
                        &mut screen,
                    ))
                    .await
                }
                Err(error) => Err(error),
            };
            start.control.close();
            start.connected.send_replace(None);
            let close = session.close().await;
            start.close_evidence.send_replace(Some(close.clone()));
            let disposition = result
                .as_ref()
                .err()
                .or(close.failure.as_ref())
                .map_or(RunDisposition::Cancelled, |failure| {
                    self.disposition(Some(failure))
                });
            if let Some(mut first) = rounds.first {
                self.exit_live_round(entered, &mut first, disposition.clone())
                    .await;
            }
            if let Some(mut active) = rounds.active {
                self.exit_live_round(entered, &mut active.hooks, disposition)
                    .await;
                if let Some(evidence) = close
                    .unresolved_generation
                    .as_deref()
                    .filter(|e| e.binding == active.binding)
                {
                    self.settle_live_usage(&live, evidence, true);
                } else if let Some(outcome) = close
                    .response
                    .as_deref()
                    .filter(|e| e.evidence.binding == active.binding)
                {
                    self.settle_live_usage(&live, &outcome.evidence, false);
                } else {
                    self.release_live_reservation(&active.binding);
                }
            }
            cancel.cancel();
            if let Some(screen) = screen
                && !matches!(screen.await, Ok(Ok(())))
            {
                self.model_cleanup(live_error("desktop_screen_cleanup_unsettled"));
            }
            if let Some(failure) = &close.cleanup_failure {
                self.model_cleanup(failure.clone());
            }
            self.report_usage(&live, live.configuration.requires_usage_reporting(), true)
                .await;
            result.and_then(|()| close.failure.clone().map_or(Ok(None), Err))
        })
    }

    async fn connect_live(
        &mut self,
        entered: &mut EnteredRun,
        start: &LiveStart,
        admission: Arc<LiveAdmission>,
        cancel: CancellationToken,
        first: &mut LiveHooks,
    ) -> Result<Option<(RealtimeSession, LiveDeclaration)>, SafeFailure> {
        // Enter the first step before preparing its socket declaration. The actual manual
        // response prepares again within that step and must match the declared wire surface.
        enter_live_step(entered, first).await?;
        let (_, declared) = self.prepare_live(entered, &first.step, start).await?;
        let mut config = RealtimeConfig::new(entered.live().identity.history.thread_id.clone());
        config.instructions.clone_from(&declared.instructions);
        config.output = *start.control.output.lock().expect("live output mode");
        config.tools.clone_from(&declared.tools);
        let session = tokio::select! {
            biased;
            () = start.control.closing.cancelled() => return Ok(None),
            failure = interrupted(&self.cancellation, self.deadline) => return Err(failure),
            result = start.model.connect(config, admission, cancel) => result?,
        };
        Ok(Some((session, declared)))
    }

    fn live_hooks(&self) -> LiveHooks {
        LiveHooks {
            step: StepFacts {
                ordinal: self.step_ordinal,
                reason: NewGenerationReason::Realtime,
                disposition: None,
            },
            step_entered: None,
            attempt: None,
            #[cfg(feature = "otel")]
            dispatch: None,
            #[cfg(feature = "otel")]
            attempt_span: None,
            issue_base: self.issues.len(),
        }
    }

    async fn prepare_live(
        &mut self,
        entered: &mut EnteredRun,
        step: &StepFacts,
        start: &LiveStart,
    ) -> Result<(Arc<PreparedSurface>, LiveDeclaration), SafeFailure> {
        let live = entered.live().clone();
        let desktop = start.control.desktop.as_ref();
        let extra = if desktop
            .zip(desktop_environment(&live).as_ref())
            .is_some_and(|(desktop, env)| desktop.control_offered(env))
        {
            vec![batch_tool()]
        } else {
            Vec::new()
        };
        let (surface, _, _) = self
            .prepare_surface_with(entered, step, extra, true)
            .await?;
        let snapshot = self
            .request_snapshot(entered, step, &surface, false)
            .await?;
        let mut instructions = Vec::new();
        for (_, block) in snapshot.ordered_instructions()? {
            if block.role.is_some() {
                return Err(live_error("realtime_instruction_role_unsupported"));
            }
            instructions.push(block.text);
        }
        if !snapshot.data.is_empty() {
            return Err(live_error("realtime_context_data_unsupported"));
        }
        let mut tools = surface
            .tools()
            .iter()
            .filter(|tool| {
                matches!(tool.kind, ToolKind::Function | ToolKind::NonStrictFunction)
                    && surface.direct(&tool.name).is_some_and(|target| {
                        if target.candidate.tool.is_desktop_batch() {
                            super::pipeline::passive_grant(&live, target)
                        } else {
                            super::pipeline::passive_authority(
                                &live,
                                target,
                                &super::pipeline::target_scope(target),
                            )
                        }
                    })
            })
            .cloned()
            .collect::<Vec<_>>();
        let overlay = desktop.is_some()
            && self.definition.0.permissions.resolve(
                &identity(&ToolSource::Native, OVERLAY, None)?,
                crate::tools::PermissionMode::Allow,
            ) == crate::tools::PermissionMode::Allow
            && live.check_grant(&desktop_owner(), OVERLAY)
            && start.model.profile().capabilities.function_tools == owlagent_model::Support::Yes;
        if overlay {
            if tools.iter().any(|tool| tool.name == OVERLAY) {
                return Err(live_error("realtime_tool_name_conflict"));
            }
            tools.push(overlay_tool());
        }
        Ok((
            surface,
            LiveDeclaration {
                instructions: instructions.join("\n\n"),
                tools,
                overlay,
            },
        ))
    }

    async fn exit_live_attempt(
        &mut self,
        entered: &mut EnteredRun,
        hooks: &mut LiveHooks,
        disposition: RunDisposition,
    ) {
        #[cfg(feature = "otel")]
        drop(hooks.dispatch.take());
        if let Some((mut attempt, count)) = hooks.attempt.take() {
            attempt.disposition = Some(disposition);
            entered
                .unwind(Exit::Attempt(&attempt), count, &mut self.issues)
                .await;
        }
        #[cfg(feature = "otel")]
        drop(hooks.attempt_span.take());
    }

    async fn exit_live_round(
        &mut self,
        entered: &mut EnteredRun,
        hooks: &mut LiveHooks,
        disposition: RunDisposition,
    ) {
        self.exit_live_attempt(entered, hooks, disposition.clone())
            .await;
        hooks.step.disposition = Some(disposition);
        entered
            .unwind(
                Exit::Step(&hooks.step),
                hooks.step_entered.take().unwrap_or_default(),
                &mut self.issues,
            )
            .await;
    }

    async fn send_initial(
        &mut self,
        live: &LiveRun,
        handle: &RealtimeHandle,
        session: &mut RealtimeSession,
        control: &LiveControl,
    ) -> Result<(), SafeFailure> {
        let messages = self
            .history
            .messages
            .last()
            .and_then(|message| match message {
                Message::Request(request) => Some(&request.parts),
                Message::Response(_) => None,
            });
        if let Some(parts) = messages {
            for part in parts {
                let RequestPart::UserInput { content, .. } = part else {
                    continue;
                };
                for item in content {
                    let Content::Text(text) = item else {
                        return Err(live_error("realtime_initial_input_unsupported"));
                    };
                    if !live.model_authorized() {
                        return Err(live_error("generation_route_denied"));
                    }
                    drive_io(
                        session,
                        handle,
                        control,
                        handle.send(RealtimeInput::Text(text.clone())),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one live connection shares its RunDriver, event reader, and native observation"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "one event reader owns the ordering of input ACKs, response admission and settlement"
    )]
    async fn live_loop(
        &mut self,
        entered: &mut EnteredRun,
        start: &mut LiveStart,
        declared: &LiveDeclaration,
        admission: &LiveAdmission,
        session: &mut RealtimeSession,
        rounds: &mut LiveRounds,
        screen: &mut Option<tokio::task::JoinHandle<Result<(), DesktopError>>>,
    ) -> Result<(), SafeFailure> {
        let handle = session.handle();
        let desktop = start.control.desktop.clone();
        let live = entered.live().clone();
        let environment = desktop_environment(&live);
        let mut frame_write: Option<ModelFuture<'static, ()>> = None;
        let LiveRounds { first, active } = rounds;
        loop {
            let steering = active
                .as_ref()
                .map(|active| active.current.steering.clone());
            let response = active
                .as_ref()
                .map(|active| active.current.response.clone());
            tokio::select! {
                biased;
                () = start.control.closing.cancelled() => return Ok(()),
                () = handle.closing() => {
                    start.control.close();
                    return Err(live_error("realtime_disconnected"));
                }
                failure = interrupted(&self.cancellation, self.deadline) => return Err(failure),
                outcome = async { match screen.as_mut() { Some(screen) => screen.await, None => pending().await } } => {
                    *screen = None;
                    return outcome.map_err(|_| live_error("desktop_screen_failed"))?.map_err(desktop_failure);
                }
                () = async { match frame_write.as_mut() { Some(write) => write.await, None => pending().await } } => { frame_write = None; }
                () = cancelled_attempt(steering.as_ref()) => {
                    if let Some(desktop) = &desktop { desktop.pause(); }
                    if let Some(active) = active.as_ref() { active.current.fence.cancel(); }
                    if let Some(response) = response { drive_io(session, &handle, &start.control, handle.interrupt(response, None)).await?; }
                    return Err(live_error("realtime_attempt_preempted"));
                }
                event = session.next() => match event {
                    Some(RealtimeEvent::InputAcknowledged(receipt)) => {
                        if let Some(desktop) = &desktop { desktop.acknowledge(&receipt); }
                    }
                    Some(RealtimeEvent::ResponseDone(outcome)) => {
                        if active.as_ref().is_none_or(|active| active.binding != outcome.evidence.binding) {
                            return Err(live_error("realtime_response_stale"));
                        }
                        let mut response = active.take().expect("matched response");
                        #[cfg(feature = "otel")]
                        drop(response.hooks.dispatch.take());
                        self.settle_live_usage(&live, &outcome.evidence, false);
                        let dispatch = response.current.basis.clone().and_then(|basis| Some(Arc::new(DesktopDispatch {
                            desktop: desktop.clone()?, environment: environment.clone()?, model: handle.clone(), basis,
                        })));
                        entered.set_realtime_response(Some(response.current.fence.clone()), dispatch);
                        let completed = outcome.end == ResponseEnd::Completed;
                        let result = Box::pin(self.finish_live_response(entered, session, &handle, &start.control, &mut response, *outcome, declared)).await;
                        entered.set_realtime_response(None, None);
                        let disposition = if result.is_ok() && (!completed || response.current.fence.is_cancelled()) {
                            RunDisposition::Cancelled
                        } else { self.disposition(result.as_ref().err()) };
                        self.exit_live_round(entered, &mut response.hooks, disposition).await;
                        result?;
                        if self.has_required_cleanup(response.hooks.issue_base) {
                            return Err(live_error("realtime_cleanup_failed"));
                        }
                        start.control.current.lock().expect("realtime response").take();
                        self.steering.phase(Phase::Preparing);
                        self.report_usage(&live, live.configuration.requires_usage_reporting(), false).await;
                    }
                    Some(event) => if let Some(active) = active.as_mut() && !active.current.fence.is_cancelled()
                        && let Some(output) = active.observe(event)
                    {
                        self.emit(HarnessObservation::LiveOutput(output), true).await;
                    },
                    None => {
                        start.control.close();
                        return Err(live_error("realtime_disconnected"));
                    },
                },
                frame = next_frame(desktop.as_ref()), if frame_write.is_none() => {
                    if let Some(desktop) = desktop.clone() {
                        let model = handle.clone();
                        let run = live.clone();
                        let environment = environment.clone();
                        frame_write = Some(Box::pin(async move {
                            let mut frame = frame;
                            let jpeg = std::mem::take(&mut frame.jpeg);
                            let stamp = frame.stamp;
                            let guard = desktop.clone();
                            let uncertain = model.send_guarded_image("image/jpeg".into(), jpeg, move |receipt, write| {
                                if run.model_authorized() { guard.commit_frame(environment.as_ref(), frame, receipt, write); }
                            }).await.is_err();
                            desktop.frame_finished(stamp, uncertain);
                        }));
                    }
                }
                request = start.requests.recv() => if let Some(reply) = request {
                    if reply.is_closed() { continue }
                    if active.is_some() { let _ = reply.send(Err(live_error("realtime_not_ready"))); continue }
                    let mut hooks = first.take().unwrap_or_else(|| self.live_hooks());
                    match Box::pin(self.open_response(entered, start, admission, &handle, declared, &mut hooks)).await {
                        Ok((current, binding, surface)) => {
                            let _ = reply.send(Ok(binding.response.clone()));
                            *active = Some(Active { current, binding, surface, hooks, calls: Vec::new(), parts: Vec::new() });
                        }
                        Err(error) => {
                            self.steering.phase(Phase::Preparing);
                            let disposition = self.disposition(Some(&error));
                            self.exit_live_round(entered, &mut hooks, disposition).await;
                            let _ = reply.send(Err(error.clone()));
                            if handle.is_closing() || error.code == "realtime_declaration_changed"
                                || self.has_required_cleanup(hooks.issue_base) { return Err(error); }
                        }
                    }
                    self.step_ordinal = self.step_ordinal.checked_add(1).ok_or_else(|| live_error("step_ordinal_exhausted"))?;
                },
            }
        }
    }

    #[cfg_attr(
        feature = "otel",
        expect(
            clippy::too_many_lines,
            reason = "pair response admission and telemetry in one lifetime"
        )
    )]
    async fn open_response(
        &mut self,
        entered: &mut EnteredRun,
        start: &LiveStart,
        admission: &LiveAdmission,
        handle: &RealtimeHandle,
        declared: &LiveDeclaration,
        hooks: &mut LiveHooks,
    ) -> Result<(Current, GenerationBinding, Arc<PreparedSurface>), SafeFailure> {
        enter_live_step(entered, hooks).await?;
        let (surface, round) = self.prepare_live(entered, &hooks.step, start).await?;
        if round != *declared {
            return Err(live_error("realtime_declaration_changed"));
        }
        let live = entered.live().clone();
        check_running(&live.cancellation, live.configuration.limits().deadline)?;
        self.reporting.resume();
        let next = self.generation_binding(&live.model);
        let next = RealtimeBinding {
            run: next.run,
            response: next.response,
            route: next.route,
            contribution: next.contribution,
        };
        let binding = GenerationBinding::from(next.clone());
        let steering = self.cancellation.child_token();
        hooks.attempt = Some((
            AttemptFacts {
                step: hooks.step.ordinal,
                attempt: binding.attempt.clone(),
                response: binding.response.clone(),
                reason: hooks.step.reason,
                disposition: None,
            },
            0,
        ));
        self.steering.phase(Phase::Attempt {
            id: binding.attempt.clone(),
            cancel: steering.clone(),
        });
        #[cfg(feature = "otel")]
        {
            hooks.attempt_span = self.otel.as_mut().map(crate::otel::Run::attempt);
        }
        let (attempt, entered_count) = hooks.attempt.as_mut().expect("live attempt entry");
        entered
            .hooks_with(
                Entry::Attempt(attempt),
                Some(entered_count),
                Some(&steering),
            )
            .await?;
        entered
            .hooks_with(
                Entry::Request(&ModelRequestFacts {
                    attempt: binding.attempt.clone(),
                    response: binding.response.clone(),
                    selected_model_id: binding.route.model_id.clone(),
                    // The provider retains the conversation (including manual media) on the socket.
                    context: None,
                }),
                None,
                Some(&steering),
            )
            .await?;
        self.reserve_live(&live, &binding)?;
        let Some(current) = start.control.install(binding.response.clone(), steering) else {
            self.release_live_reservation(&binding);
            return Err(live_error("realtime_closed"));
        };
        #[cfg(feature = "otel")]
        {
            hooks.dispatch = self.otel.as_ref().map(|otel| {
                Arc::new(super::generation::DispatchSpan::new(
                    otel.operations(
                        hooks
                            .attempt_span
                            .as_ref()
                            .and_then(crate::otel::Operation::context),
                    ),
                ))
            });
        }
        *admission.next.lock().expect("realtime reservation") = Some(Reserved {
            binding: binding.clone(),
            fence: current.fence.clone(),
            #[cfg(feature = "otel")]
            dispatch: hooks.dispatch.clone(),
        });
        match handle
            .create_response(next, GenerationLimits::default())
            .await
        {
            Ok(call_id) => {
                self.emit(
                    HarnessObservation::ModelRequest {
                        attempt: binding.attempt.clone(),
                        call_id,
                        transport: Some(Transport::WebSocket),
                    },
                    true,
                )
                .await;
                Ok((current, binding, surface))
            }
            Err(error) => {
                admission.next.lock().expect("realtime reservation").take();
                start
                    .control
                    .current
                    .lock()
                    .expect("realtime response")
                    .take();
                if let Some(evidence) = error.evidence {
                    self.settle_live_usage(&live, &evidence, true);
                } else {
                    self.release_live_reservation(&binding);
                }
                Err(*error.failure)
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "a live response retains its exact connection and prepared surface"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "accepted calls through local settlement must retain exact provider result correlation"
    )]
    async fn finish_live_response(
        &mut self,
        entered: &mut EnteredRun,
        session: &mut RealtimeSession,
        handle: &RealtimeHandle,
        control: &LiveControl,
        active: &mut Active,
        outcome: ResponseOutcome,
        declared: &LiveDeclaration,
    ) -> Result<(), SafeFailure> {
        let desktop = control.desktop.as_ref();
        let live = entered.live().clone();
        if handle.is_closing() {
            control.close();
        }
        if outcome.end != ResponseEnd::Completed || active.current.fence.is_cancelled() {
            return Ok(());
        }
        active
            .calls
            .sort_unstable_by_key(|call| call.call.ordinal());
        let mut output = Vec::new();
        let mut normal = Vec::new();
        for call in std::mem::take(&mut active.calls) {
            if declared.overlay && call.name == OVERLAY {
                output.push((call, None));
                continue;
            }
            if !declared.tools.iter().any(|tool| tool.name == call.name) {
                return Err(live_error("realtime_tool_not_declared"));
            }
            let key = CallKey {
                response_id: active.binding.response.clone(),
                ordinal: u32::try_from(normal.len()).expect("bounded realtime calls"),
            };
            normal.push(ResponsePart::ToolCall(ToolCallPart {
                key: key.clone(),
                provider_call_id: Some(call.call.provider_call_id().to_owned()),
                tool_name: call.name.clone(),
                arguments: Some(serde_json::from_str(&call.arguments).map_or_else(
                    |_| CallArguments::InvalidRaw(call.arguments.clone()),
                    CallArguments::Json,
                )),
                annotations: BTreeMap::new(),
            }));
            output.push((call, Some(key)));
        }
        active.parts.extend(normal);
        let evidence = &outcome.evidence;
        let candidate = ResponseCandidate {
            id: active.binding.response.clone(),
            metadata: metadata(evidence),
            safe_detail: None,
            finish_reason: if output.iter().any(|(_, key)| key.is_some()) {
                FinishReason::ToolRequest
            } else {
                FinishReason::Stop
            },
            parts: std::mem::take(&mut active.parts),
            usage: evidence.usage.usage.clone(),
        };
        let facts = ModelResponseFacts {
            attempt: candidate.metadata.attempt.clone(),
            response: candidate.id.clone(),
            call_id: candidate.metadata.call_id.clone(),
            transport: candidate.metadata.transport,
            finish: if output.is_empty() {
                candidate.finish_reason
            } else {
                FinishReason::ToolRequest
            },
            usage: candidate.usage.counts,
        };
        let observed = drive_io(
            session,
            handle,
            control,
            entered.hooks_with(Entry::Response(&facts), None, Some(&active.current.fence)),
        )
        .await;
        let accepted = self.acceptance(
            &candidate,
            &active.surface,
            observed,
            !evidence.native_effects.is_empty(),
        );
        let disposition = self.disposition(accepted.as_ref().err());
        self.exit_live_attempt(entered, &mut active.hooks, disposition)
            .await;
        if accepted.is_err() {
            self.emit(
                HarnessObservation::ModelResponse {
                    response: candidate.id.clone(),
                    accepted: false,
                },
                true,
            )
            .await;
        }
        let (response, batch) = accepted?;
        if self.has_required_cleanup(active.hooks.issue_base) {
            return Err(live_error("realtime_cleanup_failed"));
        }
        if active.current.fence.is_cancelled()
            || !self.steering.commit_attempt(&active.binding.attempt, false)
        {
            return Ok(());
        }
        if !response.parts.is_empty() {
            self.memory.accept(&response.id);
            self.observe_accepted_calls(&response, &active.surface)
                .await;
            self.append_accepted_response(response, &batch);
            self.emit_memory().await;
        }
        self.emit(
            HarnessObservation::ModelResponse {
                response: candidate.id.clone(),
                accepted: true,
            },
            true,
        )
        .await;
        if !batch.slots().is_empty() {
            let settle = self.settle_batch(entered, &active.surface, &candidate.parts, None);
            if matches!(
                Box::pin(drive_io(session, handle, control, settle)).await?,
                StepEnd::Suspended
            ) {
                return Err(live_error("realtime_deferred_unavailable"));
            }
        }
        if active.current.fence.is_cancelled() {
            return Ok(());
        }
        for (call, key) in output {
            if handle.is_closing() {
                control.close();
                return Ok(());
            }
            let value = match key {
                Some(key) => self.live_result(&key)?,
                None => match (
                    &desktop,
                    active.current.stamp,
                    serde_json::from_str::<OverlayUpdate>(&call.arguments),
                ) {
                    (Some(desktop), Some(stamp), Ok(update))
                        if live.check_grant(&desktop_owner(), OVERLAY) =>
                    {
                        desktop.overlay_for(stamp, update).map_or_else(
                            |error| json!({"reason":error.to_string()}),
                            |revision| json!({"revision":revision}),
                        )
                    }
                    _ => json!({"reason":"desktop_overlay_denied"}),
                }
                .to_string(),
            };
            if !live.model_authorized() || active.current.fence.is_cancelled() {
                return Err(live_error("realtime_result_revoked"));
            }
            match drive_io(
                session,
                handle,
                control,
                handle.send_result(call.call, value),
            )
            .await
            {
                ResultDelivery::Confirmed(_) => (),
                ResultDelivery::NotSent(failure) => return Err(failure),
                ResultDelivery::Unknown(_) => return Err(live_error("realtime_result_unknown")),
            }
        }
        Ok(())
    }

    fn live_result(&self, key: &CallKey) -> Result<String, SafeFailure> {
        let Some(Message::Request(request)) = self.history.messages.last() else {
            return Err(live_error("realtime_result_unsettled"));
        };
        let reply = request
            .parts
            .get(key.ordinal as usize)
            .filter(|part| match part {
                RequestPart::ToolReturn(reply) => reply.call == *key,
                RequestPart::RetryPrompt {
                    call: Some(call), ..
                } => call == key,
                _ => false,
            })
            .ok_or_else(|| live_error("realtime_result_unsettled"))?;
        let RequestPart::ToolReturn(reply) = reply else {
            return serde_json::to_string(reply).map_err(|_| live_error("realtime_result_invalid"));
        };
        if matches!(&reply.disposition, CallDisposition::Failed(error) if error.effect == Some(EffectDisposition::UnknownEffect))
            || matches!(
                &reply.disposition,
                CallDisposition::Interrupted { .. } | CallDisposition::Retained { .. }
            )
        {
            return Err(live_error("realtime_result_unsettled"));
        }
        serde_json::to_string(reply).map_err(|_| live_error("realtime_result_invalid"))
    }

    fn settle_live_usage(&mut self, live: &LiveRun, evidence: &GenerationEvidence, hold: bool) {
        let started = self
            .recovery
            .lock()
            .generation
            .as_ref()
            .map_or_else(OffsetDateTime::now_utc, |generation| {
                generation.request_start
            });
        let metadata = metadata(evidence);
        if let Err(error) = self.record_evidence(
            live,
            evidence,
            Some(&metadata),
            None,
            GenerationPurpose::Realtime,
            |model| valuation(live, &metadata, model, started, &evidence.usage.usage),
        ) {
            self.model_cleanup(error);
        }
        self.retain_evidence(evidence, hold);
        if !hold {
            self.release_live_reservation(&evidence.binding);
        }
    }

    fn reserve_live(&self, live: &LiveRun, binding: &GenerationBinding) -> Result<(), SafeFailure> {
        let mut ledger = self.recovery.lock();
        if live
            .configuration
            .limits()
            .budget
            .exhausted(ledger.totals())
        {
            return Err(usage_limit());
        }
        ledger.reserve(binding.contribution.clone(), RECORD_RESERVATION)?;
        ledger.generation = Some(GenerationAccounting {
            contribution: binding.contribution.clone(),
            request_start: OffsetDateTime::now_utc(),
            pricing: live.configuration.checkpoint_pricing(),
        });
        Ok(())
    }

    fn release_live_reservation(&self, binding: &GenerationBinding) {
        let mut ledger = self.recovery.lock();
        ledger.settle(&binding.contribution);
        ledger.generation = None;
    }
}

async fn enter_live_step(
    entered: &mut EnteredRun,
    hooks: &mut LiveHooks,
) -> Result<(), SafeFailure> {
    if hooks.step_entered.is_none() {
        entered
            .hooks(Entry::Step(&hooks.step), Some(hooks.step_entered.insert(0)))
            .await?;
    }
    Ok(())
}

impl Active {
    fn observe(&mut self, event: RealtimeEvent) -> Option<LiveOutput> {
        match event {
            RealtimeEvent::FunctionCall {
                call,
                name,
                arguments,
            } if call.response() == &self.binding.response => {
                self.calls.push(FunctionCall {
                    call,
                    name,
                    arguments,
                });
                None
            }
            RealtimeEvent::TextDone { part, text } if part.response == self.binding.response => {
                self.parts
                    .push(ResponsePart::Content(Content::Text(text.clone())));
                Some(LiveOutput::TextFinal { part, text })
            }
            RealtimeEvent::TranscriptDone { part, text }
                if part.response == self.binding.response =>
            {
                self.parts
                    .push(ResponsePart::Content(Content::Text(text.clone())));
                Some(LiveOutput::TranscriptFinal { part, text })
            }
            RealtimeEvent::AudioDone(part) if part.response == self.binding.response => {
                Some(LiveOutput::AudioFinal { part })
            }
            RealtimeEvent::TextDelta { part, text } if part.response == self.binding.response => {
                Some(LiveOutput::Text { part, text })
            }
            RealtimeEvent::AudioDelta { part, audio } if part.response == self.binding.response => {
                Some(LiveOutput::Audio { part, pcm16: audio })
            }
            RealtimeEvent::TranscriptDelta { part, text }
                if part.response == self.binding.response =>
            {
                Some(LiveOutput::Transcript { part, text })
            }
            _ => None,
        }
    }
}

fn metadata(evidence: &GenerationEvidence) -> StreamMetadata {
    let binding = &evidence.binding;
    StreamMetadata {
        requested_id: binding.route.model_id.clone(),
        selected_id: binding.route.model_id.clone(),
        served_id: evidence.served_id.clone(),
        service_tier: evidence.service_tier.clone(),
        origin: binding.route.origin.clone(),
        transport: Transport::WebSocket,
        provider_response_id: evidence.provider_response_id.clone(),
        attempt: binding.attempt.clone(),
        call_id: evidence.call_id.clone(),
        contribution: binding.contribution.clone(),
    }
}

// No successor response is admitted while a tool or its result settles. Continue polling the sole
// event reader so unrelated item acknowledgements cannot backpressure the result's own ACK.
async fn drive_io<T>(
    session: &mut RealtimeSession,
    handle: &RealtimeHandle,
    control: &LiveControl,
    operation: impl Future<Output = T> + Send,
) -> T {
    tokio::pin!(operation);
    loop {
        tokio::select! {
            biased;
            () = handle.closing() => {
                control.close();
                return operation.await;
            }
            event = session.next() => match event {
                Some(RealtimeEvent::InputAcknowledged(receipt)) => if let Some(desktop) = &control.desktop { desktop.acknowledge(&receipt); },
                Some(_) => (),
                None => {
                    control.close();
                    return operation.await;
                }
            },
            result = &mut operation => return result,
        }
    }
}

async fn cancelled_attempt(cancel: Option<&CancellationToken>) {
    match cancel {
        Some(cancel) => cancel.cancelled().await,
        None => pending().await,
    }
}

async fn next_frame(desktop: Option<&DesktopController>) -> crate::realtime::desktop::FrameOffer {
    match desktop {
        Some(desktop) => desktop.next_frame().await,
        None => pending().await,
    }
}

fn desktop_environment(live: &LiveRun) -> Option<Environment> {
    live.borrowed_environment.clone().or_else(|| {
        live.environment
            .as_ref()
            .map(crate::environment::EnvironmentOwner::view)
    })
}

fn desktop_owner() -> CapabilityId {
    CapabilityId::new(NATIVE_OWNER)
}

/// A dispatch prepared against the basis captured before this response was requested.
#[derive(Clone)]
pub(super) struct DesktopDispatch {
    desktop: DesktopController,
    environment: Environment,
    model: RealtimeHandle,
    pub(super) basis: InputBasis,
}

impl DesktopDispatch {
    pub(super) async fn invoke(
        &self,
        batch: InputBatch,
        cancel: CancellationToken,
        authorize: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> ToolResult {
        let model = self.model.clone();
        match self
            .desktop
            .batch(
                self.environment.clone(),
                Some(self.basis.clone()),
                batch,
                cancel,
                Arc::new(move || !model.is_closing() && authorize()),
            )
            .await
        {
            Ok(report) if report.uncertain_step.is_none() && report.input_cleanup_complete => {
                ToolResult::Succeeded(Ok(vec![Content::Structured {
                    role: BATCH.into(),
                    value: json!(report),
                }]))
            }
            Ok(_) => {
                let mut failure = desktop_failure(DesktopError::InputBlocked);
                failure.effect = Some(EffectDisposition::UnknownEffect);
                ToolResult::Failed(failure)
            }
            Err(error) => ToolResult::Failed(desktop_failure(error)),
        }
    }
}

fn batch_tool() -> Candidate {
    let point = point_schema();
    let mut declaration = ToolDeclaration::new(
        BATCH,
        json!({"type":"object","additionalProperties":false,
        "required":["observation_id","steps"],"properties":{"observation_id":{"const":"live"},
        "steps":{"type":"array","minItems":1,"maxItems":8,"items":{"oneOf":[
            step_schema("move", "at", &point), step_schema("click", "at", &point),
            step_schema("key", "key", &json!({"type":"string","maxLength":64})),
            step_schema("text", "text", &json!({"type":"string","maxLength":4096}))
        ]}}}}),
    );
    declaration.description = Some("Apply 1–8 native steps against the confirmed live image using normalized_1000 coordinates.".into());
    declaration.ordering = OrderingPolicy::BatchSequential;
    declaration.grant = Some(BATCH.into());
    Candidate {
        tool: RegisteredTool::desktop_batch(declaration),
        owner: desktop_owner(),
        allows_dependencies: false,
        allows_objects: false,
        grant_declared: true,
    }
}

fn point_schema() -> Value {
    let axis = json!({"type":"integer","minimum":0,"maximum":1000});
    json!({"type":"object","additionalProperties":false,"required":["x","y"],"properties":{"x":axis,"y":axis}})
}

fn step_schema(kind: &str, field: &str, schema: &Value) -> Value {
    json!({"type":"object","additionalProperties":false,"required":["type",field],"properties":{"type":{"const":kind}, (field):schema}})
}

fn overlay_tool() -> ToolSchemaSpec {
    let point = point_schema();
    let bounds = |kind: &str| json!({"type":"object","additionalProperties":false,"required":["type","from","to"],"properties":{"type":{"const":kind},"from":point,"to":point}});
    ToolSchemaSpec {
        name: OVERLAY.into(),
        kind: ToolKind::Function,
        schema: json!({
        "type":"object","description":"Replace the transient overlay using normalized_1000 coordinates. Empty items and no cursor clear it.",
        "additionalProperties":false,"required":["items"],"properties":{"items":{"type":"array","maxItems":16,"items":{"oneOf":[
            bounds("box"), bounds("ellipse"), bounds("arrow"), step_schema("point", "at", &point),
            {"type":"object","additionalProperties":false,"required":["type","at","text"],"properties":{"type":{"const":"label"},"at":point,"text":{"type":"string","maxLength":512}}}
        ]}},"virtual_cursor":point}}),
    }
}

fn live_error(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        code,
        "The live Run could not complete the requested operation.",
    )
}

pub(super) fn desktop_failure(error: DesktopError) -> SafeFailure {
    let mut failure = failure(
        ErrorKind::ToolOrExecution,
        &error.to_string(),
        "The live desktop refused the requested operation.",
    );
    failure.effect = Some(if error == DesktopError::InputUnknown {
        EffectDisposition::UnknownEffect
    } else {
        EffectDisposition::NotDispatched
    });
    failure
}
