use crate::capability::RunFact;
use std::{
    collections::{BTreeMap, VecDeque},
    future::{Future, pending},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use owlagent_core::BoxFuture;
use owlagent_core::{
    BytesValue, CallArguments, CallDisposition, CallKey, Content, ContinuationSource,
    EffectDisposition, ErrorKind, InputKey, MediaSource, Message, ModelRequest, RequestPart,
    ResponseId, ResponsePart, ResponseStatus, SafeFailure, ToolCallPart, ToolReturnPart,
};
use owlagent_model::{
    AdmittedGeneration, CancellationToken, FinishReason, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationEvidence, GenerationLimits,
    NewGenerationReason, ResponseCandidate, StreamMetadata, ToolDefinition, Transport,
    realtime::{
        InputReceipt, LiveCall, OutputMode, OutputPart, Playback, RealtimeAudioFormat,
        RealtimeBinding, RealtimeClose, RealtimeConfig, RealtimeEvent, RealtimeHandle,
        RealtimeHistory, RealtimeHistoryRole, RealtimeHistoryTurn, RealtimeInput, RealtimeModel,
        RealtimeResultImage, RealtimeSession, RealtimeToolResult, RealtimeTruncation,
        ReconnectPolicy, ResponseEnd, ResponseOutcome, ResultDelivery, ResultSend,
    },
};
use serde_json::{Value, json};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot, watch};

use super::{
    AttemptFacts, EnteredRun, ModelRequestFacts, ModelResponseFacts, RunDisposition, RunEvent,
    RunObservation, RunResult, RunStream, StepFacts, StreamTruncated,
    bindings::{
        AdmissionState, GateExpectation, GenerationGate, LiveRun, check_running, interrupted,
    },
    driver::RunDriver,
    generation::{GenerationPurpose, usage_limit, valuation},
};
use crate::capability::{MessageProjection, RequestView, StepDraft};
use crate::{
    capability::CapabilityId,
    composition::AcceptedOutput,
    environment::{Action, Environment},
    failure,
    realtime::{
        DesktopController, DesktopError, LiveDesktopConfig, OverlayUpdate, desktop::ControlScope,
    },
    steering::Phase,
    tools::{
        PermissionMode, Tool, ToolDeclaration, ToolSource,
        registration::ValidatedInvocation,
        surface::{Candidate, NATIVE_OWNER, PreparedSurface, Target, identity},
    },
    usage::{GenerationAccounting, RECORD_RESERVATION, UsageRecoveryHandle},
};

const OVERLAY: &str = "overlay_set";

fn validate_manual_image(
    policy: &crate::capability::media::MediaProjection,
    mime: &str,
    size: usize,
) -> Result<(), SafeFailure> {
    use crate::capability::media::MediaKind;
    if policy.profile.image.support == Some(owlagent_model::Support::No)
        || policy
            .profile
            .image
            .mime_types
            .as_ref()
            .is_some_and(|types| !types.contains(mime))
        || policy
            .content
            .accepted_media
            .as_ref()
            .is_some_and(|kinds| !kinds.contains(&MediaKind::Image))
    {
        return Err(live_error("realtime_input_media_unsupported"));
    }
    if policy.content.max_media_items == Some(0)
        || policy
            .content
            .max_binary_bytes
            .is_some_and(|limit| size > limit)
        || policy
            .images
            .as_ref()
            .is_some_and(|images| images.max_images == 0 || size > images.max_encoded_bytes)
    {
        return Err(live_error("realtime_input_media_limit"));
    }
    Ok(())
}

pub(crate) fn seed_history(
    messages: &[Message],
    skip: Option<&InputKey>,
) -> Vec<RealtimeHistoryTurn> {
    use super::context_recovery::content_text;
    let mut turns = Vec::new();
    for message in messages {
        let mut content = Vec::new();
        let role = match message {
            Message::Request(request) => {
                for part in &request.parts {
                    match part {
                        RequestPart::UserInput {
                            input,
                            content: items,
                            ..
                        } if skip != Some(input) => content.extend(items.iter().map(content_text)),
                        RequestPart::Continuation { context, .. }
                        | RequestPart::RetryPrompt {
                            content: context, ..
                        } => content.extend(context.iter().map(content_text)),
                        RequestPart::ToolReturn(reply) => {
                            content.push(format!(
                                "[Historical tool result #{} {:?}]",
                                reply.call.ordinal, reply.disposition
                            ));
                            content.extend(reply.content.iter().map(content_text));
                        }
                        RequestPart::Instructions { .. } | RequestPart::UserInput { .. } => (),
                    }
                }
                RealtimeHistoryRole::User
            }
            Message::Response(response) => {
                for part in &response.parts {
                    match part {
                        ResponsePart::Content(item) => content.push(content_text(item)),
                        ResponsePart::ToolCall(call) => content.push(format!(
                            "[Historical tool call #{} {} {:?}]",
                            call.key.ordinal, call.tool_name, call.arguments
                        )),
                        ResponsePart::NativeToolCall(_) | ResponsePart::NativeToolResult(_) => {
                            content.push("[Historical provider-native tool activity]".into());
                        }
                        _ => (),
                    }
                }
                if response.status == ResponseStatus::InterruptedPrefix {
                    content.push("[Interrupted response prefix]".into());
                }
                RealtimeHistoryRole::Assistant
            }
        };
        if !content.is_empty() {
            turns.push(RealtimeHistoryTurn {
                role,
                text: content.join("\n"),
            });
        }
    }
    turns
}

fn live_tool_result(
    reply: &ToolReturnPart,
    computer: bool,
    browser: bool,
) -> Result<(RealtimeToolResult, Option<Action>), SafeFailure> {
    let mut images = Vec::new();
    let mut text = Vec::new();
    let mut geometry = None;
    let mut desktop_action = None;
    for part in &reply.content {
        match part {
            Content::Text(_) => {
                geometry = None;
                text.push(part.clone());
            }
            Content::Structured { role, value } => {
                geometry = value
                    .get("screenshot")
                    .and_then(Value::as_str)
                    .and_then(|id| {
                        if computer && role == "computer" {
                            // Trusted Computer geometry, also retained through CodeAct.
                            let action = if value.get("source_observation_id").is_some() {
                                Action::ComputerZoom
                            } else {
                                Action::ComputerObserve
                            };
                            Some((id, Some(action)))
                        } else if browser && role == "browser" {
                            Some((id, None))
                        } else {
                            None
                        }
                    });
                text.push(part.clone());
            }
            Content::Image {
                media_type,
                source: MediaSource::Bytes(BytesValue::Inline(bytes)),
                ..
            } if reply.disposition == CallDisposition::Returned
                && media_type == "image/jpeg"
                && !bytes.is_empty() =>
            {
                let (id, action) = geometry
                    .take()
                    .ok_or_else(|| live_error("realtime_result_media_unsupported"))?;
                if action == Some(Action::ComputerZoom) || desktop_action.is_none() {
                    desktop_action = action;
                }
                images.push(RealtimeResultImage {
                    id: id.into(),
                    mime: media_type.clone(),
                    bytes: bytes.clone(),
                });
            }
            _ => return Err(live_error("realtime_result_media_unsupported")),
        }
    }
    let output = serde_json::to_string(&ToolReturnPart {
        call: reply.call.clone(),
        disposition: reply.disposition.clone(),
        content: text,
        annotations: reply.annotations.clone(),
    })
    .map_err(|_| live_error("realtime_result_invalid"))?;
    Ok((RealtimeToolResult { output, images }, desktop_action))
}

fn commit_desktop_supplement(
    scope: Option<&ControlScope>,
    environment: Option<&Environment>,
    action: Action,
    current: impl FnOnce() -> bool,
    write: impl FnOnce(),
) {
    let (Some(scope), Some(environment)) = (scope, environment) else {
        return;
    };
    let Some(share) = &scope.share else {
        return;
    };
    let actions: &[Action] = if action == Action::ComputerZoom {
        &[Action::ComputerObserve, Action::ComputerZoom]
    } else {
        &[Action::ComputerObserve]
    };
    let _ = environment.commit_desktop_supplement(
        share.mount,
        actions,
        || {
            actions
                .iter()
                .all(|action| scope.check(*action, false).is_ok())
                && current()
        },
        || {
            scope.commit(action, false, || {
                write();
                Ok(())
            })
        },
    );
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LiveOutput {
    Text { part: OutputPart, text: String },
    Audio { part: OutputPart, pcm16: Bytes },
    Transcript { part: OutputPart, text: String },
    TextFinal { part: OutputPart, text: String },
    TranscriptFinal { part: OutputPart, text: String },
    AudioFinal { part: OutputPart },
}

#[cfg(feature = "otel")]
impl LiveOutput {
    fn has_content(&self) -> bool {
        match self {
            Self::Text { text, .. }
            | Self::TextFinal { text, .. }
            | Self::Transcript { text, .. }
            | Self::TranscriptFinal { text, .. } => !text.is_empty(),
            Self::Audio { pcm16, .. } => !pcm16.is_empty(),
            Self::AudioFinal { .. } => false,
        }
    }
}

/// Poll this stream while issuing input through its separate handle. The Run result uses
/// the ordinary terminal boundary; live media is not the Agent's typed business output.
pub struct LiveSession<O> {
    stream: RunStream<O>,
    handle: LiveHandle,
}

impl<O> LiveSession<O> {
    pub(crate) fn new(stream: RunStream<O>, handle: LiveHandle) -> Self {
        Self { stream, handle }
    }

    #[must_use]
    pub fn handle(&self) -> LiveHandle {
        self.handle.clone()
    }

    /// # Errors
    /// The stream closed without a terminal result.
    pub async fn collect(mut self) -> Result<RunResult<O>, StreamTruncated> {
        while let Some(event) = self.next().await {
            if let RunEvent::Result(event) = event {
                return Ok(event.result);
            }
        }
        Err(StreamTruncated)
    }
}

impl<O> Stream for LiveSession<O> {
    type Item = RunEvent<O>;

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

#[derive(Default)]
pub(super) struct LiveOptions {
    pub(super) output: Option<OutputMode>,
    pub(super) input_audio: Option<RealtimeAudioFormat>,
    pub(super) input_transcription: Option<bool>,
    pub(super) truncation: Option<RealtimeTruncation>,
    pub(super) reconnect: Option<ReconnectPolicy>,
}

struct LiveControl {
    options: LiveOptions,
    pending: Mutex<VecDeque<RealtimeEvent>>,
    desktop: Option<DesktopController>,
    closing: CancellationToken,
    current: Mutex<Option<Current>>,
    unconfirmed: watch::Sender<Option<ResultSend>>,
    transport_epoch: AtomicU64,
}

#[derive(Clone)]
struct Current {
    response: ResponseId,
    fence: CancellationToken,
    steering: CancellationToken,
    desktop: Option<ControlScope>,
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

    /// Observe unconfirmed tool-result delivery without treating it as execution failure.
    #[must_use]
    pub fn subscribe_delivery_unconfirmed(&self) -> watch::Receiver<Option<ResultSend>> {
        self.shared.unconfirmed.subscribe()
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
        if let (Some(policy), RealtimeInput::Image { mime, bytes }) =
            (&connection.run.media_projection, &input)
        {
            validate_manual_image(policy, mime, bytes.len())?;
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
        let desktop = self.desktop.as_ref().map(DesktopController::scope);
        let current = Current {
            response,
            fence: steering.child_token(),
            steering,
            desktop,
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
    pub(super) initial_input: Option<InputKey>,
    history: RealtimeHistory,
    model: Arc<dyn RealtimeModel>,
    requests: mpsc::Receiver<Generate>,
    control: Arc<LiveControl>,
    connected: watch::Sender<Option<Connection>>,
    close_evidence: watch::Sender<Option<Arc<RealtimeClose>>>,
}

impl LiveStart {
    pub(super) fn check_binding(
        &self,
        adapter: &owlagent_model::ModelAdapter,
    ) -> Result<(), SafeFailure> {
        // A route does not identify the endpoint or credential source of a socket owner.
        if let owlagent_model::ModelAdapter::Realtime(bound) = adapter
            && !Arc::ptr_eq(bound, &self.model)
        {
            return Err(super::configuration::binding_failure(
                "realtime_adapter_mismatch",
                "Pass the same realtime adapter to the Run and its Host binding.",
            ));
        }
        Ok(())
    }

    pub(super) fn new(
        model: Arc<dyn RealtimeModel>,
        desktop: Option<LiveDesktopConfig>,
        options: LiveOptions,
    ) -> (Self, LiveHandle) {
        let (request, requests) = mpsc::channel(1);
        let (connected, read) = watch::channel(None);
        let (close_evidence, evidence) = watch::channel(None);
        let control = Arc::new(LiveControl {
            options,
            pending: Mutex::default(),
            desktop: desktop.map(DesktopController::new),
            current: Mutex::new(None),
            closing: CancellationToken::new(),
            unconfirmed: watch::channel(None).0,
            transport_epoch: AtomicU64::new(0),
        });
        let start = Self {
            initial_input: None,
            history: RealtimeHistory::default(),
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
    progress: Arc<Mutex<AdmissionState>>,
    fence: CancellationToken,
    #[cfg(feature = "otel")]
    dispatch: Option<Arc<super::generation::DispatchSpan>>,
}

struct LiveAdmission {
    run: LiveRun,
    control: Arc<LiveControl>,
    admitted_epoch: AtomicU64,
    ledger: UsageRecoveryHandle,
    next: Mutex<Option<Reserved>>,
}

impl GenerationAdmission for LiveAdmission {
    fn admit(
        &self,
        request: GenerationAdmissionRequest,
    ) -> BoxFuture<'_, Result<AdmittedGeneration, SafeFailure>> {
        Box::pin(async move {
            let reserved = self
                .next
                .lock()
                .expect("realtime reservation")
                .take()
                .filter(|reserved| reserved.binding == request.binding)
                .ok_or_else(|| live_error("generation_permit_denied"))?;
            // A create queued during reconnect belongs to the socket that admits it.
            // The owner serializes admission, the write and subsequent transport resets.
            self.admitted_epoch.store(
                self.control.transport_epoch.load(Ordering::Acquire),
                Ordering::Release,
            );
            let mut run = self.run.clone();
            run.cancellation = reserved.fence;
            let expected = GateExpectation {
                binding: &reserved.binding,
                reason: NewGenerationReason::Realtime,
                ledger: &self.ledger,
                admission: &reserved.progress,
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

#[cfg(feature = "otel")]
impl LiveHooks {
    fn finish_dispatch(&mut self, evidence: &GenerationEvidence) {
        // The admission callback releases its reference before create_response returns.
        if let Some(mut span) = self.dispatch.take() {
            Arc::get_mut(&mut span)
                .expect("settled live admission")
                .evidence(evidence);
        }
    }
}

struct FunctionCall {
    call: LiveCall,
    name: String,
    arguments: String,
}

enum LiveSegment<'a> {
    Tools(
        &'a GenerationEvidence,
        &'a BTreeMap<LiveCall, CancellationToken>,
    ),
    Final(&'a ResponseOutcome),
}

struct Active {
    current: Current,
    transport_epoch: u64,
    before_tools: Option<usize>,
    binding: GenerationBinding,
    calls: Vec<FunctionCall>,
    parts: Vec<ResponsePart>,
    surface: Arc<PreparedSurface>,
    hooks: LiveHooks,
}

struct LiveRounds {
    first: Option<LiveHooks>,
    active: Option<Active>,
    initial_text: VecDeque<String>,
    summary_cursor: u64,
}

struct LiveHooks {
    step: StepFacts,
    step_entered: bool,
    attempt: Option<(AttemptFacts, usize)>,
    #[cfg(feature = "otel")]
    dispatch: Option<Arc<super::generation::DispatchSpan>>,
    #[cfg(feature = "otel")]
    attempt_span: Option<crate::otel::Operation>,
    issue_base: usize,
}

#[derive(PartialEq)]
struct LiveDeclaration {
    temperature: Option<serde_json::Number>,
    max_output_tokens: Option<u64>,
    messages: MessageProjection,
    instructions: String,
    tools: Vec<ToolDefinition>,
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
    ) -> BoxFuture<'a, Result<Option<AcceptedOutput>, SafeFailure>> {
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
                        !start
                            .model
                            .permits_egress(&hosts.iter().map(String::as_str).collect::<Vec<_>>())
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
                control: start.control.clone(),
                admitted_epoch: AtomicU64::new(0),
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
            let (mut session, declared, initial_text) = match connected {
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
                initial_text,
                summary_cursor: 0,
            };
            let handle = session.handle();
            let count = Self::send_initial(
                &live,
                &handle,
                &mut session,
                &start.control,
                &rounds.initial_text,
            )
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
            self.stop_background_compaction(&live).await;
            start.control.close();
            start.connected.send_replace(None);
            let close = session.close().await;
            self.incorporate_live_input(
                &start.history,
                &mut rounds.initial_text,
                rounds.active.as_ref(),
            );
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
                if let Some(evidence) = close
                    .unresolved_generation
                    .as_deref()
                    .filter(|e| e.binding == active.binding)
                {
                    #[cfg(feature = "otel")]
                    active.hooks.finish_dispatch(evidence);
                    self.settle_live_usage(&live, evidence, true);
                } else if let Some(outcome) = close
                    .response
                    .as_deref()
                    .filter(|e| e.evidence.binding == active.binding)
                {
                    #[cfg(feature = "otel")]
                    active.hooks.finish_dispatch(&outcome.evidence);
                    self.settle_live_usage(&live, &outcome.evidence, false);
                } else {
                    self.release_live_reservation(&active.binding);
                }
                self.exit_live_round(entered, &mut active.hooks, disposition)
                    .await;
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
    ) -> Result<Option<(RealtimeSession, LiveDeclaration, VecDeque<String>)>, SafeFailure> {
        if entered
            .live()
            .chain
            .layers
            .iter()
            .any(|layer| layer.hooks.requires_driver_actions())
        {
            return Err(live_error("realtime_driver_action_unsupported"));
        }
        // Enter the first step before preparing its socket declaration. The actual manual
        // response prepares again within that step and must match the declared wire surface.
        enter_live_step(self, entered, first).await?;
        self.process_history(entered).await?;
        let (_, declared) = self.prepare_live(entered, &first.step, start).await?;
        let mut config = RealtimeConfig::new(entered.live().identity.history.thread_id.clone());
        {
            let options = &start.control.options;
            config.output = options.output.unwrap_or(config.output);
            config.input_audio = options.input_audio;
            config.input_transcription = options
                .input_transcription
                .unwrap_or(config.input_transcription);
            config.truncation = options.truncation.unwrap_or(config.truncation);
            config.reconnect = options.reconnect.unwrap_or(config.reconnect);
        }
        config.temperature.clone_from(&declared.temperature);
        config.max_output_tokens = declared.max_output_tokens;
        config.instructions.clone_from(&declared.instructions);
        config.tools.clone_from(&declared.tools);
        let projected = self.project_messages(&declared.messages)?;
        let messages = &projected.as_ref().unwrap_or(&self.history).messages;
        config.history = seed_history(messages, start.initial_input.as_ref());
        let initial_text = Self::initial_text(messages, start.initial_input.as_ref());
        let files = self.memory.files.clone();
        let memory = if let Some(files) = &files {
            let projection = tokio::select! {
                biased;
                () = start.control.closing.cancelled() => return Ok(None),
                failure = interrupted(&self.cancellation, self.deadline) => return Err(failure),
                projection = files.project_context() => projection,
            };
            let mut delivered = std::collections::BTreeSet::new();
            for (index, _, text) in projection.blocks() {
                config.history.push(RealtimeHistoryTurn {
                    role: RealtimeHistoryRole::User,
                    text: text.to_owned(),
                });
                delivered.insert(index);
            }
            Some((projection, delivered))
        } else {
            None
        };
        config.history_cursor = Some(start.history.clone());
        let control = start.control.clone();
        config.transport_reset = Some(Arc::new(move |reset| {
            control.transport_epoch.fetch_add(1, Ordering::AcqRel);
            if let Some(desktop) = &control.desktop {
                desktop.transport_reset(reset);
            }
        }));
        let session = tokio::select! {
            biased;
            () = start.control.closing.cancelled() => return Ok(None),
            failure = interrupted(&self.cancellation, self.deadline) => return Err(failure),
            result = start.model.connect(config, admission, cancel) => result?,
        };
        if let Some((projection, delivered)) = memory {
            projection.confirm_live_opening(&delivered);
        }
        Ok(Some((session, declared, initial_text)))
    }

    fn live_hooks(&self) -> LiveHooks {
        LiveHooks {
            step: StepFacts {
                ordinal: self.step_ordinal,
                reason: NewGenerationReason::Realtime,
                disposition: None,
            },
            step_entered: false,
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
        let chain = entered.live().chain.clone();
        let declaration = chain
            .around(
                StepDraft {
                    facts: step.clone(),
                },
                |_| async {
                    chain
                        .around(RequestView::default(), |request| {
                            self.live_declaration(entered, step, start, request)
                        })
                        .await
                },
            )
            .await?;
        if !chain.drain_messages(&mut self.issues).is_empty() || self.has_required_cleanup(0) {
            return Err(live_error("realtime_driver_action_unsupported"));
        }
        Ok(declaration)
    }

    async fn live_declaration(
        &mut self,
        entered: &mut EnteredRun,
        step: &StepFacts,
        start: &LiveStart,
        request: RequestView,
    ) -> Result<(Arc<PreparedSurface>, LiveDeclaration), SafeFailure> {
        let live = entered.live().clone();
        let desktop = start.control.desktop.as_ref();
        let extras = (desktop.is_some()
            && self.definition.0.permissions.resolve(
                &identity(&ToolSource::Native, OVERLAY, None)?,
                PermissionMode::Allow,
            ) == PermissionMode::Allow
            && live.check_grant(&desktop_owner(), OVERLAY)
            && start.model.profile().capabilities.function_tools == owlagent_model::Support::Yes)
            .then(overlay_candidate)
            .into_iter()
            .collect();
        let (surface, _, _) = self
            .prepare_surface_with(entered, step, extras, true, desktop)
            .await?;
        let mut snapshot = self.request_snapshot(entered, step, false).await?;
        self.attach_surface(&mut snapshot, &surface);
        let mut options = owlagent_model::ProjectionOptions {
            settings: live.settings.clone(),
            tools: live.native_tools.clone(),
            ..Default::default()
        };
        Self::project_request(&request, &live, &mut snapshot, &mut options).await?;
        let temperature = options.settings.temperature.take();
        let max_output_tokens = options.settings.max_output_tokens.take();
        if !options.tools.is_empty()
            || options.settings != owlagent_model::RequestSettings::default()
        {
            return Err(live_error("realtime_request_projection_unsupported"));
        }
        let mut instructions = Vec::new();
        for (_, block) in snapshot.ordered_instructions()? {
            if block.role.is_some() {
                return Err(live_error("realtime_instruction_role_unsupported"));
            }
            instructions.push(block.text);
        }
        if snapshot
            .data
            .iter()
            .any(|data| data.kind != owlagent_core::ContextGroup::EnvironmentContext)
        {
            return Err(live_error("realtime_context_data_unsupported"));
        }
        let tools = surface
            .tools()
            .iter()
            .filter(|tool| {
                matches!(tool, ToolDefinition::Function { .. })
                    && surface.direct(tool.name()).is_some_and(|target| {
                        if target.candidate.tool.computer_coordinates().is_some() {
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
        // Project aliases directly from the scoped Environment, not from contributor text.
        let alias_outline = tools
            .iter()
            .filter_map(|tool| {
                let target = surface.direct(tool.name())?;
                let view = live.environment_for(&target.candidate.owner)?;
                let outline = view.outline();
                Some((
                    target.candidate.owner.as_str().to_owned(),
                    outline
                        .mounts
                        .into_iter()
                        .map(|mount| (mount.alias, mount.default))
                        .collect::<BTreeMap<_, _>>(),
                ))
            })
            .filter(|(_, aliases)| !aliases.is_empty())
            .collect::<BTreeMap<_, _>>();
        if !alias_outline.is_empty() {
            instructions.push(format!(
                "Available Environment aliases by tool owner (true marks a default): {}",
                json!(alias_outline)
            ));
        }
        Ok((
            surface,
            LiveDeclaration {
                temperature,
                max_output_tokens,
                messages: snapshot.messages,
                instructions: instructions.join("\n\n"),
                tools,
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
                .finish_attempt(attempt, count, &mut self.issues)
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
        if hooks.step_entered {
            let chain = &entered.live().chain;
            if let Err(error) = chain
                .observe(&crate::capability::RunFact::StepFinished(
                    hooks.step.clone(),
                ))
                .await
            {
                self.model_cleanup(error);
            }
            if !chain.drain_messages(&mut self.issues).is_empty() {
                self.model_cleanup(live_error("realtime_driver_action_unsupported"));
            }
            if let Err(issue) = entered.commit_state() {
                self.issues.push(*issue);
            }
        }
    }

    fn initial_text(messages: &[Message], input: Option<&InputKey>) -> VecDeque<String> {
        input.map_or_else(VecDeque::new, |key| {
            crate::checkpoint::compaction::request_parts(messages)
                .filter_map(|part| match part {
                    RequestPart::UserInput { input, content, .. } if input == key => Some(content),
                    _ => None,
                })
                .flatten()
                .map(super::context_recovery::content_text)
                .collect()
        })
    }

    async fn send_initial(
        live: &LiveRun,
        handle: &RealtimeHandle,
        session: &mut RealtimeSession,
        control: &LiveControl,
        text: &VecDeque<String>,
    ) -> Result<(), SafeFailure> {
        for text in text {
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
        Ok(())
    }

    fn incorporate_live_input(
        &mut self,
        history: &RealtimeHistory,
        initial: &mut VecDeque<String>,
        active: Option<&Active>,
    ) -> u64 {
        let (cursor, turns) = history.take_input();
        let mut content = Vec::new();
        for text in turns {
            if initial.front() == Some(&text) {
                initial.pop_front();
                continue;
            }
            content.push(Content::Text(text));
        }
        if !content.is_empty() {
            let part = RequestPart::Continuation {
                source: ContinuationSource::Driver,
                reason: "realtime_input_transcript".into(),
                context: content,
                annotations: BTreeMap::new(),
            };
            // The socket owner may finalize a spoken input after this turn's tool batches.
            // Keep the input at its causal boundary; compaction only runs between turns.
            let messages = &mut self.history.messages;
            let at = active
                .and_then(|turn| turn.before_tools)
                .unwrap_or(messages.len());
            if let Some(Message::Request(request)) = messages[..at].last_mut() {
                request.parts.push(part);
            } else {
                messages.insert(
                    at,
                    Message::Request(ModelRequest {
                        parts: vec![part],
                        annotations: BTreeMap::new(),
                    }),
                );
            }
        }
        cursor
    }

    fn start_live_compaction(
        &mut self,
        entered: &EnteredRun,
        cursor: u64,
        summary_cursor: &mut u64,
    ) {
        if self.background_compaction.is_some() || entered.live().compaction_operator.is_none() {
            return;
        }
        let Ok((state, incorporated)) = self.cut_state(
            entered.live(),
            entered.state(),
            crate::checkpoint::Frontier::Interrupted,
        ) else {
            return;
        };
        if let Some((patch, text)) =
            state.prepare_live_compaction(&incorporated, uuid::Uuid::new_v4().to_string())
        {
            self.start_background_compaction(entered.live(), &state.execution, patch, text);
            *summary_cursor = cursor;
        }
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
        let mut frame_write: Option<BoxFuture<'static, ()>> = None;
        let LiveRounds {
            first,
            active,
            initial_text,
            summary_cursor,
        } = rounds;
        let cursor = self.incorporate_live_input(&start.history, initial_text, None);
        self.start_live_compaction(entered, cursor, summary_cursor);
        loop {
            let summary = self
                .background_compaction
                .as_ref()
                .filter(|_| active.is_none())
                .map(|worker| worker.ready.clone());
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
                () = async { match summary { Some(ready) => ready.notified().await, None => pending().await } } => {
                    if let Some(patch) = self.join_background_compaction(&live, true).await? {
                        let text = patch.replacement.summary.clone();
                        self.apply_patch_then(entered, &patch, None, || {
                            start.history.replace_prefix(*summary_cursor, vec![RealtimeHistoryTurn { role: RealtimeHistoryRole::User, text }]);
                        }).await?;
                    }
                }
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
                event = next_event(session, &start.control) => match event {
                    Some(RealtimeEvent::FunctionBatchReady { evidence, calls }) => {
                        let response = active.as_mut().filter(|response| response.binding == evidence.binding)
                            .ok_or_else(|| live_error("realtime_response_stale"))?;
                        entered.set_realtime_response(Some(response.current.fence.clone()), response.current.desktop.clone());
                        self.incorporate_live_input(&start.history, initial_text, Some(response));
                        response.before_tools.get_or_insert(self.history.messages.len());
                        let result = Box::pin(self.finish_live_response(entered, session, &handle, &start.control, response, LiveSegment::Tools(&evidence, &calls), declared)).await;
                        entered.set_realtime_response(None, None);
                        result?;
                        self.steering.phase(Phase::Attempt { id: response.binding.attempt.clone(), cancel: response.current.steering.clone() });
                    }
                    Some(RealtimeEvent::ToolCallsCancelled { calls }) => {
                        if let Some(response) = active {
                            response.calls.retain(|call| !calls.contains(&call.call));
                        }
                    }
                    Some(RealtimeEvent::InputAcknowledged(receipt)) => {
                        if let Some(desktop) = &desktop { desktop.acknowledge(&receipt); }
                    }
                    Some(RealtimeEvent::ResponseDone(outcome)) => {
                        if active.as_ref().is_none_or(|active| active.binding != outcome.evidence.binding) {
                            return Err(live_error("realtime_response_stale"));
                        }
                        let mut response = active.take().expect("matched response");
                        #[cfg(feature = "otel")]
                        response.hooks.finish_dispatch(&outcome.evidence);
                        self.settle_live_usage(&live, &outcome.evidence, false);
                        entered.set_realtime_response(Some(response.current.fence.clone()), response.current.desktop.clone());
                        let completed = outcome.end == ResponseEnd::Completed;
                        let cursor = self.incorporate_live_input(&start.history, initial_text, Some(&response));
                        let result = Box::pin(self.finish_live_response(entered, session, &handle, &start.control, &mut response, LiveSegment::Final(&outcome), declared)).await;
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
                        self.start_live_compaction(entered, cursor, summary_cursor);
                    }
                    Some(event) => if let Some(active) = active.as_mut() && !active.current.fence.is_cancelled()
                        && let Some(output) = active.observe(event)
                    {
                        #[cfg(feature = "otel")]
                        if output.has_content() && let Some(dispatch) = &active.hooks.dispatch { dispatch.chunk(); }
                        self.emit(RunObservation::LiveOutput(output), true).await;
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
                            let transport_epoch = admission.admitted_epoch.load(Ordering::Acquire);
                            *active = Some(Active { current, binding, surface, hooks, transport_epoch, before_tools: None, calls: Vec::new(), parts: Vec::new() });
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
        enter_live_step(self, entered, hooks).await?;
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
            .observe_attempt(
                RunFact::AttemptStarted(attempt.clone()),
                Some(entered_count),
                &steering,
            )
            .await?;
        entered
            .observe_attempt(
                RunFact::ModelRequest(ModelRequestFacts {
                    attempt: binding.attempt.clone(),
                    response: binding.response.clone(),
                    selected_model_id: binding.route.model_id.clone(),
                    // The provider retains the conversation (including manual media) on the socket.
                    context: None,
                }),
                None,
                &steering,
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
                    &binding.route.model_id,
                ))
            });
        }
        // The socket owner can drop the admission future while the Host is establishing a hold.
        let progress = Arc::new(Mutex::new(AdmissionState::Unchecked));
        *admission.next.lock().expect("realtime reservation") = Some(Reserved {
            binding: binding.clone(),
            progress: progress.clone(),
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
                    RunObservation::ModelRequest {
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
                    #[cfg(feature = "otel")]
                    hooks.finish_dispatch(&evidence);
                    self.settle_live_usage(&live, &evidence, true);
                } else if !self.retain_unfenced(&binding, &progress) {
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
        segment: LiveSegment<'_>,
        declared: &LiveDeclaration,
    ) -> Result<(), SafeFailure> {
        let live = Arc::new(entered.live().clone());
        if handle.is_closing() {
            control.close();
        }
        if active.current.fence.is_cancelled() {
            return Ok(());
        }
        // Each accepted message needs a unique CallKey namespace. Intermediate messages
        // share the provider generation and carry no additional usage contribution.
        let (id, evidence, fences) = match segment {
            LiveSegment::Tools(evidence, calls) => (
                ResponseId::new(uuid::Uuid::new_v4().to_string()),
                evidence,
                Some(calls),
            ),
            LiveSegment::Final(outcome) if outcome.end == ResponseEnd::Completed => {
                (active.binding.response.clone(), &outcome.evidence, None)
            }
            LiveSegment::Final(_) => return Ok(()),
        };
        active
            .calls
            .sort_unstable_by_key(|call| call.call.ordinal());
        let terminal = fences.is_none();
        let mut call_fences = Vec::new();
        let mut output = Vec::new();
        let mut normal = Vec::new();
        for call in std::mem::take(&mut active.calls) {
            let revoked = if let Some(fences) = fences {
                let Some(token) = fences.get(&call.call) else {
                    continue;
                };
                if token.is_cancelled() {
                    continue;
                }
                token.clone()
            } else {
                active.current.fence.clone()
            };
            if !declared.tools.iter().any(|tool| tool.name() == call.name) {
                return Err(live_error("realtime_tool_not_declared"));
            }
            if active
                .surface
                .direct(&call.name)
                .is_some_and(|target| target.candidate.tool.is_live_overlay())
            {
                output.push((call, None, revoked));
                continue;
            }
            let key = CallKey {
                response_id: id.clone(),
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
            call_fences.push(revoked.clone());
            output.push((call, Some(key), revoked));
        }
        active.parts.extend(normal);
        let candidate = ResponseCandidate {
            invalid_structured_output: false,
            id,
            metadata: metadata(evidence),
            safe_detail: None,
            finish_reason: if output.iter().any(|(_, key, _)| key.is_some()) {
                FinishReason::ToolRequest
            } else {
                FinishReason::Stop
            },
            parts: std::mem::take(&mut active.parts),
            usage: if terminal {
                evidence.usage.usage.clone()
            } else {
                owlagent_core::RequestUsage::default()
            },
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
            entered.observe_attempt(RunFact::ModelResponse(facts), None, &active.current.fence),
        )
        .await;
        let accepted = self.acceptance(
            &candidate,
            &active.surface,
            observed,
            !evidence.native_effects.is_empty(),
        );
        let disposition = self.disposition(accepted.as_ref().err());
        if terminal {
            self.exit_live_attempt(entered, &mut active.hooks, disposition)
                .await;
        }
        if accepted.is_err() {
            self.emit(
                RunObservation::ModelResponse {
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
            self.observe_accepted_calls(&response, &active.surface)
                .await;
            self.append_accepted_response(response, &batch);
            self.emit_memory().await;
        }
        self.emit(
            RunObservation::ModelResponse {
                response: candidate.id.clone(),
                accepted: true,
            },
            true,
        )
        .await;
        if !batch.slots().is_empty() {
            let settle = self.settle_batch(
                entered,
                &active.surface,
                &candidate.parts,
                None,
                Some(&call_fences),
            );
            Box::pin(drive_io(session, handle, control, settle)).await?;
        }
        if active.current.fence.is_cancelled() {
            return Ok(());
        }
        let same_transport =
            || control.transport_epoch.load(Ordering::Acquire) == active.transport_epoch;
        for (call, key, revoked) in output {
            if revoked.is_cancelled() {
                continue;
            }
            if !same_transport() {
                break;
            }
            if handle.is_closing() {
                control.close();
                return Ok(());
            }
            if !live.model_authorized() || active.current.fence.is_cancelled() {
                return Err(live_error("realtime_result_revoked"));
            }
            let (value, desktop_action) = match key {
                Some(key) => self.live_result(&key, &active.surface, &call.name)?,
                None => (
                    transient_overlay(&live, active.surface.direct(&call.name), &call.arguments)
                        .to_string()
                        .into(),
                    None,
                ),
            };
            let current = active.current.fence.clone();
            // Computer and nested CodeAct calls use this response's original share, never
            // a freshly captured scope. Keep it independent of the text-result fence.
            let desktop = active.current.desktop.clone();
            let environment = desktop_action.and_then(|_| desktop_environment(&live));
            let run = live.clone();
            let cancelled = revoked.clone();
            let model_current = move || {
                !cancelled.is_cancelled() && !current.is_cancelled() && run.model_authorized()
            };
            let supplement_current = model_current.clone();
            let fence = active.current.fence.clone();
            match drive_io(
                session,
                handle,
                control,
                handle.send_guarded_result_parts(call.call, value, model_current, move |write| {
                    if let Some(action) = desktop_action {
                        commit_desktop_supplement(
                            desktop.as_ref(),
                            environment.as_ref(),
                            action,
                            supplement_current,
                            || {
                                if !fence.is_cancelled() {
                                    write();
                                }
                            },
                        );
                    } else {
                        write();
                    }
                }),
            )
            .await
            {
                ResultDelivery::Confirmed(_) => (),
                ResultDelivery::NotSent(_) if revoked.is_cancelled() => (),
                ResultDelivery::NotSent(_) if !same_transport() => break,
                ResultDelivery::NotSent(failure) => return Err(failure),
                ResultDelivery::Unconfirmed(evidence) => {
                    control.unconfirmed.send_replace(Some(evidence));
                }
            }
        }
        Ok(())
    }

    fn live_result(
        &self,
        key: &CallKey,
        surface: &PreparedSurface,
        name: &str,
    ) -> Result<(RealtimeToolResult, Option<Action>), SafeFailure> {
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
            return serde_json::to_string(reply)
                .map(|text| (text.into(), None))
                .map_err(|_| live_error("realtime_result_invalid"));
        };
        if matches!(&reply.disposition, CallDisposition::Failed(error)
            if error.effect == Some(EffectDisposition::UnknownEffect)
                && error.code != crate::environment::INPUT_FROZEN)
            || matches!(
                &reply.disposition,
                CallDisposition::Interrupted { .. } | CallDisposition::Retained { .. }
            )
        {
            return Err(live_error("realtime_result_unsettled"));
        }
        let tool = surface.direct(name).map(|target| &target.candidate.tool);
        let computer = tool.is_some_and(|tool| tool.computer_coordinates().is_some());
        let browser = tool.is_some_and(crate::tools::registration::RegisteredTool::is_browser);
        #[cfg(feature = "codeact")]
        let runner = tool.is_some_and(|tool| tool.codeact_runner().is_some());
        #[cfg(not(feature = "codeact"))]
        let runner = false;
        live_tool_result(reply, computer || runner, browser || runner)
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
            .exhausted(&ledger.admission_totals(None))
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
    driver: &mut RunDriver,
    entered: &mut EnteredRun,
    hooks: &mut LiveHooks,
) -> Result<(), SafeFailure> {
    if !hooks.step_entered {
        driver.snapshot_step(entered.live());
        entered
            .live()
            .chain
            .observe(&crate::capability::RunFact::StepStarted(hooks.step.clone()))
            .await?;
        hooks.step_entered = true;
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
        price_context: evidence.price_context.clone(),
        origin: binding.route.origin.clone(),
        transport: Transport::WebSocket,
        provider_response_id: evidence.provider_response_id.clone(),
        attempt: binding.attempt.clone(),
        call_id: evidence.call_id.clone(),
        contribution: binding.contribution.clone(),
    }
}

async fn next_event(session: &mut RealtimeSession, control: &LiveControl) -> Option<RealtimeEvent> {
    let pending = control.pending.lock().expect("live events").pop_front();
    if pending.is_some() {
        return pending;
    }
    session.next().await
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
                Some(event) => {
                    // The provider may continue the turn as soon as it reads a result.
                    let mut queue = control.pending.lock().expect("live events");
                    if queue.len() < 1024 { queue.push_back(event); } else { control.close(); }
                }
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

fn point_schema() -> Value {
    let axis = json!({"type":"integer","minimum":0,"maximum":1000});
    json!({"type":"object","additionalProperties":false,"required":["x","y"],"properties":{"x":axis,"y":axis}})
}

fn overlay_candidate() -> Candidate {
    let point = point_schema();
    let schema = json!({
        "type":"object","description":"Replace the transient overlay using normalized_1000 coordinates. Empty items and no cursor clear it.",
        "additionalProperties":false,"required":["items"],"properties":{"items":{"type":"array","maxItems":16,"items":{
            "type":"object","additionalProperties":false,"required":["type"],"properties":{
                "type":{"type":"string","enum":["box","ellipse","arrow","point","label"]},
                "from":point,"to":point,"at":point,"text":{"type":"string","maxLength":512}
            },"description":"Use from and to for box, ellipse and arrow; at for point and label; and text for label."
        }},"virtual_cursor":point}});
    let mut declaration = ToolDeclaration::new(OVERLAY, schema);
    declaration.grant = Some(OVERLAY.into());
    declaration.permission = PermissionMode::Allow;
    #[cfg(feature = "codeact")]
    {
        declaration.codeact = crate::capability::codeact::CodeActToolPolicy::Inline;
    }
    Candidate {
        tool: crate::tools::Tool::<()>::adapted(
            declaration,
            crate::tools::adapter::Transport::LiveOverlay,
        )
        .erased,
        owner: desktop_owner(),
        allows_dependencies: false,
        allows_objects: false,
        grant_declared: true,
    }
}

fn decode_overlay(raw: Value) -> Result<OverlayUpdate, SafeFailure> {
    serde_json::from_value(raw).map_err(|_| desktop_failure(DesktopError::InvalidOverlay))
}

fn publish_overlay(scope: &ControlScope, update: OverlayUpdate) -> Result<u64, SafeFailure> {
    scope.update_overlay(update).map_err(desktop_failure)
}

pub(super) fn validate_overlay(
    live: &LiveRun,
    target: &Target,
    arguments: Value,
) -> Result<ValidatedInvocation, SafeFailure> {
    let scope = live
        .realtime_desktop
        .clone()
        .ok_or_else(|| desktop_failure(DesktopError::Denied))?;
    let tool = Tool::<()>::raw_standalone(
        target.candidate.tool.declaration.clone(),
        decode_overlay,
        None,
        move |update, cancel| {
            let scope = scope.clone();
            Box::pin(async move {
                if cancel.is_cancelled() {
                    return Err(desktop_failure(DesktopError::StaleMount));
                }
                publish_overlay(&scope, update)
            })
        },
        |revision| {
            Ok(vec![Content::Structured {
                role: "overlay".into(),
                value: json!({"revision":revision}),
            }])
        },
    );
    tool.erased.validator().expect("typed overlay validator")(arguments, None)
}

// A direct overlay has no canonical call or result. Its local publisher and epoch fence
// are the same ones used by the prepared CodeAct invocation.
fn transient_overlay(live: &LiveRun, target: Option<&Target>, raw: &str) -> Value {
    let denied = || desktop_failure(DesktopError::Denied);
    let result = (|| {
        let target = target
            .filter(|target| target.permission == PermissionMode::Allow)
            .ok_or_else(denied)?;
        if !super::pipeline::passive_authority(live, target, &super::pipeline::target_scope(target))
        {
            return Err(denied());
        }
        let scope = live.realtime_desktop.as_ref().ok_or_else(denied)?;
        let args =
            serde_json::from_str(raw).map_err(|_| desktop_failure(DesktopError::InvalidOverlay))?;
        publish_overlay(scope, decode_overlay(args)?)
    })();
    result.map_or_else(
        |error| json!({"reason": error.code}),
        |revision| json!({"revision":revision}),
    )
}

fn live_error(code: &str) -> SafeFailure {
    failure(
        ErrorKind::ModelOrTransport,
        code,
        "The live Run could not complete the requested operation.",
    )
}

pub(crate) fn desktop_failure(error: DesktopError) -> SafeFailure {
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
