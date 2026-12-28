use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::poll_fn,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{Sink, SinkExt};
use owlagent_core::{
    CallKey, ContributionKey, MAX_USAGE_RECORDS, ModelCallId, PriceContext, ResponseId,
    SafeFailure, UsageAccumulator, UsageUpdateMode,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep_until, timeout},
};
use tokio_tungstenite::tungstenite::Message;

use super::{
    OpenAiRealtime, PCM, charge, decode, read, supports, suppress_flag,
    wire::{self, ClientEvent, ClientItem, EventKind, Frame, InputContent, Item},
    write,
};
use crate::realtime::{
    Command, ImageGuard, InputReceipt, Interrupt, LiveCall, MessageEvent, NEXT_SESSION, OutputPart,
    Playback, QUEUE, RealtimeClose, RealtimeConfig, RealtimeEvent, RealtimeHandle,
    RealtimeHistoryRole, RealtimeHistoryTurn, RealtimeInput, RealtimeSession, RealtimeToolResult,
    ReconnectPolicy, ResponseEnd, ResponseOutcome, ResultDelivery, ResultSend, SupplementGuard,
    closed,
};
use crate::{
    AdmissionGuard, BudgetDisposition, CancellationToken, EstablishError, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationEvidence, GenerationLimits,
    ModelProfile, NativeEffectEvidence, NewGenerationReason, ProviderMetadataUpdate, Support,
    ToolDefinition,
    adapters::{TransportLimits, endpoint::IoScope, ws::Socket},
    admission::admission_failure,
    interface::{
        admit_new, cancelled, correlate, establishment, sanitized_metadata,
        valid_generation_binding,
    },
    normalize_usage,
    projection::projection_failure,
    stream::protocol,
};

struct Active {
    guard: AdmissionGuard,
    deadline: Instant,
    remaining: usize,
    usage: UsageAccumulator,
    parts: BTreeMap<String, BTreeMap<(u32, PartKind), bool>>,
    call_items: BTreeMap<String, (u32, bool)>,
    suppressed: Arc<AtomicBool>,
    drain: Option<Drain>,
    terminal: Option<(ResponseEnd, bool)>,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum PartKind {
    Text,
    Audio,
    Transcript,
}

struct Drain {
    deadline: Instant,
    remaining: usize,
    cancel_sent: bool,
    playback: Option<Playback>,
    truncate_sent: bool,
    reply: Option<oneshot::Sender<Result<(), SafeFailure>>>,
}

struct AudioWrite {
    bytes: Bytes,
    chunk: usize,
    deadline: Instant,
    reply: oneshot::Sender<Result<InputReceipt, SafeFailure>>,
}

struct ResultAwaiting {
    evidence: ResultSend,
    output_ack: bool,
    supplement_ack: bool,
    reply: Option<oneshot::Sender<ResultDelivery>>,
    deadline: Instant,
}

impl ResultAwaiting {
    fn unknown(&mut self) {
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(ResultDelivery::Unconfirmed(self.evidence.clone()));
        }
    }
}

impl Drop for ResultAwaiting {
    fn drop(&mut self) {
        self.unknown();
    }
}

struct Owner {
    max_output_tokens: Option<u64>,
    socket: Socket,
    session: u64,
    model: OpenAiRealtime,
    update: String,
    thread: owlagent_core::ThreadId,
    reconnect: ReconnectPolicy,
    reconnects: u32,
    history: Vec<RealtimeHistoryTurn>,
    history_cursor: Option<crate::realtime::RealtimeHistory>,
    transport_reset: Option<Arc<dyn Fn(crate::realtime::RealtimeTransportReset) + Send + Sync>>,
    pending_text: BTreeMap<String, RealtimeHistoryTurn>,
    pending_output: Vec<RealtimeHistoryTurn>,
    unresolved_results: Vec<ResultSend>,
    unresolved_inputs: Vec<InputReceipt>,
    unresolved_playback: Option<Playback>,
    input_transcription: bool,
    profile: ModelProfile,
    limits: TransportLimits,
    admission: Arc<dyn GenerationAdmission>,
    dropped: CancellationToken,
    closing: CancellationToken,
    is_closing: bool,
    events: mpsc::Sender<MessageEvent>,
    queued: VecDeque<MessageEvent>,
    active: Option<Active>,
    call_ids: BTreeSet<ModelCallId>,
    cancel_events: BTreeSet<String>,
    responses: BTreeSet<ResponseId>,
    provider_responses: BTreeSet<String>,
    contributions: BTreeSet<ContributionKey>,
    calls: BTreeMap<LiveCall, Option<String>>,
    functions: BTreeSet<String>,
    result: Option<ResultAwaiting>,
    audio: Option<AudioWrite>,
    inputs: VecDeque<InputReceipt>,
    last_response: Option<Box<ResponseOutcome>>,
    cleanup_failure: Option<SafeFailure>,
    unresolved_generation: Option<Box<GenerationEvidence>>,
    next_item: u64,
}

pub(super) fn start(
    socket: Socket,
    model: OpenAiRealtime,
    update: String,
    limits: TransportLimits,
    mut config: RealtimeConfig,
    admission: Arc<dyn GenerationAdmission>,
    dropped: CancellationToken,
) -> RealtimeSession {
    let (commands, inbox) = mpsc::channel(QUEUE);
    let (controls, interrupts) = mpsc::channel(1);
    let (events, stream) = mpsc::channel(QUEUE);
    let (report, terminal) = watch::channel(None);
    let closing = CancellationToken::new();
    let mut owner = Owner {
        max_output_tokens: config
            .max_output_tokens
            .into_iter()
            .chain(model.profile().capabilities.output_limit)
            .min(),
        socket,
        session: NEXT_SESSION.fetch_add(1, Ordering::Relaxed),
        profile: model.profile().clone(),
        model,
        update,
        thread: config.thread.clone(),
        reconnect: config.reconnect,
        reconnects: 0,
        history: std::mem::take(&mut config.history),
        history_cursor: config.history_cursor.take(),
        transport_reset: config.transport_reset.take(),
        pending_text: BTreeMap::new(),
        pending_output: Vec::new(),
        unresolved_results: Vec::new(),
        unresolved_inputs: Vec::new(),
        unresolved_playback: None,
        input_transcription: config.input_transcription,
        limits,
        admission,
        dropped: dropped.clone(),
        closing: closing.clone(),
        is_closing: false,
        events,
        queued: VecDeque::new(),
        active: None,
        call_ids: BTreeSet::new(),
        cancel_events: BTreeSet::new(),
        responses: BTreeSet::new(),
        provider_responses: BTreeSet::new(),
        contributions: BTreeSet::new(),
        calls: BTreeMap::new(),
        functions: config
            .tools
            .into_iter()
            .filter_map(|tool| match tool {
                ToolDefinition::Function { name, .. } => Some(name),
                ToolDefinition::Native { .. } => None,
            })
            .collect(),
        result: None,
        audio: None,
        inputs: VecDeque::new(),
        last_response: None,
        cleanup_failure: None,
        unresolved_generation: None,
        next_item: 0,
    };
    tokio::spawn(async move {
        let failure = owner.run(inbox, interrupts).await.err();
        let result = Arc::new(owner.finish(failure).await);
        report.send_replace(Some(result.clone()));
        if let Some(hook) = config.close_hook {
            hook(&result);
        }
    });
    RealtimeSession {
        handle: RealtimeHandle {
            commands,
            controls,
            closing,
            terminal,
        },
        events: stream,
        dropped,
    }
}

impl Active {
    fn response(&self) -> &ResponseId {
        &self.guard.evidence().binding.response
    }

    fn provider_id(&self) -> Option<&str> {
        self.guard.evidence().provider_response_id.as_deref()
    }

    fn ready_terminal(&self) -> Option<(ResponseEnd, bool)> {
        self.terminal.filter(|_| {
            self.drain
                .as_ref()
                .is_none_or(|drain| drain.playback.is_none())
        })
    }

    fn settlement(&self, complete_usage: bool) -> Option<BudgetDisposition> {
        let evidence = self.guard.evidence();
        (complete_usage && settlement_known(evidence))
            .then(|| BudgetDisposition::Settle(evidence.clone()))
    }

    fn correlate(&self, failure: SafeFailure) -> SafeFailure {
        correlate(failure, &self.guard.evidence().call_id)
    }

    fn begin_drain(
        &mut self,
        limits: TransportLimits,
        playback: Option<Playback>,
        reply: Option<oneshot::Sender<Result<(), SafeFailure>>>,
    ) {
        self.suppressed.store(true, Ordering::Release);
        self.drain = Some(Drain {
            deadline: Instant::now() + limits.deadline,
            remaining: limits.total_bytes,
            cancel_sent: false,
            playback,
            truncate_sent: false,
            reply,
        });
    }

    fn target(
        &mut self,
        frame: &mut Frame<'_>,
        kind: PartKind,
        done: bool,
    ) -> Result<OutputPart, SafeFailure> {
        let id = frame
            .item_id
            .take()
            .filter(|id| valid_id(id))
            .ok_or_else(invalid)?;
        let content_index = frame.content_index.ok_or_else(invalid)?;
        let item_id = id.into_owned();
        let parts = if let Some(parts) = self.parts.get_mut(&item_id) {
            parts
        } else {
            self.parts.entry(item_id.clone()).or_default()
        };
        let closed = parts.entry((content_index, kind)).or_default();
        if *closed {
            return Err(invalid());
        }
        *closed = done;
        Ok(OutputPart {
            response: self.response().clone(),
            item_id,
            content_index,
        })
    }

    fn done(&mut self, frame: &Frame<'_>, complete_usage: bool) -> Result<(), SafeFailure> {
        if self.terminal.is_some() {
            return Err(invalid());
        }
        let end = frame
            .response
            .as_ref()
            .and_then(wire::Response::end)
            .ok_or_else(invalid)?;
        self.terminal = Some((end, complete_usage));
        if end == ResponseEnd::Completed
            && self.drain.is_none()
            && self
                .parts
                .values()
                .flat_map(BTreeMap::values)
                .any(|done| !done)
        {
            return Err(protocol("realtime_output_incomplete"));
        }
        Ok(())
    }

    fn output(
        &mut self,
        kind: EventKind,
        mut frame: Frame<'_>,
    ) -> Result<Option<RealtimeEvent>, SafeFailure> {
        let event = match kind {
            EventKind::TextDelta => RealtimeEvent::TextDelta {
                part: self.target(&mut frame, PartKind::Text, false)?,
                text: take_text(frame.delta)?,
            },
            EventKind::TextDone => RealtimeEvent::TextDone {
                part: self.target(&mut frame, PartKind::Text, true)?,
                text: take_text(frame.text)?,
            },
            EventKind::AudioDelta => RealtimeEvent::AudioDelta {
                part: self.target(&mut frame, PartKind::Audio, false)?,
                audio: STANDARD
                    .decode(frame.delta.ok_or_else(invalid)?.as_bytes())
                    .map_err(|_| invalid())?
                    .into(),
            },
            EventKind::AudioDone => {
                RealtimeEvent::AudioDone(self.target(&mut frame, PartKind::Audio, true)?)
            }
            EventKind::TranscriptDelta => RealtimeEvent::TranscriptDelta {
                part: self.target(&mut frame, PartKind::Transcript, false)?,
                text: take_text(frame.delta)?,
            },
            EventKind::TranscriptDone => RealtimeEvent::TranscriptDone {
                part: self.target(&mut frame, PartKind::Transcript, true)?,
                text: take_text(frame.transcript)?,
            },
            EventKind::FunctionArgumentsDelta | EventKind::FunctionArgumentsDone => {
                let part = OutputPart {
                    response: self.response().clone(),
                    item_id: required_id(frame.item_id)?,
                    content_index: 0,
                };
                let provider_call_id = required_id(frame.call_id)?;
                if kind == EventKind::FunctionArgumentsDone {
                    RealtimeEvent::FunctionArgumentsDone {
                        part,
                        provider_call_id,
                        arguments: take_text(frame.arguments)?,
                    }
                } else {
                    RealtimeEvent::FunctionArgumentsDelta {
                        part,
                        provider_call_id,
                        delta: take_text(frame.delta)?,
                    }
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(event))
    }

    fn observe(&mut self, frame: &mut Frame<'_>) -> Result<bool, SafeFailure> {
        let nested = frame.response.as_mut();
        let (model, tier, speed, processing, usage) =
            nested.map_or((None, None, None, None, None), |response| {
                (
                    response.model.take(),
                    response.service_tier.take(),
                    response.speed.take(),
                    response.processing.take(),
                    response.usage.take(),
                )
            });
        let metadata = sanitized_metadata(ProviderMetadataUpdate {
            served_id: model.or_else(|| frame.model.take()).map(Cow::into_owned),
            price_context: super::super::super::generate::price_context(
                tier.as_deref().or(frame.service_tier.as_deref()),
                speed.as_deref().or(frame.speed.as_deref()),
                processing.as_deref().or(frame.processing.as_deref()),
            ),
            provider_response_id: None,
        });
        self.guard
            .observe_metadata(metadata.served_id, None, metadata.price_context);
        let usage = usage
            .or_else(|| frame.usage.take())
            .map(|usage| self.observe_usage(usage))
            .transpose();
        for item in frame
            .item
            .iter()
            .chain(frame.response.iter().flat_map(|response| &response.output))
        {
            self.observe_call_item(item)?;
        }
        usage.map(|complete| complete.unwrap_or(false))
    }

    fn observe_usage(&mut self, usage: wire::TokenUsage) -> Result<bool, SafeFailure> {
        let update = normalize_usage(
            self.usage.position().map_or(0, |pos| pos + 1),
            UsageUpdateMode::Cumulative,
            &usage.into_raw(),
        );
        let complete =
            update.usage.counts.total_tokens().is_some() && update.usage.issues.is_empty();
        let changed = self.usage.usage() != &update.usage;
        self.usage
            .apply(update)
            .map_err(|_| protocol("realtime_conflicting_usage"))?;
        if changed {
            self.guard.observe_usage(self.usage.export_state());
        }
        // The caller publishes a change only after giving the guard all observations in this frame.
        Ok(complete)
    }

    fn matches_response(&self, frame: &Frame<'_>) -> bool {
        let id = wire_id(frame);
        id.is_some()
            && id == self.provider_id()
            && consistent_wire_id(frame)
            && correlation_matches(frame, &self.guard, false)
    }

    fn expects_created(&self, frame: &Frame<'_>, prior: &BTreeSet<String>) -> bool {
        self.provider_id().is_none()
            && consistent_wire_id(frame)
            && wire_id(frame).is_some_and(|id| valid_id(id) && !prior.contains(id))
            && correlation_matches(frame, &self.guard, true)
    }

    fn associate(&mut self, kind: EventKind, frame: &mut Frame<'_>) -> Result<(), SafeFailure> {
        if self.matches_response(frame) {
            return Ok(());
        }
        if wire_id(frame).is_none() {
            if correlation_matches(frame, &self.guard, false)
                && self.native_notification(kind, frame)?
            {
                return Ok(());
            }
            if kind == EventKind::Error {
                let call = self.guard.evidence().call_id.as_str();
                if error_event_id(frame) == Some(call)
                    && correlation_matches(frame, &self.guard, false)
                {
                    self.observe(frame)?;
                }
                return Err(protocol("realtime_provider_error"));
            }
        } else if self.provider_id().is_none()
            && consistent_wire_id(frame)
            && correlation_matches(frame, &self.guard, true)
        {
            // Preserve correlated accounting even when the provider skipped response.created.
            self.observe(frame)?;
        }
        Err(protocol("realtime_response_mismatch"))
    }

    fn matches_cancel_error(&self, frame: &Frame<'_>) -> bool {
        self.drain.as_ref().is_some_and(|drain| drain.cancel_sent)
            && error_event_id(frame).and_then(|event| event.strip_prefix("cancel_"))
                == Some(self.guard.evidence().call_id.as_str())
            && (self.matches_response(frame)
                || (wire_id(frame).is_none() && correlation_matches(frame, &self.guard, false)))
    }

    fn retain_over_limit(
        &mut self,
        frame: &mut Frame<'_>,
        prior: &BTreeSet<String>,
        cancel_race: bool,
    ) {
        let kind = frame.kind;
        if cancel_race {
            let _ = self.observe(frame);
        } else if kind == EventKind::ResponseCreated {
            if self.expects_created(frame, prior) {
                self.guard.observe_metadata(
                    None,
                    wire_id(frame).map(str::to_owned),
                    PriceContext::default(),
                );
                let _ = self.observe(frame);
            }
        } else if (kind.is_response() || kind == EventKind::Error)
            && !wire_id(frame)
                .is_some_and(|id| Some(id) != self.provider_id() && prior.contains(id))
            && self.associate(kind, frame).is_ok()
        {
            let _ = self.observe(frame);
        }
    }

    fn native_notification(
        &mut self,
        kind: EventKind,
        frame: &Frame<'_>,
    ) -> Result<bool, SafeFailure> {
        if !matches!(
            kind,
            EventKind::McpInProgress | EventKind::McpCompleted | EventKind::McpFailed
        ) {
            return Ok(false);
        }
        let Some(effect) = frame
            .item_id
            .as_deref()
            .and_then(|item| self.call_items.get(item))
            .and_then(|&(ordinal, _)| self.native_effect(ordinal))
        else {
            return Ok(false);
        };
        // Notifications without response_id need a previously bound item.
        let mut effect = effect.clone();
        if effect.kind != "mcp_call" {
            return Err(protocol("realtime_response_mismatch"));
        }
        effect.result_observed |= kind == EventKind::McpCompleted;
        self.guard.observe_native([effect]);
        Ok(true)
    }

    fn native_effect(&self, ordinal: u32) -> Option<&NativeEffectEvidence> {
        let effects = &self.guard.evidence().native_effects;
        effects
            .binary_search_by_key(&ordinal, |effect| effect.key.ordinal)
            .ok()
            .map(|index| &effects[index])
    }

    fn observe_call_item(&mut self, item: &Item<'_>) -> Result<(), SafeFailure> {
        let native = item.is_native();
        if !native && item.kind != "function_call" {
            return Ok(());
        }
        let id = item
            .id
            .as_deref()
            .filter(|id| valid_id(id))
            .ok_or_else(invalid)?;
        let ordinal = if let Some(&(ordinal, was_native)) = self.call_items.get(id) {
            if was_native != native
                || self
                    .native_effect(ordinal)
                    .is_some_and(|effect| effect.kind != item.kind)
            {
                return Err(protocol("realtime_call_item_mismatch"));
            }
            ordinal
        } else {
            if self.call_items.len() >= MAX_USAGE_RECORDS {
                return Err(protocol("realtime_identity_capacity"));
            }
            let ordinal =
                u32::try_from(self.call_items.len()).expect("call identity ceiling fits u32");
            self.call_items.insert(id.to_owned(), (ordinal, native));
            ordinal
        };
        if native {
            self.guard.observe_native([NativeEffectEvidence {
                key: CallKey {
                    response_id: self.response().clone(),
                    ordinal,
                },
                kind: item.kind.to_string(),
                provider_call_id: id.to_owned(),
                result_observed: matches!(item.status.as_deref(), Some("completed" | "succeeded")),
            }]);
        }
        Ok(())
    }
}

enum Work {
    Command(Option<Command>),
    Frame(Result<tokio_tungstenite::tungstenite::Utf8Bytes, SafeFailure>),
    Audio,
}

impl Owner {
    async fn run(
        &mut self,
        mut inbox: mpsc::Receiver<Command>,
        mut interrupts: mpsc::Receiver<Interrupt>,
    ) -> Result<(), SafeFailure> {
        loop {
            self.drive_drain().await?;
            if self
                .active
                .as_ref()
                .and_then(Active::ready_terminal)
                .is_some()
            {
                self.settle().await?;
            }
            if self.is_closing && self.active.is_none() && self.result.is_none() {
                return Ok(());
            }

            let draining = self
                .active
                .as_ref()
                .is_some_and(|active| active.drain.is_some());
            let accepting = !self.is_closing && !draining;
            let command_ready = accepting && self.audio.is_none();
            let audio_ready = accepting && self.audio.is_some();
            let output = self.events.clone();
            let read_ready = self.queued.is_empty() || draining || self.is_closing;
            let active_deadline = self.active.as_ref().map(|active| {
                active
                    .drain
                    .as_ref()
                    .map_or(active.deadline, |drain| drain.deadline)
            });
            let ack_deadline = self
                .result
                .as_ref()
                .filter(|result| result.reply.is_some())
                .map(|result| result.deadline);
            if self.active.is_none()
                && self
                    .result
                    .as_ref()
                    .is_some_and(|result| result.reply.is_none())
            {
                return Err(protocol("realtime_result_interrupted"));
            }
            tokio::select! {
                biased;
                () = self.dropped.cancelled() => return Err(cancelled()),
                () = self.closing.cancelled(), if !self.is_closing => {
                    self.is_closing = true;
                    self.stop_audio();
                    if let Some(active) = &mut self.active && active.drain.is_none() {
                        active.begin_drain(self.limits, None, None);
                    }
                }
                interrupt = interrupts.recv(), if !self.is_closing => {
                    if let Some(interrupt) = interrupt { self.interrupt(interrupt); }
                }
                () = deadline(active_deadline) => return Err(protocol(if draining { "realtime_drain_timeout" } else { "realtime_response_timeout" })),
                () = deadline(ack_deadline) => return Err(protocol("realtime_result_ack_timeout")),
                reserved = output.reserve(), if !self.queued.is_empty() && !self.is_closing && !draining => {
                    reserved.map_err(|_| cancelled())?.send(self.queued.pop_front().expect("queued frame"));
                }
                work = async {
                    // Rotate progress between inbound frames and local writes. Split audio one
                    // frame at a time so neither input nor playback monopolizes the owner.
                    tokio::select! {
                        cmd = inbox.recv(), if command_ready => Work::Command(cmd),
                        frame = read(&mut self.socket), if read_ready => Work::Frame(frame),
                        () = std::future::ready(()), if audio_ready => Work::Audio,
                        else => std::future::pending().await,
                    }
                } => match work {
                    Work::Audio => {
                        if let Err(failure) = self.write_audio().await { self.reconnect_after(failure).await?; }
                    }
                    Work::Command(Some(command)) => {
                        if let Err(failure) = self.command(command).await { self.reconnect_after(failure).await?; }
                    }
                    Work::Command(None) => return Err(cancelled()),
                    Work::Frame(Ok(frame)) => self.receive(&frame)?,
                    Work::Frame(Err(failure)) => self.reconnect_after(failure).await?,
                }

            }
        }
    }

    fn interrupt_pending_items(&mut self) {
        self.stop_audio();
        if let Some(result) = self.result.take() {
            self.unresolved_results.push(result.evidence.clone());
            // ResultAwaiting returns Unconfirmed through its drop implementation.
        }
        self.unresolved_inputs.extend(self.inputs.drain(..));
        self.pending_text.clear();
        self.pending_output.clear();
        let calls = std::mem::take(&mut self.calls)
            .into_iter()
            .filter(|(_, settled)| settled.is_none())
            .map(|(call, _)| call)
            .collect::<Vec<_>>();
        if !calls.is_empty() {
            self.enqueue(RealtimeEvent::ToolCallsCancelled { calls }, None);
        }
    }

    async fn reconnect_after(&mut self, failure: SafeFailure) -> Result<(), SafeFailure> {
        if self.is_closing
            || self.closing.is_cancelled()
            || self.dropped.is_cancelled()
            || !matches!(
                failure.code.as_str(),
                "realtime_socket_eof" | "realtime_read_failed" | "realtime_write_failed"
            )
            || self.reconnect.max_per_drop == 0
            || self.reconnects >= self.reconnect.max_per_session
        {
            return Err(failure);
        }
        if let Some(notify) = &self.transport_reset {
            notify(crate::realtime::RealtimeTransportReset::Disconnected);
        }
        self.interrupt_pending_items();
        if let Some(active) = self.active.take() {
            active.suppressed.store(true, Ordering::Release);
            let evidence = active.guard.evidence().clone();
            let disposition = active.guard.unresolved_disposition();
            let reconciled = matches!(disposition, BudgetDisposition::Reconcile(_));
            if let Err(cleanup) = finish_budget(active.guard, disposition, self.limits).await {
                self.cleanup_failure = Some(cleanup);
                self.unresolved_generation = Some(Box::new(evidence));
                return Err(failure);
            }
            if reconciled {
                self.unresolved_generation = Some(Box::new(evidence.clone()));
            }
            if let Some(drain) = active.drain {
                if drain.playback.is_some() {
                    self.unresolved_playback = drain.playback;
                }
                if let Some(reply) = drain.reply {
                    let _ = reply.send(Err(failure.clone()));
                }
            }
            let outcome = Box::new(ResponseOutcome {
                end: ResponseEnd::Interrupted,
                evidence,
            });
            self.last_response = Some(outcome.clone());
            self.enqueue(RealtimeEvent::ResponseDone(outcome), None);
        }
        let mut retry = 0;
        while let Some(delay) = self.reconnect.next_delay(retry, &mut self.reconnects) {
            retry += 1;
            let reconnect = async {
                tokio::time::sleep(delay).await;
                let seed = self
                    .history_cursor
                    .as_ref()
                    .and_then(|history| history.seed(&self.history));
                self.model
                    .open_socket(
                        &self.thread,
                        &self.update,
                        seed.as_deref().unwrap_or(&self.history),
                        self.input_transcription,
                        &self.dropped,
                    )
                    .await
            };
            let result = tokio::select! {
                () = self.closing.cancelled() => return Err(closed()),
                () = self.dropped.cancelled() => return Err(cancelled()),
                result = reconnect => result,
            };
            if let Ok(socket) = result {
                self.socket = socket;
                // Seeds recreate confirmed text; they do not restore remote session state.
                if let Some(notify) = &self.transport_reset {
                    notify(crate::realtime::RealtimeTransportReset::Reconnected {
                        state_restored: false,
                    });
                }
                self.enqueue(
                    RealtimeEvent::Reconnected {
                        state_restored: false,
                    },
                    None,
                );
                return Ok(());
            }
        }
        Err(failure)
    }

    fn record_turn(&mut self, turn: RealtimeHistoryTurn) {
        if let Some(history) = &self.history_cursor {
            history.record(&turn);
        }
        self.history.push(turn);
        // Seed only a bounded confirmed text suffix; media and tools are never replayed.
        let limit = self.limits.total_bytes / 2;
        let keep = self
            .history
            .iter()
            .rev()
            .take(128)
            .scan(0usize, |size, turn| {
                *size = size.saturating_add(turn.text.len());
                (*size <= limit).then_some(())
            })
            .count();
        self.history.drain(..self.history.len() - keep);
    }

    fn interrupt(&mut self, interrupt: Interrupt) {
        let Some(active) = &mut self.active else {
            let _ = interrupt
                .reply
                .send(Err(protocol("realtime_unknown_response")));
            return;
        };
        if active.drain.is_some() {
            let _ = interrupt
                .reply
                .send(Err(protocol("realtime_already_draining")));
            return;
        }
        if &interrupt.response != active.response()
            || interrupt.playback.as_ref().is_some_and(|at| {
                !active
                    .parts
                    .get(&at.item_id)
                    .is_some_and(|parts| parts.contains_key(&(at.content_index, PartKind::Audio)))
            })
        {
            let _ = interrupt
                .reply
                .send(Err(protocol("realtime_invalid_playback_target")));
            return;
        }
        active.begin_drain(self.limits, interrupt.playback, Some(interrupt.reply));
        self.stop_audio();
        if let Some(result) = &mut self.result {
            result.unknown();
        }
    }

    async fn drive_drain(&mut self) -> Result<(), SafeFailure> {
        let Some(active) = &mut self.active else {
            return Ok(());
        };
        let Some(provider_id) = active.guard.evidence().provider_response_id.as_deref() else {
            return Ok(());
        };
        let Some(drain) = &mut active.drain else {
            return Ok(());
        };
        // Use the drain's existing absolute deadline for sends as well as reads.
        let io = IoScope::until(drain.deadline, self.dropped.clone());
        if !drain.cancel_sent && active.terminal.is_none() {
            let event_id = format!("cancel_{}", active.guard.evidence().call_id.as_str());
            let json = ClientEvent::Cancel {
                response_id: provider_id,
                event_id: &event_id,
            }
            .encode(self.limits.event_bytes)?;
            write(&mut self.socket, json, &io).await?;
            drain.cancel_sent = true;
            // Each admitted response sends at most one cancel; call_ids caps this set.
            self.cancel_events.insert(event_id);
        }
        if !drain.truncate_sent
            && let Some(playback) = &drain.playback
        {
            let json = ClientEvent::Truncate { playback }.encode(self.limits.event_bytes)?;
            drain.truncate_sent = true;
            write(&mut self.socket, json, &io).await?;
        }
        Ok(())
    }

    async fn normal_write(&mut self, json: String, io: &IoScope) -> Result<(), SafeFailure> {
        tokio::select! {
            biased;
            () = self.dropped.cancelled() => Err(cancelled()),
            result = write(&mut self.socket, json, io) => result,
        }
    }

    async fn command(&mut self, command: Command) -> Result<(), SafeFailure> {
        let io = IoScope::new(self.limits, self.closing.clone());
        match command {
            Command::Create(binding, limits, reply) => {
                if !reply.is_closed() {
                    self.create(*binding, limits, reply, &io).await?;
                }
            }
            Command::GuardedImage(mime, bytes, guard, reply) => {
                if !reply.is_closed() {
                    self.guarded_image(&mime, &bytes, guard, reply, &io).await?;
                }
            }
            Command::Send(input, reply) => {
                if !reply.is_closed() {
                    self.send(input, reply, &io).await?;
                }
            }
            Command::Result(call, output, current, supplement, reply) => {
                if !reply.is_closed() {
                    self.send_result(call, &output, current.as_ref(), supplement, reply, &io)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn create(
        &mut self,
        binding: GenerationBinding,
        limits: GenerationLimits,
        reply: oneshot::Sender<Result<ModelCallId, EstablishError>>,
        io: &IoScope,
    ) -> Result<(), SafeFailure> {
        // A drain can finish without a reader. Keep room for its terminal event before
        // admitting the next response; repeated interrupts must not grow the backlog.
        if self.active.is_some() || self.result.is_some() || self.queued.len() >= QUEUE {
            let _ = reply.send(Err(establishment(protocol("realtime_not_ready"))));
            return Ok(());
        }
        if !valid_generation_binding(&binding, &self.profile.route)
            || self.responses.contains(&binding.response)
            || self.contributions.contains(&binding.contribution)
        {
            let _ = reply.send(Err(establishment(projection_failure(
                "invalid_generation_binding",
            ))));
            return Ok(());
        }
        if self.call_ids.len() >= MAX_USAGE_RECORDS {
            let _ = reply.send(Err(establishment(admission_failure(
                "usage_capacity_exceeded",
            ))));
            return Ok(());
        }
        let proposed = GenerationAdmissionRequest {
            requested_model_id: binding.route.model_id.clone(),
            binding,
            reason: NewGenerationReason::Realtime,
            limits,
        };
        let guard = tokio::select! {
            biased;
            () = self.dropped.cancelled() => return Err(cancelled()),
            check = io.run(admit_new(self.admission.as_ref(), proposed, &self.closing)) => match check {
                Ok(Ok(guard)) => guard,
                Ok(Err(error)) => {
                    let fence = error.cleanup_failure.is_some();
                    if fence {
                        self.cleanup_failure = error.cleanup_failure.as_deref().cloned();
                        self.unresolved_generation.clone_from(&error.evidence);
                    }
                    let _ = reply.send(Err(error));
                    return if fence { Err(protocol("realtime_budget_unconfirmed")) } else { Ok(()) };
                }
                Err(failure) => { let _ = reply.send(Err(establishment(failure))); return Ok(()); }
            },
        };
        let call = guard.evidence().call_id.clone();
        let body = self.create_body(&call, reply.is_closed());
        let body = match body {
            Ok(body) => body,
            Err(failure) => return self.fail_create(guard, failure, reply).await,
        };
        self.call_ids.insert(call.clone());
        self.responses
            .insert(guard.evidence().binding.response.clone());
        self.contributions
            .insert(guard.evidence().binding.contribution.clone());
        let mut active = Active {
            guard,
            deadline: Instant::now() + self.limits.deadline,
            remaining: self.limits.total_bytes,
            usage: UsageAccumulator::default(),
            parts: BTreeMap::new(),
            call_items: BTreeMap::new(),
            suppressed: suppress_flag(),
            drain: None,
            terminal: None,
        };
        // Only successful creates own a future ResponseDone, including across reconnect.
        let sent = tokio::select! {
            biased;
            () = self.dropped.cancelled() => Err(cancelled()),
            result = io.run(async {
                active.guard.dispatch_possible();
                #[cfg(feature = "testing")]
                if std::mem::take(&mut self.model.fail_create_write) {
                    return Err(protocol("realtime_write_failed"));
                }
                self.socket.send(Message::Text(body.into())).await
                    .map_err(|_| protocol("realtime_write_failed"))
            }) => result.and_then(std::convert::identity),
        };
        if let Err(failure) = sent {
            self.fail_create(active.guard, failure.clone(), reply)
                .await?;
            return Err(failure);
        }
        self.active = Some(active);
        let _ = reply.send(Ok(call));
        Ok(())
    }

    fn create_body(&self, call: &ModelCallId, abandoned: bool) -> Result<String, SafeFailure> {
        if self.closing.is_cancelled() || self.dropped.is_cancelled() || abandoned {
            return Err(cancelled());
        }
        if self.call_ids.contains(call) {
            return Err(admission_failure("model_call_check_failed"));
        }
        ClientEvent::Create {
            response: wire::CreateResponse::new(call, self.max_output_tokens),
            event_id: call.as_str(),
        }
        .encode(self.limits.event_bytes)
    }

    async fn fail_create(
        &mut self,
        guard: AdmissionGuard,
        failure: SafeFailure,
        reply: oneshot::Sender<Result<ModelCallId, EstablishError>>,
    ) -> Result<(), SafeFailure> {
        let evidence = guard.evidence().clone();
        let disposition = guard.unresolved_disposition();
        let reconcile = matches!(disposition, BudgetDisposition::Reconcile(_));
        let cleanup = finish_budget(guard, disposition, self.limits).await.err();
        let mut error = establishment(correlate(failure.clone(), &evidence.call_id));
        error.cleanup_failure = cleanup.clone().map(Box::new);
        error.evidence = Some(Box::new(evidence.clone()));
        let _ = reply.send(Err(error));
        if reconcile || cleanup.is_some() {
            self.unresolved_generation = Some(Box::new(evidence));
        }
        if let Some(cleanup) = cleanup {
            self.cleanup_failure = Some(cleanup);
            return Err(protocol("realtime_budget_unconfirmed"));
        }
        Ok(())
    }

    fn item_id(&mut self) -> String {
        let seq = self.next_item;
        self.next_item += 1;
        format!("item_oa_{seq:x}")
    }

    async fn guarded_image(
        &mut self,
        mime: &str,
        bytes: &Bytes,
        guard: ImageGuard,
        mut reply: oneshot::Sender<Result<Option<InputReceipt>, SafeFailure>>,
        io: &IoScope,
    ) -> Result<(), SafeFailure> {
        let id = self.item_id();
        let body = match self.image(&id, mime, bytes) {
            Ok(body) => body,
            Err(failure) => {
                let _ = reply.send(Err(failure));
                return Ok(());
            }
        };
        if self.inputs.len() >= MAX_USAGE_RECORDS {
            let _ = reply.send(Err(protocol("realtime_pending_input_capacity")));
            return Ok(());
        }
        let receipt = InputReceipt::Item(id);
        let mut started = false;
        let result = io
            .run(async {
                let ready = tokio::select! {
                    biased;
                    () = self.dropped.cancelled() => return Err(cancelled()),
                    () = reply.closed() => return Ok(None),
                    ready = poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx)) => ready,
                };
                ready.map_err(|_| protocol("realtime_write_failed"))?;
                let mut message = Some(Message::Text(body.into()));
                let mut success = false;
                guard(&receipt, &mut || {
                    if let Some(message) = message.take() {
                        started = true;
                        success = Pin::new(&mut self.socket).start_send(message).is_ok();
                    }
                    success
                });
                if !started {
                    return Ok(None);
                }
                if !success {
                    return Err(protocol("realtime_write_failed"));
                }
                self.socket
                    .flush()
                    .await
                    .map_err(|_| protocol("realtime_write_failed"))?;
                Ok(Some(receipt.clone()))
            })
            .await
            .and_then(std::convert::identity);
        if started {
            self.inputs.push_back(receipt);
        }
        let _ = reply.send(result.clone());
        result.map(|_| ())
    }

    fn supports_image(&self, mime: &str, bytes: &Bytes) -> bool {
        let caps = &self.profile.capabilities;
        caps.media_bytes == Support::Yes
            && matches!(mime, "image/jpeg" | "image/png")
            && supports(caps.image_mime.as_ref(), mime)
            && !bytes.is_empty()
    }

    fn image(&self, id: &str, mime: &str, bytes: &Bytes) -> Result<String, SafeFailure> {
        if self.supports_image(mime, bytes) {
            wire::image(id, mime, bytes, self.limits.event_bytes)
        } else {
            Err(projection_failure("unsupported_realtime_image"))
        }
    }

    async fn send(
        &mut self,
        input: RealtimeInput,
        reply: oneshot::Sender<Result<InputReceipt, SafeFailure>>,
        io: &IoScope,
    ) -> Result<(), SafeFailure> {
        let caps = &self.profile.capabilities;
        let limit = self.limits.event_bytes;
        let media = caps.media_bytes == Support::Yes;
        if matches!(
            input,
            RealtimeInput::Audio(_) | RealtimeInput::Commit | RealtimeInput::Clear
        ) && !(media && supports(caps.audio_mime.as_ref(), PCM))
        {
            let _ = reply.send(Err(projection_failure("unsupported_realtime_audio")));
            return Ok(());
        }
        if let RealtimeInput::Audio(bytes) = input {
            let chunk = wire::audio_chunk_size(limit);
            if bytes.is_empty()
                || bytes.len() % 2 != 0
                || chunk == 0
                || bytes.len() > self.limits.total_bytes
            {
                let _ = reply.send(Err(projection_failure("invalid_realtime_audio")));
            } else {
                self.audio = Some(AudioWrite {
                    bytes,
                    chunk,
                    deadline: Instant::now() + self.limits.deadline,
                    reply,
                });
            }
            return Ok(());
        }
        if self.inputs.len() >= MAX_USAGE_RECORDS {
            let _ = reply.send(Err(protocol("realtime_pending_input_capacity")));
            return Ok(());
        }
        let (receipt, body) = match input {
            RealtimeInput::Text(text) => {
                let id = self.item_id();
                let body = ClientEvent::Item {
                    item: ClientItem::Message {
                        id: &id,
                        role: "user",
                        content: [InputContent::InputText { text: &text }],
                    },
                }
                .encode(limit);
                if body.is_ok()
                    && (self.history_cursor.is_some() || self.reconnect.max_per_drop != 0)
                {
                    self.pending_text.insert(
                        id.clone(),
                        RealtimeHistoryTurn {
                            role: RealtimeHistoryRole::User,
                            text,
                        },
                    );
                }
                (InputReceipt::Item(id), body)
            }
            RealtimeInput::Image { mime, bytes } => {
                let id = self.item_id();
                let body = self.image(&id, &mime, &bytes);
                (InputReceipt::Item(id), body)
            }
            RealtimeInput::Commit => (InputReceipt::Commit, ClientEvent::Commit.encode(limit)),
            RealtimeInput::Clear => (InputReceipt::Clear, ClientEvent::Clear.encode(limit)),
            RealtimeInput::Audio(_) => unreachable!("handled before item framing"),
        };
        let body = match body {
            Ok(body) => body,
            Err(failure) => {
                let _ = reply.send(Err(failure));
                return Ok(());
            }
        };
        if self.closing.is_cancelled() || self.dropped.is_cancelled() {
            let _ = reply.send(Err(closed()));
            return Ok(());
        }
        self.inputs.push_back(receipt.clone());
        let sent = self.normal_write(body, io).await;
        let _ = reply.send(sent.clone().map(|()| receipt));
        sent
    }

    fn stop_audio(&mut self) {
        if let Some(audio) = self.audio.take() {
            let _ = audio.reply.send(Err(cancelled()));
        }
    }

    async fn write_audio(&mut self) -> Result<(), SafeFailure> {
        let mut audio = self.audio.take().expect("pending audio frame");
        if audio.reply.is_closed() {
            return Ok(());
        }
        let chunk = audio.bytes.split_to(audio.chunk.min(audio.bytes.len()));
        let io = IoScope::until(audio.deadline, self.closing.clone());
        let sent = self.normal_write(wire::audio(&chunk), &io).await;
        if sent.is_err() || audio.bytes.is_empty() {
            let _ = audio.reply.send(sent.clone().map(|()| InputReceipt::Audio));
        } else {
            self.audio = Some(audio);
        }
        sent
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep per-item write authorization and the NotSent-to-Unknown transition together"
    )]
    async fn send_result(
        &mut self,
        call: LiveCall,
        result: &RealtimeToolResult,
        current: &(dyn Fn() -> bool + Send + Sync),
        guard: SupplementGuard,
        reply: oneshot::Sender<ResultDelivery>,
        io: &IoScope,
    ) -> Result<(), SafeFailure> {
        if self.result.is_some()
            || self.calls.get(&call) != Some(&None)
            || self.closing.is_cancelled()
            || self.dropped.is_cancelled()
        {
            let _ = reply.send(ResultDelivery::NotSent(protocol(
                "realtime_result_not_sendable",
            )));
            return Ok(());
        }
        let item_id = self.item_id();
        let body = ClientEvent::Item {
            item: ClientItem::FunctionCallOutput {
                id: &item_id,
                call_id: &call.provider_call_id,
                output: &result.output,
            },
        }
        .encode(self.limits.event_bytes);
        let body = match body {
            Ok(body) => body,
            Err(failure) => {
                let _ = reply.send(ResultDelivery::NotSent(failure));
                return Ok(());
            }
        };
        let supplement = if result.images.is_empty() {
            None
        } else {
            if result
                .images
                .iter()
                .any(|image| !self.supports_image(&image.mime, &image.bytes))
            {
                let _ = reply.send(ResultDelivery::NotSent(projection_failure(
                    "unsupported_realtime_image",
                )));
                return Ok(());
            }
            let id = self.item_id();
            let limit = self
                .limits
                .event_bytes
                .min(self.limits.total_bytes.saturating_sub(body.len()));
            match wire::tool_supplement(
                &id,
                &item_id,
                &call.provider_call_id,
                &result.images,
                limit,
            ) {
                Ok(wire) => Some((id, wire)),
                Err(failure) => {
                    let _ = reply.send(ResultDelivery::NotSent(failure));
                    return Ok(());
                }
            }
        };
        let mut reply = Some(reply);
        let send = async {
            const REVOKED: &str = "realtime_result_revoked";
            poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx))
                .await
                .map_err(|_| protocol("realtime_write_failed"))?;
            if self.dropped.is_cancelled()
                || self.closing.is_cancelled()
                || !current()
                || reply.as_ref().is_none_or(oneshot::Sender::is_closed)
            {
                let _ = reply
                    .take()
                    .expect("unsent result reply")
                    .send(ResultDelivery::NotSent(protocol(REVOKED)));
                return Ok(());
            }
            self.result = Some(ResultAwaiting {
                evidence: ResultSend {
                    call,
                    item_id,
                    supplement_item_id: None,
                },
                output_ack: false,
                supplement_ack: supplement.is_none(),
                reply: reply.take(),
                deadline: Instant::now() + self.limits.deadline,
            });
            Pin::new(&mut self.socket)
                .start_send(Message::Text(body.into()))
                .map_err(|_| protocol("realtime_write_failed"))?;
            self.socket
                .flush()
                .await
                .map_err(|_| protocol("realtime_write_failed"))?;
            if let Some((id, wire)) = supplement {
                poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx))
                    .await
                    .map_err(|_| protocol("realtime_write_failed"))?;
                if self.dropped.is_cancelled() || self.closing.is_cancelled() || !current() {
                    return Err(protocol(REVOKED));
                }
                let mut item = Some((id, Message::Text(wire.into())));
                let mut started = None;
                guard(&mut || {
                    if !self.dropped.is_cancelled()
                        && !self.closing.is_cancelled()
                        && let Some((id, message)) = item.take()
                    {
                        self.result
                            .as_mut()
                            .expect("output was started")
                            .evidence
                            .supplement_item_id = Some(id);
                        started = Some(Pin::new(&mut self.socket).start_send(message));
                    }
                });
                started
                    .ok_or_else(|| protocol(REVOKED))?
                    .map_err(|_| protocol("realtime_write_failed"))?;
                self.socket
                    .flush()
                    .await
                    .map_err(|_| protocol("realtime_write_failed"))?;
            }
            Ok(())
        };
        let result = io.run(send).await.and_then(std::convert::identity);
        if let (Some(reply), Err(failure)) = (reply, &result) {
            let _ = reply.send(ResultDelivery::NotSent(failure.clone()));
        }
        result
    }

    fn enqueue(&mut self, event: RealtimeEvent, suppress: Option<Arc<AtomicBool>>) {
        if let RealtimeEvent::InputTranscriptDone { text, .. } = &event
            && self.history_cursor.is_some()
        {
            self.record_turn(RealtimeHistoryTurn {
                role: RealtimeHistoryRole::User,
                text: text.clone(),
            });
        }
        if self.reconnect.max_per_drop != 0
            && let RealtimeEvent::TextDone { text, .. } | RealtimeEvent::TranscriptDone { text, .. } =
                &event
        {
            self.pending_output.push(RealtimeHistoryTurn {
                role: RealtimeHistoryRole::Assistant,
                text: text.clone(),
            });
        }
        if self.is_closing
            || suppress
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return;
        }
        self.queued.push_back(MessageEvent { event, suppress });
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep socket event ordering and response fences in one place"
    )]
    fn receive(&mut self, text: &str) -> Result<(), SafeFailure> {
        let mut frame = decode(text)?;
        let kind = frame.kind;
        let cancel_race = kind == EventKind::Error
            && frame
                .error
                .as_ref()
                .is_some_and(|error| error.code.as_deref() == Some("response_cancel_not_active"))
            && error_event_id(&frame).is_some_and(|id| self.cancel_events.contains(id));
        // A known late cancel rejection belongs to its old response, not the active byte budget.
        if cancel_race
            && self
                .active
                .as_ref()
                .is_none_or(|active| !active.matches_cancel_error(&frame))
        {
            return Ok(());
        }
        if let Some(active) = &mut self.active {
            let remaining = active
                .drain
                .as_mut()
                .map_or(&mut active.remaining, |drain| &mut drain.remaining);
            if let Err(failure) = charge(remaining, text.len()) {
                active.terminal = None;
                active.retain_over_limit(&mut frame, &self.provider_responses, cancel_race);
                return Err(failure);
            }
        }
        if cancel_race {
            if let Some(active) = &mut self.active {
                active.observe(&mut frame)?;
            }
            return Ok(());
        }
        match kind {
            EventKind::SessionUpdated => return frame.assert_manual(self.input_transcription),
            EventKind::SessionCreated => return Err(protocol("realtime_session_replaced")),
            EventKind::ItemAdded | EventKind::ItemDone => {
                return self.item_ack(frame.item);
            }
            EventKind::InputCommitted => {
                self.input_ack(InputReceipt::Commit);
                return Ok(());
            }
            EventKind::InputCleared => {
                self.input_ack(InputReceipt::Clear);
                return Ok(());
            }
            EventKind::ItemTruncated => return self.truncated(&mut frame),
            EventKind::InputTranscriptDelta | EventKind::InputTranscriptDone
                if self.input_transcription =>
            {
                let item_id = frame.item_id.take().ok_or_else(invalid)?.into_owned();
                let event = if kind == EventKind::InputTranscriptDelta {
                    RealtimeEvent::InputTranscriptDelta {
                        item_id,
                        text: frame.delta.take().ok_or_else(invalid)?.into_owned(),
                    }
                } else {
                    RealtimeEvent::InputTranscriptDone {
                        item_id,
                        text: frame.transcript.take().ok_or_else(invalid)?.into_owned(),
                    }
                };
                self.enqueue(event, None);
                return Ok(());
            }
            EventKind::InputTranscription
            | EventKind::InputTranscriptDelta
            | EventKind::InputTranscriptDone => {
                return Err(protocol("realtime_unadmitted_transcription"));
            }
            kind if kind.is_response() || kind == EventKind::Error => (),
            _ => return Ok(()),
        }
        if kind == EventKind::ResponseCreated {
            return self.created(&mut frame);
        }
        let Some(active) = &mut self.active else {
            return Err(protocol(if kind == EventKind::Error {
                "realtime_provider_error"
            } else {
                "realtime_unadmitted_response"
            }));
        };
        active.associate(kind, &mut frame)?;
        let prior_usage = active.usage.position();
        let complete_usage = active.observe(&mut frame)?;
        let mask = active.suppressed.clone();
        let draining = active.drain.is_some();
        let event = match kind {
            EventKind::Error => return Err(protocol("realtime_provider_error")),
            EventKind::ResponseDone => {
                active.done(&frame, complete_usage)?;
                None
            }
            _ if draining => None,
            EventKind::OutputItemDone => {
                let response = active.response().clone();
                self.function_call(response, frame.item)?
            }
            _ => active.output(kind, frame)?,
        };
        let usage = (!draining).then(|| self.usage_event(prior_usage)).flatten();
        if let Some(usage) = usage {
            self.enqueue(usage, None);
        }
        if let Some(event) = event {
            self.enqueue(event, Some(mask));
        }
        Ok(())
    }

    fn usage_event(&self, before: Option<u64>) -> Option<RealtimeEvent> {
        let active = self.active.as_ref()?;
        let observed = &active.guard.evidence().usage;
        (observed.last_position.is_some() && observed.last_position > before).then(|| {
            RealtimeEvent::Usage {
                response: active.response().clone(),
                usage: Box::new(observed.usage.clone()),
            }
        })
    }

    fn created(&mut self, frame: &mut Frame<'_>) -> Result<(), SafeFailure> {
        let active = self
            .active
            .as_mut()
            .ok_or_else(|| protocol("realtime_unadmitted_response"))?;
        if !active.expects_created(frame, &self.provider_responses) {
            return Err(protocol("realtime_response_mismatch"));
        }
        let id = wire_id(frame)
            .expect("associated response.created")
            .to_owned();
        active.guard.dispatched();
        active
            .guard
            .observe_metadata(None, Some(id.clone()), PriceContext::default());
        self.provider_responses.insert(id.clone());
        active.observe(frame)?;
        let started = RealtimeEvent::ResponseStarted {
            response: active.response().clone(),
            provider_response_id: id,
        };
        let mask = active.suppressed.clone();
        let usage = self.usage_event(None);
        if mask.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(usage) = usage {
            self.enqueue(usage, None);
        }
        self.enqueue(started, Some(mask));
        Ok(())
    }

    fn function_call(
        &mut self,
        response: ResponseId,
        item: Option<Item<'_>>,
    ) -> Result<Option<RealtimeEvent>, SafeFailure> {
        let Some(item) = item.filter(|item| {
            item.kind == "function_call" && item.status.as_deref() == Some("completed")
        }) else {
            return Ok(None);
        };
        let item_id = required_id(item.id)?;
        let ordinal = self
            .active
            .as_ref()
            .and_then(|active| active.call_items.get(&item_id))
            .ok_or_else(invalid)?
            .0;
        let call = LiveCall {
            session: self.session,
            response,
            item_id,
            provider_call_id: required_id(item.call_id)?,
            ordinal,
        };
        if self.calls.contains_key(&call) {
            return Ok(None);
        }
        if self.calls.len() >= MAX_USAGE_RECORDS {
            return Err(protocol("realtime_identity_capacity"));
        }
        if self.calls.iter().any(|(prior, ack)| {
            let same_call_id = prior.provider_call_id == call.provider_call_id;
            (prior.response == call.response && prior.item_id == call.item_id)
                || (same_call_id && (prior.response == call.response || ack.is_none()))
        }) {
            return Err(protocol("realtime_function_call_mismatch"));
        }
        let name = take_text(item.name)?;
        if !self.functions.contains(&name) {
            return Err(protocol("realtime_unprepared_function_call"));
        }
        let arguments = take_text(item.arguments)?;
        self.calls.insert(call.clone(), None);
        Ok(Some(RealtimeEvent::FunctionCall {
            call,
            name,
            arguments,
        }))
    }

    fn item_ack(&mut self, item: Option<Item<'_>>) -> Result<(), SafeFailure> {
        let Some(item) = item else {
            return Err(invalid());
        };
        if item.kind != "function_call_output" {
            if item.kind == "message"
                && item.role.as_deref() == Some("user")
                && let Some(id) = item.id
            {
                if let Some(pending) = self.result.as_mut().filter(|pending| {
                    pending.evidence.supplement_item_id.as_deref() == Some(id.as_ref())
                }) {
                    pending.supplement_ack = true;
                    self.confirm_result();
                } else {
                    self.input_ack(InputReceipt::Item(id.into_owned()));
                }
            }
            return Ok(());
        }
        let id = required_id(item.id)?;
        let call = required_id(item.call_id)?;
        if self
            .calls
            .iter()
            .any(|(known, ack)| ack.as_ref() == Some(&id) && known.provider_call_id == call)
        {
            return Ok(()); // when added and done acknowledge the same item
        }
        let pending = self
            .result
            .as_mut()
            .ok_or_else(|| protocol("realtime_result_ack_mismatch"))?;
        if pending.evidence.item_id != id || pending.evidence.call.provider_call_id != call {
            return Err(protocol("realtime_result_ack_mismatch"));
        }
        pending.output_ack = true;
        self.confirm_result();
        Ok(())
    }

    fn confirm_result(&mut self) {
        if !self.result.as_ref().is_some_and(|pending| {
            pending.output_ack && pending.supplement_ack && pending.reply.is_some()
        }) {
            return;
        }
        let mut pending = self.result.take().expect("matched pending send");
        self.calls.insert(
            pending.evidence.call.clone(),
            Some(pending.evidence.item_id.clone()),
        );
        if let Some(reply) = pending.reply.take() {
            let _ = reply.send(ResultDelivery::Confirmed(pending.evidence.clone()));
        }
    }

    fn input_ack(&mut self, receipt: InputReceipt) {
        if let Some(index) = self.inputs.iter().position(|pending| pending == &receipt) {
            self.inputs.remove(index);
            // A drain accepts no new inputs. The bounded pending-input list supplies all
            // ACKs that may be queued here, even when the consumer is backpressured.
            if let InputReceipt::Item(id) = &receipt
                && let Some(turn) = self.pending_text.remove(id)
            {
                self.record_turn(turn);
            }
            self.enqueue(RealtimeEvent::InputAcknowledged(receipt), None);
        }
    }

    fn truncated(&mut self, frame: &mut Frame<'_>) -> Result<(), SafeFailure> {
        let drain = self
            .active
            .as_mut()
            .and_then(|active| active.drain.as_mut())
            .ok_or_else(invalid)?;
        if !drain.truncate_sent
            || !drain.playback.as_ref().is_some_and(|at| {
                frame.item_id.as_deref() == Some(at.item_id.as_str())
                    && frame.content_index == Some(at.content_index)
                    && frame.audio_end_ms == Some(at.audio_end_ms)
            })
        {
            return Err(protocol("realtime_truncate_ack_mismatch"));
        }
        drain.playback = None;
        Ok(())
    }

    async fn settle(&mut self) -> Result<(), SafeFailure> {
        let active = self.active.take().expect("terminal response");
        let (end, complete_usage) = active.ready_terminal().expect("ready to settle");
        let disposition = active.settlement(complete_usage);
        let complete = disposition.is_some();
        let disposition = disposition.unwrap_or_else(|| active.guard.unresolved_disposition());
        let reply = active.drain.and_then(|drain| drain.reply);
        let evidence = active.guard.evidence().clone();
        let outcome = match finish_budget(active.guard, disposition, self.limits).await {
            Ok(()) if complete => Ok(()),
            Ok(()) => Err(protocol("realtime_terminal_evidence_incomplete")),
            Err(cleanup) => {
                self.cleanup_failure = Some(cleanup);
                Err(protocol("realtime_budget_unconfirmed"))
            }
        }
        .map_err(|failure| correlate(failure, &evidence.call_id));
        if let Some(reply) = reply {
            let _ = reply.send(outcome.clone());
        }
        let response = Box::new(ResponseOutcome { end, evidence });
        if outcome.is_err() {
            self.unresolved_generation = Some(Box::new(response.evidence.clone()));
        } else if !self.is_closing {
            self.enqueue(RealtimeEvent::ResponseDone(response.clone()), None);
        }
        let turns = std::mem::take(&mut self.pending_output);
        if end == ResponseEnd::Completed && outcome.is_ok() {
            for turn in turns {
                self.record_turn(turn);
            }
        }
        self.last_response = Some(response);
        outcome
    }

    async fn finish(mut self, mut failure: Option<SafeFailure>) -> RealtimeClose {
        self.closing.cancel();
        self.stop_audio();
        if let Some(result) = self.result.take() {
            self.unresolved_results.push(result.evidence.clone());
        }
        self.unresolved_inputs.extend(self.inputs.drain(..));
        let _ = timeout(self.limits.deadline, self.socket.close(None)).await;
        let mut unresolved_playback = self.unresolved_playback.take();
        if let Some(active) = self.active.take() {
            active.suppressed.store(true, Ordering::Release);
            let cause = active.correlate(failure.take().unwrap_or_else(closed));
            let evidence = active.guard.evidence().clone();
            let (end, disposition) = active
                .ready_terminal()
                .and_then(|(end, complete_usage)| {
                    Some((Some(end), active.settlement(complete_usage)?))
                })
                .unwrap_or_else(|| (None, active.guard.unresolved_disposition()));
            let reconcile = matches!(disposition, BudgetDisposition::Reconcile(_));
            self.cleanup_failure = finish_budget(active.guard, disposition, self.limits)
                .await
                .err();
            let unresolved = reconcile || self.cleanup_failure.is_some();
            if let Some(end) = end {
                if unresolved {
                    self.unresolved_generation = Some(Box::new(evidence.clone()));
                }
                self.last_response = Some(Box::new(ResponseOutcome { end, evidence }));
            } else if unresolved {
                self.unresolved_generation = Some(Box::new(evidence));
            }
            if let Some(drain) = active.drain {
                if drain.playback.is_some() {
                    unresolved_playback = drain.playback;
                }
                if let Some(reply) = drain.reply {
                    let _ = reply.send(Err(cause.clone()));
                }
            }
            failure = Some(cause);
        }
        RealtimeClose {
            failure,
            cleanup_failure: self.cleanup_failure,
            response: self.last_response,
            unresolved_generation: self.unresolved_generation,
            unresolved_results: self.unresolved_results,
            unresolved_inputs: self.unresolved_inputs,
            unresolved_playback,
        }
    }
}

async fn deadline(at: Option<Instant>) {
    if let Some(at) = at {
        sleep_until(at).await;
    } else {
        std::future::pending::<()>().await;
    }
}

async fn finish_budget(
    guard: AdmissionGuard,
    disposition: BudgetDisposition,
    limits: TransportLimits,
) -> Result<(), SafeFailure> {
    let cancel = CancellationToken::new();
    timeout(
        limits.deadline.min(std::time::Duration::from_secs(5)),
        guard.finish(disposition, &cancel),
    )
    .await
    .map_err(|_| protocol("realtime_budget_disposition_timeout"))?
}

fn wire_id<'a>(frame: &'a Frame<'_>) -> Option<&'a str> {
    frame
        .response
        .as_ref()
        .and_then(|response| response.id.as_deref())
        .or(frame.response_id.as_deref())
}

fn consistent_wire_id(frame: &Frame<'_>) -> bool {
    frame
        .response_id
        .as_deref()
        .is_none_or(|outer| Some(outer) == wire_id(frame))
}

fn error_event_id<'a>(frame: &'a Frame<'_>) -> Option<&'a str> {
    frame
        .error
        .as_ref()
        .and_then(|error| error.event_id.as_deref())
}

fn correlation_matches(frame: &Frame<'_>, guard: &AdmissionGuard, required: bool) -> bool {
    let correlation = frame
        .response
        .as_ref()
        .and_then(|response| response.metadata.as_ref())
        .and_then(|metadata| metadata.owlagent_call_id.as_deref());
    correlation.map_or(!required, |id| id == guard.evidence().call_id.as_str())
}

fn settlement_known(evidence: &GenerationEvidence) -> bool {
    let usage = &evidence.usage.usage;
    usage.counts.total_tokens().is_some()
        && usage.issues.is_empty()
        && evidence
            .native_effects
            .iter()
            .all(|effect| effect.result_observed)
}

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control)
}
fn invalid() -> SafeFailure {
    protocol("realtime_invalid_event")
}
fn take_text(value: Option<Cow<'_, str>>) -> Result<String, SafeFailure> {
    value.map(Cow::into_owned).ok_or_else(invalid)
}
fn required_id(value: Option<Cow<'_, str>>) -> Result<String, SafeFailure> {
    take_text(value.filter(|value| valid_id(value)))
}
