use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::poll_fn,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{Sink, SinkExt};
use owlagent_core::{
    ContributionKey, MAX_USAGE_RECORDS, ModelCallId, RequestUsage, ResponseId, SafeFailure,
    UsageAccumulator, UsageUpdate, UsageUpdateMode,
};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::tungstenite::Message;

use super::{super::decode::GoogleUsage, GoogleRealtime, cleanup_timeout, read, wire, write};
use crate::{
    AdmissionGuard, BudgetDisposition, CancellationToken, EstablishError, GenerationAdmission,
    GenerationAdmissionRequest, GenerationBinding, GenerationLimits, NewGenerationReason, Support,
    adapters::{TransportLimits, endpoint::IoScope, ws::Socket},
    interface::{admit_new, cancelled, correlate, establishment, valid_generation_binding},
    projection::projection_failure,
    realtime::{
        Command, InputReceipt, Interrupt, LiveCall, MessageEvent, NEXT_SESSION, OutputPart, QUEUE,
        RealtimeAudioFormat, RealtimeClose, RealtimeConfig, RealtimeEvent, RealtimeHandle,
        RealtimeHistoryRole, RealtimeHistoryTurn, RealtimeInput, RealtimeSession,
        RealtimeToolResult, ResponseEnd, ResponseOutcome, ResultDelivery, ResultSend,
        SupplementGuard, closed,
    },
    stream::protocol,
};

struct Active {
    guard: AdmissionGuard,
    deadline: Instant,
    remaining: usize,
    delivered: Vec<ResultSend>,
    input: Vec<RealtimeHistoryTurn>,
    recorded_input: usize,
    text: String,
    transcript: String,
    input_transcript: String,
    audio: bool,
    thought: bool,
    usage: UsageAccumulator,
    raw_usage: GoogleUsage,
    calls: BTreeMap<String, (LiveCall, String, CancellationToken)>,
    seen_calls: BTreeSet<String>,
    suppress: Arc<AtomicBool>,
    interrupted: bool,
    interrupt: Option<oneshot::Sender<Result<(), SafeFailure>>>,
}

impl Active {
    fn part(&self) -> OutputPart {
        let response = self.guard.evidence().binding.response.clone();
        OutputPart {
            item_id: format!("google_live:{}", response.as_str()),
            response,
            content_index: 0,
        }
    }
    fn content(
        &mut self,
        content: &Value,
        part: &OutputPart,
        out: &mut Vec<RealtimeEvent>,
    ) -> Result<bool, SafeFailure> {
        let invalid = || protocol("google_live_invalid_frame");
        let mut done = false;
        if let Some(content) = content.as_object() {
            done = content.get("turnComplete").and_then(Value::as_bool) == Some(true);
            if content.get("interrupted").and_then(Value::as_bool) == Some(true) {
                self.interrupted = true;
                self.suppress.store(true, Ordering::Release);
            }
            if let Some(parts) = content.get("modelTurn").and_then(|turn| turn.get("parts")) {
                for value in parts.as_array().ok_or_else(invalid)? {
                    if value["thought"].as_bool() == Some(true) {
                        self.thought = true;
                        continue;
                    }
                    if let Some(text) = value["text"].as_str() {
                        self.text.push_str(text);
                        out.push(RealtimeEvent::TextDelta {
                            part: part.clone(),
                            text: text.to_owned(),
                        });
                    } else if let Some(blob) = value.get("inlineData") {
                        if !matches!(
                            blob["mimeType"].as_str(),
                            Some("audio/pcm" | "audio/pcm;rate=24000")
                        ) {
                            return Err(invalid());
                        }
                        let bytes = STANDARD
                            .decode(blob["data"].as_str().ok_or_else(invalid)?)
                            .map_err(|_| invalid())?;
                        if bytes.is_empty() || bytes.len() % 2 != 0 {
                            return Err(invalid());
                        }
                        self.audio = true;
                        out.push(RealtimeEvent::AudioDelta {
                            part: part.clone(),
                            audio: bytes.into(),
                        });
                    }
                }
            }
            for (key, input) in [("inputTranscription", true), ("outputTranscription", false)] {
                if let Some(text) = content
                    .get(key)
                    .and_then(|value| value.get("text"))
                    .and_then(Value::as_str)
                {
                    if input {
                        self.input_transcript.push_str(text);
                        out.push(RealtimeEvent::InputTranscriptDelta {
                            item_id: part.item_id.clone(),
                            text: text.to_owned(),
                        });
                    } else {
                        self.transcript.push_str(text);
                        out.push(RealtimeEvent::TranscriptDelta {
                            part: part.clone(),
                            text: text.to_owned(),
                        });
                    }
                }
            }
        } else if !content.is_null() {
            return Err(invalid());
        }
        Ok(done)
    }

    fn ready_batch(&self, events: &mut Vec<RealtimeEvent>) {
        let calls: BTreeMap<_, _> = events
            .iter()
            .filter_map(|event| {
                let RealtimeEvent::FunctionCall { call, .. } = event else {
                    return None;
                };
                let (_, _, token) = self.calls.get(&call.provider_call_id)?;
                Some((call.clone(), token.clone()))
            })
            .collect();
        if !calls.is_empty() {
            events.push(RealtimeEvent::FunctionBatchReady {
                evidence: Box::new(self.guard.evidence().clone()),
                calls,
            });
        }
    }

    fn complete_parts(&self, part: &OutputPart, out: &mut Vec<RealtimeEvent>) {
        if !self.interrupted {
            if !self.text.is_empty() {
                out.push(RealtimeEvent::TextDone {
                    part: part.clone(),
                    text: self.text.clone(),
                });
            }
            if self.audio {
                out.push(RealtimeEvent::AudioDone(part.clone()));
            }
            if !self.transcript.is_empty() {
                out.push(RealtimeEvent::TranscriptDone {
                    part: part.clone(),
                    text: self.transcript.clone(),
                });
            }
            if !self.input_transcript.is_empty() {
                out.push(RealtimeEvent::InputTranscriptDone {
                    item_id: part.item_id.clone(),
                    text: self.input_transcript.clone(),
                });
            }
        }
    }

    fn observe_usage(&mut self, usage: &Value) -> Result<RequestUsage, SafeFailure> {
        let report = wire::usage(&mut self.raw_usage, usage, self.thought)?;
        let position = self.usage.position().unwrap_or(0) + 1;
        self.usage
            .apply(UsageUpdate {
                position,
                mode: UsageUpdateMode::Cumulative,
                usage: report.clone(),
            })
            .map_err(|_| protocol("provider_invalid_usage"))?;
        self.guard.observe_usage(self.usage.export_state());
        Ok(report)
    }

    fn tools(
        &mut self,
        frame: &Value,
        part: &OutputPart,
        tools: &[crate::ToolDefinition],
        session: u64,
        out: &mut Vec<RealtimeEvent>,
    ) -> Result<Vec<LiveCall>, SafeFailure> {
        let invalid = || protocol("google_live_invalid_frame");
        if let Some(calls) = frame.get("toolCall") {
            let declarations = calls["functionCalls"].as_array().ok_or_else(invalid)?;
            for value in declarations {
                let (Some(id), Some(name)) = (value["id"].as_str(), value["name"].as_str()) else {
                    return Err(invalid());
                };
                if id.is_empty()
                    || id.len() > 512
                    || name.is_empty()
                    || !tools.iter().any(|tool| tool.name() == name)
                    || self.seen_calls.len() == MAX_USAGE_RECORDS
                    || !self.seen_calls.insert(id.to_owned())
                {
                    return Err(invalid());
                }
                let args = value
                    .get("args")
                    .filter(|args| args.is_object())
                    .ok_or_else(invalid)?
                    .to_string();
                let ordinal = u32::try_from(self.seen_calls.len() - 1).map_err(|_| invalid())?;
                let call = LiveCall {
                    session,
                    response: part.response.clone(),
                    item_id: format!("{}:tool:{ordinal}", part.item_id),
                    provider_call_id: id.to_owned(),
                    ordinal,
                };
                self.calls.insert(
                    id.to_owned(),
                    (call.clone(), name.to_owned(), CancellationToken::new()),
                );
                out.push(RealtimeEvent::FunctionCall {
                    call,
                    name: name.to_owned(),
                    arguments: args,
                });
            }
        }
        let cancelled_calls = if let Some(cancellation) = frame.get("toolCallCancellation") {
            let ids = cancellation["ids"].as_array().ok_or_else(invalid)?;
            let mut cancelled_calls = Vec::new();
            for id in ids {
                if let Some((call, _, token)) = self.calls.remove(id.as_str().ok_or_else(invalid)?)
                {
                    token.cancel();
                    cancelled_calls.push(call);
                }
            }
            cancelled_calls
        } else {
            Vec::new()
        };
        Ok(cancelled_calls)
    }
}

struct Owner {
    model: GoogleRealtime,
    socket: Socket,
    setup: Value,
    config: RealtimeConfig,
    limits: TransportLimits,
    admission: Arc<dyn GenerationAdmission>,
    session: u64,
    cancel: CancellationToken,
    stop: CancellationToken,
    pending: Vec<(InputReceipt, Value, Option<RealtimeHistoryTurn>)>,
    pending_bytes: usize,
    inputs_on_wire: Vec<InputReceipt>,
    active: Option<Active>,
    history: Vec<RealtimeHistoryTurn>,
    resumption: Option<String>,
    resumption_current: bool,
    repair_handle: Option<String>,
    reconnects: u32,
    sequence: u64,
    responses: BTreeSet<ResponseId>,
    contributions: BTreeSet<ContributionKey>,
    events: VecDeque<MessageEvent>,
    close: RealtimeClose,
    activity_open: bool,
}

pub(super) fn start(
    model: GoogleRealtime,
    socket: Socket,
    setup: Value,
    mut config: RealtimeConfig,
    admission: Arc<dyn GenerationAdmission>,
    cancel: CancellationToken,
    limits: TransportLimits,
) -> RealtimeSession {
    let (commands, command_rx) = mpsc::channel(QUEUE);
    let (controls, control_rx) = mpsc::channel(QUEUE);
    let (events, event_rx) = mpsc::channel(QUEUE);
    let (terminal_tx, terminal) = watch::channel(None);
    let stop = cancel.child_token();
    let handle = RealtimeHandle {
        commands,
        controls,
        closing: stop.clone(),
        terminal,
    };
    let history = std::mem::take(&mut config.history);
    let owner = Owner {
        model,
        socket,
        setup,
        config,
        limits,
        admission,
        session: NEXT_SESSION.fetch_add(1, Ordering::Relaxed),
        cancel,
        stop: stop.clone(),
        pending: Vec::new(),
        pending_bytes: 0,
        inputs_on_wire: Vec::new(),
        active: None,
        history,
        resumption: None,
        resumption_current: false,
        repair_handle: None,
        reconnects: 0,
        sequence: 0,
        responses: BTreeSet::new(),
        contributions: BTreeSet::new(),
        events: VecDeque::new(),
        close: RealtimeClose::default(),
        activity_open: false,
    };
    tokio::spawn(owner.run(command_rx, control_rx, events, terminal_tx));
    RealtimeSession {
        handle,
        events: event_rx,
        dropped: stop,
    }
}

impl Owner {
    async fn run(
        mut self,
        mut commands: mpsc::Receiver<Command>,
        mut controls: mpsc::Receiver<Interrupt>,
        events: mpsc::Sender<MessageEvent>,
        terminal: watch::Sender<Option<Arc<RealtimeClose>>>,
    ) {
        self.close.failure = self
            .drive(&mut commands, &mut controls, &events)
            .await
            .err();
        self.stop.cancel();
        commands.close();
        controls.close();
        if let Some(active) = self.active.take() {
            let _ = self.finish(active, ResponseEnd::Interrupted, false).await;
        }
        self.close
            .unresolved_inputs
            .extend(self.pending.drain(..).map(|(receipt, _, _)| receipt));
        self.close
            .unresolved_inputs
            .append(&mut self.inputs_on_wire);
        let _ = timeout(cleanup_timeout(self.limits), self.socket.close(None)).await;
        if let Some(hook) = self.config.close_hook.take() {
            hook(&self.close);
        }
        let _ = terminal.send(Some(Arc::new(self.close)));
    }

    async fn drive(
        &mut self,
        commands: &mut mpsc::Receiver<Command>,
        controls: &mut mpsc::Receiver<Interrupt>,
        events: &mpsc::Sender<MessageEvent>,
    ) -> Result<(), SafeFailure> {
        loop {
            let deadline = self.active.as_ref().map(|active| active.deadline);
            tokio::select! {
                biased;
                () = self.stop.cancelled() => return Ok(()),
                () = async { if let Some(at) = deadline { tokio::time::sleep_until(at).await; } else { std::future::pending().await } } => return Err(protocol("google_live_generation_timeout")),
                permit = events.reserve(), if !self.events.is_empty() => {
                    permit.map_err(|_| cancelled())?.send(self.events.pop_front().expect("queued event"));
                }
                command = controls.recv() => {
                    if let Err(error) = self.interrupt(command.ok_or_else(closed)?).await { self.link_error(error).await?; }
                }
                command = commands.recv(), if self.events.len() < QUEUE => {
                    if let Err(error) = self.command(command.ok_or_else(closed)?).await { self.link_error(error).await?; }
                }
                frame = read(&mut self.socket), if self.events.len() < QUEUE => {
                    match frame {
                        Ok(frame) => {
                            let go_away = frame.get("goAway").is_some();
                            self.receive(frame).await?;
                            if go_away { self.reconnect(protocol("google_live_go_away")).await?; }
                        }
                        Err(error) => self.link_error(error).await?,
                    }
                }
            }
        }
    }

    async fn link_error(&mut self, error: SafeFailure) -> Result<(), SafeFailure> {
        if error.code == "google_live_connection_lost" {
            self.reconnect(error).await
        } else {
            Err(error)
        }
    }

    fn enqueue(&mut self, event: RealtimeEvent, suppress: Option<Arc<AtomicBool>>) {
        self.events.push_back(MessageEvent { event, suppress });
    }

    async fn reconnect(&mut self, failure: SafeFailure) -> Result<(), SafeFailure> {
        if let Some(notify) = &self.config.transport_reset {
            notify(crate::realtime::RealtimeTransportReset::Disconnected);
        }
        self.activity_open = false;
        let inputs_confirmed = self.inputs_on_wire.is_empty();
        self.close
            .unresolved_inputs
            .append(&mut self.inputs_on_wire);
        let mut active = self.active.take();
        if let Some(active) = &active {
            active.suppress.store(true, Ordering::Release);
        }
        let lost = active
            .as_mut()
            .map_or_default(|active| std::mem::take(&mut active.calls));
        if !lost.is_empty() {
            let calls = lost
                .values()
                .map(|(call, _, token)| {
                    token.cancel();
                    call.clone()
                })
                .collect();
            self.enqueue(RealtimeEvent::ToolCallsCancelled { calls }, None);
        }
        let mut retries = 0;
        let current = std::mem::take(&mut self.resumption_current);
        let idle_handle = self.resumption.take().filter(|_| current);
        let repair_handle = self.repair_handle.take().filter(|_| !lost.is_empty());
        let mut handle = repair_handle.or(idle_handle);
        while let Some(delay) = self
            .config
            .reconnect
            .next_delay(retries, &mut self.reconnects)
        {
            retries += 1;
            let reopened = tokio::select! {
                biased;
                () = self.stop.cancelled() => break,
                reopened = async {
                    sleep(delay).await;
                    let seed = handle.is_none().then(|| self.config.history_cursor.as_ref().and_then(|history| history.seed(&self.history))).flatten();
                    self.model.open(&self.setup, seed.as_deref().unwrap_or(&self.history), handle.as_deref(), &self.cancel).await
                } => reopened,
            };
            match reopened {
                Ok(mut socket) => {
                    if handle.is_some()
                        && !lost.is_empty()
                        && let Some(active) = active.as_mut()
                        && self.repair_lost(&mut socket, active, &lost).await.is_err()
                    {
                        // This handle might not cover the missing call, or the socket might have
                        // failed after the write. Retry as a new session; never repeat the repair.
                        handle = None;
                        continue;
                    }
                    if let Some(active) = active.take() {
                        self.finish(active, ResponseEnd::Interrupted, false).await?;
                    }
                    self.socket = socket;
                    let state_restored =
                        current && handle.is_some() && lost.is_empty() && inputs_confirmed;
                    // Keep a valid quiescent handle across repeated rotations. A tool repair may
                    // have advanced the remote exchange, so that handle is deliberately retired.
                    if lost.is_empty() {
                        self.resumption = handle;
                        self.resumption_current = state_restored;
                    }
                    if let Some(notify) = &self.config.transport_reset {
                        notify(crate::realtime::RealtimeTransportReset::Reconnected {
                            state_restored,
                        });
                    }
                    self.enqueue(RealtimeEvent::Reconnected { state_restored }, None);
                    return Ok(());
                }
                Err(_) => handle = None,
            }
        }
        if let Some(active) = active {
            self.finish(active, ResponseEnd::Interrupted, false).await?;
        }
        if self.stop.is_cancelled() {
            Ok(())
        } else {
            Err(failure)
        }
    }

    async fn repair_lost(
        &mut self,
        socket: &mut Socket,
        active: &mut Active,
        lost: &BTreeMap<String, (LiveCall, String, CancellationToken)>,
    ) -> Result<(), SafeFailure> {
        let repaired = lost.iter().map(|(id, (_, name, _))| json!({"id": id, "name": name, "response": {"error": "Tool execution was interrupted."}})).collect::<Vec<_>>();
        let body = wire::encode(
            &json!({"toolResponse": {"functionResponses": repaired}}),
            self.limits.event_bytes,
        )?;
        // The original admitted turn still owns any generation this write could trigger. Do not
        // admit a new turn or expose the stale output until the repair reaches its terminal fence.
        let result = timeout(cleanup_timeout(self.limits), async {
            active.guard.dispatch_possible();
            write(socket, body).await?;
            loop {
                let frame = read(socket).await?;
                active.remaining = active
                    .remaining
                    .checked_sub(frame.to_string().len())
                    .ok_or_else(|| protocol("google_live_response_capacity"))?;
                if frame.get("toolCall").is_some()
                    || frame.get("goAway").is_some()
                    || frame.get("error").is_some()
                {
                    return Err(protocol("google_live_repair_incomplete"));
                }
                if let Some(usage) = frame.get("usageMetadata") {
                    active.observe_usage(usage)?;
                }
                if frame["serverContent"]["turnComplete"].as_bool() == Some(true) {
                    return Ok(());
                }
            }
        });
        tokio::select! {
            biased;
            () = self.stop.cancelled() => Err(cancelled()),
            result = result => result.map_err(|_| protocol("google_live_repair_incomplete"))?,
        }
    }

    async fn command(&mut self, command: Command) -> Result<(), SafeFailure> {
        match command {
            Command::Send(input, reply) => {
                let _ = reply.send(self.stage(input));
            }
            Command::GuardedImage(mime, bytes, guard, reply) => {
                // Only a non-proactive manual connection can accept an idle guarded video write
                // without dispatch authority. It is context for the next admitted activity.
                if self.model.options.proactive_audio
                    || bytes.len() > self.limits.event_bytes
                    || self.input_count() >= MAX_USAGE_RECORDS
                    || !self.valid_jpeg(&mime, &bytes)
                {
                    let _ = reply.send(Err(projection_failure(
                        "google_live_guarded_image_not_supported",
                    )));
                    return Ok(());
                }
                let receipt = self.item();
                let body = match wire::encode(&wire::video(&bytes), self.limits.event_bytes) {
                    Ok(body) => body,
                    Err(error) => {
                        let _ = reply.send(Err(error));
                        return Ok(());
                    }
                };
                let io = IoScope::new(self.limits, self.stop.clone());
                let result = io
                    .run(poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx)))
                    .await?;
                result.map_err(|_| protocol("google_live_connection_lost"))?;
                let mut body = Some(body);
                let mut sent = None;
                guard(&receipt, &mut || {
                    if let Some(body) = body.take() {
                        sent =
                            Some(Pin::new(&mut self.socket).start_send(Message::Text(body.into())));
                        sent.as_ref().is_some_and(Result::is_ok)
                    } else {
                        false
                    }
                });
                if let Some(sent) = sent {
                    self.resumption_current = false;
                    self.inputs_on_wire.push(receipt.clone());
                    sent.map_err(|_| protocol("google_live_connection_lost"))?;
                    io.run(self.socket.flush())
                        .await?
                        .map_err(|_| protocol("google_live_connection_lost"))?;
                    // Gemini has no per-item receipt. A guarded frame is delivered at flush;
                    // a later resumption snapshot independently establishes resumability.
                    self.inputs_on_wire.pop();
                    self.enqueue(RealtimeEvent::InputAcknowledged(receipt.clone()), None);
                    let _ = reply.send(Ok(Some(receipt)));
                } else {
                    let _ = reply.send(Ok(None));
                }
            }
            Command::Create(binding, limits, reply) => self.create(*binding, limits, reply).await?,
            Command::Result(call, output, current, supplement, reply) => {
                let result = self
                    .deliver(call, &output, &current, supplement, reply)
                    .await;
                result?;
            }
        }
        Ok(())
    }

    fn input_count(&self) -> usize {
        self.inputs_on_wire
            .len()
            .saturating_add(self.close.unresolved_inputs.len())
    }

    fn item(&mut self) -> InputReceipt {
        self.sequence += 1;
        InputReceipt::Item(format!("google_live_input:{}", self.sequence))
    }

    fn valid_jpeg(&self, mime: &str, bytes: &[u8]) -> bool {
        let caps = &self.model.profile.capabilities;
        caps.media_bytes == Support::Yes
            && caps
                .image_mime
                .as_ref()
                .is_none_or(|mimes| mimes.contains(mime))
            && mime == "image/jpeg"
            && bytes.starts_with(&[0xff, 0xd8])
            && bytes.ends_with(&[0xff, 0xd9])
    }

    fn stage(&mut self, input: RealtimeInput) -> Result<InputReceipt, SafeFailure> {
        let invalid = || projection_failure("google_live_invalid_input");
        let (receipt, value, history) = match input {
            RealtimeInput::Clear => {
                self.pending.clear();
                self.pending_bytes = 0;
                return Ok(InputReceipt::Clear);
            }
            RealtimeInput::Commit => return Ok(InputReceipt::Commit),
            RealtimeInput::Text(text)
                if !text.is_empty() && text.len() <= self.limits.event_bytes =>
            {
                (
                    self.item(),
                    json!({"realtimeInput": {"text": text}}),
                    Some(RealtimeHistoryTurn {
                        role: RealtimeHistoryRole::User,
                        text,
                    }),
                )
            }
            RealtimeInput::Audio(bytes)
                if !bytes.is_empty()
                    && bytes.len() % 2 == 0
                    && bytes.len() <= self.limits.event_bytes =>
            {
                let Some(RealtimeAudioFormat::Pcm16Mono { sample_rate_hz }) =
                    self.config.input_audio
                else {
                    return Err(invalid());
                };
                (
                    InputReceipt::Audio,
                    wire::audio(sample_rate_hz, &bytes),
                    None,
                )
            }
            RealtimeInput::Image { mime, bytes }
                if bytes.len() <= self.limits.event_bytes && self.valid_jpeg(&mime, &bytes) =>
            {
                (self.item(), wire::video(&bytes), None)
            }
            _ => return Err(invalid()),
        };
        let size = wire::encode(&value, self.limits.event_bytes)?.len();
        let total = self.pending_bytes.saturating_add(size);
        if total > self.limits.total_bytes
            || self
                .pending
                .len()
                .saturating_add(self.close.unresolved_inputs.len())
                >= MAX_USAGE_RECORDS
        {
            return Err(protocol("google_live_input_capacity"));
        }
        self.pending_bytes = total;
        self.pending.push((receipt.clone(), value, history));
        Ok(receipt)
    }

    async fn write_turn(&mut self, frame: String) -> Result<(), SafeFailure> {
        #[cfg(feature = "testing")]
        if let Some(left) = self.model.fail_turn_write.take() {
            if left == 0 {
                return Err(protocol("google_live_connection_lost"));
            }
            self.model.fail_turn_write = Some(left - 1);
        }
        write(&mut self.socket, frame).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "keep admission and first-write evidence in the same owner transition"
    )]
    async fn create(
        &mut self,
        binding: GenerationBinding,
        limits: GenerationLimits,
        reply: oneshot::Sender<Result<ModelCallId, EstablishError>>,
    ) -> Result<(), SafeFailure> {
        if self.active.is_some()
            || !valid_generation_binding(&binding, &self.model.profile.route)
            || self.responses.contains(&binding.response)
            || self.contributions.contains(&binding.contribution)
            || self.responses.len() == MAX_USAGE_RECORDS
            || self.input_count() >= MAX_USAGE_RECORDS
        {
            let _ = reply.send(Err(establishment(projection_failure(
                "google_live_generation_not_ready",
            ))));
            return Ok(());
        }
        let io = IoScope::new(self.limits, self.stop.clone());
        let proposal = GenerationAdmissionRequest {
            requested_model_id: binding.route.model_id.clone(),
            binding,
            limits,
            reason: NewGenerationReason::Realtime,
        };
        let mut guard = match io
            .run(admit_new(self.admission.as_ref(), proposal, &self.stop))
            .await
        {
            Ok(Ok(guard)) => guard,
            Ok(Err(error)) => {
                let failed = error.cleanup_failure.is_some();
                if failed {
                    self.close.cleanup_failure = error.cleanup_failure.as_deref().cloned();
                    self.close.unresolved_generation.clone_from(&error.evidence);
                }
                let _ = reply.send(Err(error));
                return if failed {
                    Err(protocol("google_live_budget_unconfirmed"))
                } else {
                    Ok(())
                };
            }
            Err(error) => {
                let _ = reply.send(Err(establishment(error)));
                return Ok(());
            }
        };
        let call = guard.evidence().call_id.clone();
        if reply.is_closed() || self.stop.is_cancelled() {
            return self.dispose(guard, BudgetDisposition::ReleaseUnused).await;
        }
        self.responses
            .insert(guard.evidence().binding.response.clone());
        self.contributions
            .insert(guard.evidence().binding.contribution.clone());
        let mut pending = std::mem::take(&mut self.pending);
        // Once the batch leaves staging no failed write may discard or replay its suffix.
        self.inputs_on_wire
            .extend(pending.iter().map(|(receipt, _, _)| receipt.clone()));
        self.pending_bytes = 0;
        let input = pending
            .iter_mut()
            .filter_map(|(_, _, history)| history.take())
            .collect();
        let start = !self.activity_open;
        let sent = io
            .run(async {
                guard.dispatch_possible();
                if start {
                    self.write_turn(r#"{"realtimeInput":{"activityStart":{}}}"#.into())
                        .await?;
                }
                for (_, frame, _) in pending {
                    self.write_turn(frame.to_string()).await?;
                }
                self.write_turn(r#"{"realtimeInput":{"activityEnd":{}}}"#.into())
                    .await
            })
            .await
            .and_then(std::convert::identity);
        self.activity_open = false;
        self.resumption_current = false;
        self.repair_handle = None;
        if let Err(failure) = sent {
            let mut error = establishment(correlate(failure.clone(), &call));
            let evidence = Box::new(guard.evidence().clone());
            self.close.unresolved_generation = Some(evidence.clone());
            error.evidence = Some(evidence);
            let disposition = guard.unresolved_disposition();
            let cleanup = self.dispose(guard, disposition).await;
            error.cleanup_failure = cleanup.clone().err().map(Box::new);
            let _ = reply.send(Err(error));
            cleanup?;
            return Err(failure);
        }
        self.active = Some(Active {
            guard,
            deadline: Instant::now() + self.limits.deadline,
            remaining: self.limits.total_bytes,
            delivered: Vec::new(),
            input,
            recorded_input: 0,
            text: String::new(),
            transcript: String::new(),
            input_transcript: String::new(),
            audio: false,
            thought: false,
            usage: UsageAccumulator::default(),
            raw_usage: GoogleUsage::default(),
            calls: BTreeMap::new(),
            seen_calls: BTreeSet::new(),
            suppress: Arc::new(AtomicBool::new(false)),
            interrupted: false,
            interrupt: None,
        });
        let _ = reply.send(Ok(call));
        Ok(())
    }

    async fn deliver(
        &mut self,
        call: LiveCall,
        output: &RealtimeToolResult,
        current: &(dyn Fn() -> bool + Send + Sync),
        supplement: SupplementGuard,
        reply: oneshot::Sender<ResultDelivery>,
    ) -> Result<(), SafeFailure> {
        let result_bytes = output
            .images
            .iter()
            .fold(output.output.len(), |total, image| {
                total.saturating_add(image.bytes.len())
            });
        if result_bytes > self.limits.event_bytes
            || self.close.unresolved_results.len() >= MAX_USAGE_RECORDS
        {
            let _ = reply.send(ResultDelivery::NotSent(protocol(
                "google_live_result_capacity",
            )));
            return Ok(());
        }
        let Some(active) = self.active.as_mut().filter(|active| !active.interrupted) else {
            let _ = reply.send(ResultDelivery::NotSent(protocol(
                "google_live_stale_tool_call",
            )));
            return Ok(());
        };
        let Some((known, name, _)) = active
            .calls
            .get(&call.provider_call_id)
            .filter(|(known, _, _)| known == &call)
        else {
            let _ = reply.send(ResultDelivery::NotSent(protocol(
                "google_live_stale_tool_call",
            )));
            return Ok(());
        };
        if active
            .delivered
            .len()
            .saturating_add(self.close.unresolved_results.len())
            >= MAX_USAGE_RECORDS
        {
            let _ = reply.send(ResultDelivery::NotSent(protocol(
                "google_live_result_capacity",
            )));
            return Ok(());
        }
        let id = known.provider_call_id.clone();
        let data = wire::result(&id, name, output, self.model.options.non_blocking_tools)
            .and_then(|value| wire::encode(&value, self.limits.event_bytes));
        let body = match data {
            Ok(body) => body,
            Err(error) => {
                let _ = reply.send(ResultDelivery::NotSent(error));
                return Ok(());
            }
        };
        let io = IoScope::new(self.limits, self.stop.clone());
        let ready = io
            .run(poll_fn(|cx| Pin::new(&mut self.socket).poll_ready(cx)))
            .await?
            .map_err(|_| protocol("google_live_connection_lost"));
        if let Err(error) = ready {
            let _ = reply.send(ResultDelivery::NotSent(error.clone()));
            return Err(error);
        }
        let mut body = Some(body);
        let mut sent = None;
        let mut first_write = || {
            if current()
                && !self.stop.is_cancelled()
                && !reply.is_closed()
                && let Some(body) = body.take()
            {
                sent = Some(Pin::new(&mut self.socket).start_send(Message::Text(body.into())));
            }
        };
        if output.images.is_empty() {
            first_write();
        } else {
            supplement(&mut first_write);
        }
        if let Some(sent) = sent {
            let evidence = ResultSend {
                call,
                item_id: id.clone(),
                supplement_item_id: None,
            };
            self.repair_handle = None;
            active.delivered.push(evidence.clone());
            active.calls.remove(&id);
            let _ = reply.send(ResultDelivery::Unconfirmed(evidence));
            sent.map_err(|_| protocol("google_live_connection_lost"))?;
            return io
                .run(self.socket.flush())
                .await?
                .map_err(|_| protocol("google_live_connection_lost"));
        }
        let _ = reply.send(ResultDelivery::NotSent(protocol(
            "google_live_result_no_longer_authorized",
        )));
        Ok(())
    }

    async fn interrupt(&mut self, request: Interrupt) -> Result<(), SafeFailure> {
        let Some(active) = self.active.as_mut().filter(|active| {
            active.guard.evidence().binding.response == request.response && !active.interrupted
        }) else {
            let _ = request
                .reply
                .send(Err(protocol("google_live_stale_response")));
            return Ok(());
        };
        if let Some(playback) = request.playback
            && (playback.item_id != active.part().item_id || playback.content_index != 0)
        {
            let _ = request
                .reply
                .send(Err(protocol("google_live_stale_playback")));
            return Ok(());
        }
        active.interrupted = true;
        active.suppress.store(true, Ordering::Release);
        active.interrupt = Some(request.reply);
        let io = IoScope::new(self.limits, self.stop.clone());
        io.run(write(
            &mut self.socket,
            r#"{"realtimeInput":{"activityStart":{}}}"#.into(),
        ))
        .await??;
        self.activity_open = true;
        Ok(())
    }

    fn observe_resumption(&mut self, frame: &Value) {
        if frame.get("toolCall").is_some() || frame.get("toolCallCancellation").is_some() {
            self.repair_handle = None;
        }
        let Some(update) = frame.get("sessionResumptionUpdate") else {
            return;
        };
        let handle = update["newHandle"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 4096)
            .filter(|_| update["resumable"].as_bool() == Some(true))
            .map(str::to_owned);
        if self.active.is_none() && !self.activity_open {
            if handle.is_some() {
                for receipt in std::mem::take(&mut self.inputs_on_wire) {
                    self.enqueue(RealtimeEvent::InputAcknowledged(receipt), None);
                }
            }
            self.resumption_current = handle.is_some();
            self.resumption = handle;
        } else if self
            .active
            .as_ref()
            .is_some_and(|active| !active.calls.is_empty())
        {
            // Only a positive snapshot sent after the call can cover it. An idle handle from
            // before the turn must never receive a synthetic tool result.
            self.repair_handle = handle;
        }
    }

    async fn receive(&mut self, frame: Value) -> Result<(), SafeFailure> {
        let invalid = || protocol("google_live_invalid_frame");
        if !frame.is_object()
            || frame.get("error").is_some()
            || frame.get("setupComplete").is_some()
        {
            return Err(invalid());
        }
        self.observe_resumption(&frame);
        let relevant = [
            "serverContent",
            "toolCall",
            "toolCallCancellation",
            "usageMetadata",
        ]
        .iter()
        .any(|key| frame.get(key).is_some());
        if !relevant {
            return Ok(());
        }
        let Some(active) = self.active.as_mut() else {
            return Err(protocol("google_live_unadmitted_response"));
        };
        active.remaining = active
            .remaining
            .checked_sub(frame.to_string().len())
            .ok_or_else(|| protocol("google_live_response_capacity"))?;
        let mut out = Vec::new();
        let part = active.part();
        if active.guard.evidence().dispatch != crate::DispatchEvidence::Dispatched {
            // Gemini has no response ID; the event uses the local turn correlation ID.
            active.guard.dispatched();
            out.push(RealtimeEvent::ResponseStarted {
                response: part.response.clone(),
                provider_response_id: part.item_id.clone(),
            });
        }
        let done = active.content(&frame["serverContent"], &part, &mut out)?;
        let cancelled_calls =
            active.tools(&frame, &part, &self.config.tools, self.session, &mut out)?;
        let report = if let Some(usage) = frame.get("usageMetadata") {
            Some(active.observe_usage(usage)?)
        } else {
            None
        };
        if done {
            active.complete_parts(&part, &mut out);
        } else if frame.get("toolCall").is_some() {
            active.ready_batch(&mut out);
        }
        let suppressed = active.suppress.clone();
        // The first function batch establishes the causal input before the Harness can
        // publish the call. Keep the text until turnComplete to deduplicate transcription.
        if active.recorded_input < active.input.len()
            && out
                .iter()
                .any(|event| matches!(event, RealtimeEvent::FunctionBatchReady { .. }))
        {
            active.recorded_input = active.input.len();
            for turn in active.input.clone() {
                self.record(turn);
            }
        }
        if out.len().saturating_add(self.events.len()) > MAX_USAGE_RECORDS {
            return Err(invalid());
        }
        for event in out {
            self.enqueue(event, Some(suppressed.clone()));
        }
        if !cancelled_calls.is_empty() {
            self.enqueue(
                RealtimeEvent::ToolCallsCancelled {
                    calls: cancelled_calls,
                },
                None,
            );
        }
        if let Some(report) = report {
            self.enqueue(
                RealtimeEvent::Usage {
                    response: part.response,
                    usage: Box::new(report),
                },
                None,
            );
        }
        if done {
            self.repair_handle = None;
            let active = self.active.take().expect("active frame owner");
            let end = if active.interrupted {
                ResponseEnd::Interrupted
            } else {
                ResponseEnd::Completed
            };
            self.finish(active, end, true).await?;
        }
        Ok(())
    }

    async fn finish(
        &mut self,
        mut active: Active,
        end: ResponseEnd,
        terminal: bool,
    ) -> Result<(), SafeFailure> {
        let calls = std::mem::take(&mut active.calls)
            .into_values()
            .map(|(call, _, token)| {
                token.cancel();
                call
            })
            .collect::<Vec<_>>();
        if !calls.is_empty() {
            self.enqueue(RealtimeEvent::ToolCallsCancelled { calls }, None);
        }
        if terminal {
            self.inputs_on_wire.clear();
        }
        self.close.unresolved_results.append(&mut active.delivered);
        if end == ResponseEnd::Completed {
            // Deltas can straddle function batches. Record the same final text as
            // InputTranscriptDone unless a matching manual input already represents it.
            if self.config.input_transcription
                && !active.input_transcript.is_empty()
                && !active
                    .input
                    .iter()
                    .any(|turn| turn.text == active.input_transcript)
            {
                active.input.push(RealtimeHistoryTurn {
                    role: RealtimeHistoryRole::User,
                    text: active.input_transcript,
                });
            }
            if !active.text.is_empty() || !active.transcript.is_empty() {
                let text = if active.text.is_empty() {
                    std::mem::take(&mut active.transcript)
                } else {
                    std::mem::take(&mut active.text)
                };
                active.input.push(RealtimeHistoryTurn {
                    role: RealtimeHistoryRole::Assistant,
                    text,
                });
            }
            for turn in active.input.into_iter().skip(active.recorded_input) {
                self.record(turn);
            }
        }
        let evidence = active.guard.evidence().clone();
        let RequestUsage { counts, issues } = active.usage.usage();
        let disposition = if terminal
            && !active.interrupted
            && counts.total_tokens().is_some()
            && issues.is_empty()
        {
            BudgetDisposition::Settle(evidence.clone())
        } else {
            active.guard.unresolved_disposition()
        };
        if matches!(&disposition, BudgetDisposition::Reconcile(_)) {
            self.close.unresolved_generation = Some(Box::new(evidence.clone()));
        }
        let budget = self.dispose(active.guard, disposition).await;
        if let Some(reply) = active.interrupt.take() {
            let _ = reply.send(if terminal {
                budget.clone()
            } else {
                Err(protocol("google_live_interruption_unconfirmed"))
            });
        }
        let outcome = Box::new(ResponseOutcome { end, evidence });
        self.close.response = Some(outcome.clone());
        self.enqueue(RealtimeEvent::ResponseDone(outcome), None);
        budget
    }

    fn record(&mut self, turn: RealtimeHistoryTurn) {
        if let Some(history) = &self.config.history_cursor {
            history.record(&turn);
        }
        self.history.push(turn);
        // Text-only fallback is best effort. Keep each seed frame inside the same wire ceiling.
        while !self.history.is_empty()
            && (self.history.len() > MAX_USAGE_RECORDS
                || wire::encode(&wire::seed(&self.history), self.limits.event_bytes).is_err())
        {
            self.history.remove(0);
        }
    }

    async fn dispose(
        &mut self,
        guard: AdmissionGuard,
        disposition: BudgetDisposition,
    ) -> Result<(), SafeFailure> {
        let evidence = guard.evidence().clone();
        let result = timeout(
            cleanup_timeout(self.limits),
            guard.finish(disposition, &CancellationToken::new()),
        )
        .await
        .map_err(|_| protocol("google_live_budget_disposition_timeout"))
        .and_then(std::convert::identity);
        if let Err(error) = &result {
            self.close.unresolved_generation = Some(Box::new(evidence));
            self.close.cleanup_failure = Some(error.clone());
        }
        result
    }
}
