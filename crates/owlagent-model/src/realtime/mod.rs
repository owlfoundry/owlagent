//! Provider-neutral manual realtime sessions and their reconciliation evidence.

use crate::{
    CancellationToken, EstablishError, GenerationAdmission, GenerationBinding, GenerationEvidence,
    GenerationLimits, ModelFuture, ModelProfile, ModelRoute, ToolDefinition,
    interface::establishment, stream::protocol,
};
use bytes::Bytes;
use futures_core::Stream;
use owlagent_core::{
    ContributionKey, ModelAttemptId, ModelCallId, PrivateNetworkAccess, RequestUsage, ResponseId,
    RunId, SafeFailure, ThreadId,
};
use serde::Serialize;
use std::{
    collections::VecDeque,
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};

pub(crate) const QUEUE: usize = 8;
pub(crate) static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);

pub trait RealtimeModel: Send + Sync {
    fn profile(&self) -> &ModelProfile;
    fn private_network_access(&self) -> PrivateNetworkAccess;
    fn permits_egress(&self, hosts: &[&str]) -> bool;
    fn connect(
        &self,
        config: RealtimeConfig,
        admission: Arc<dyn GenerationAdmission>,
        cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<RealtimeSession, SafeFailure>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RealtimeAudioFormat {
    Pcm16Mono { sample_rate_hz: u32 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconnectPolicy {
    pub max_per_drop: u32,
    pub max_per_session: u32,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            max_per_drop: 3,
            max_per_session: 50,
        }
    }
}

impl ReconnectPolicy {
    pub(crate) fn next_delay(self, retry: u32, total: &mut u32) -> Option<Duration> {
        if retry >= self.max_per_drop || *total >= self.max_per_session {
            return None;
        }
        *total += 1;
        Some(Duration::from_millis(100 * (1 << retry.min(5))))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RealtimeTruncation {
    Auto,
    /// Percentage of context retained, in 1..=100.
    RetentionRatio(u8),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RealtimeHistoryRole {
    User,
    Assistant,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RealtimeHistoryTurn {
    pub role: RealtimeHistoryRole,
    pub text: String,
}

/// A conservative JSON wire window. Keep the latest turns and mark the shortened frontier.
pub(crate) fn bounded_seed(
    history: &[RealtimeHistoryTurn],
    total: usize,
    event: usize,
) -> Vec<RealtimeHistoryTurn> {
    const OMITTED: &str = "[Earlier Live history omitted] ";
    const ENVELOPE: usize = 192;
    let mut budget = total.saturating_sub(ENVELOPE);
    let mut turns = Vec::new();
    for turn in history.iter().rev() {
        let available = budget.min(event).saturating_sub(ENVELOPE);
        if available <= OMITTED.len() {
            break;
        }
        let cost = turn.text.chars().map(json_char_bytes).sum::<usize>();
        if cost <= available {
            budget -= cost + ENVELOPE;
            turns.push(turn.clone());
        } else if turns.is_empty() {
            let mut remaining = available - OMITTED.len();
            let mut offset = turn.text.len();
            for (index, ch) in turn.text.char_indices().rev() {
                let cost = json_char_bytes(ch);
                if cost > remaining {
                    break;
                }
                remaining -= cost;
                offset = index;
            }
            turns.push(RealtimeHistoryTurn {
                role: turn.role,
                text: format!("{OMITTED}{}", &turn.text[offset..]),
            });
            break;
        } else {
            break;
        }
    }
    if turns.len() < history.len()
        && let Some(first) = turns.last_mut()
        && !first.text.starts_with(OMITTED)
    {
        // Replace enough text to keep the same conservative wire bound.
        let mut consumed = 0;
        let mut end = 0;
        for (index, ch) in first.text.char_indices() {
            consumed += json_char_bytes(ch);
            end = index + ch.len_utf8();
            if consumed >= OMITTED.len() {
                break;
            }
        }
        if consumed >= OMITTED.len() || budget >= OMITTED.len() - consumed {
            first.text.replace_range(..end, OMITTED);
        }
    }
    turns.reverse();
    turns
}

fn json_char_bytes(ch: char) -> usize {
    match ch {
        '\u{0}'..='\u{1f}' => 6,
        '"' | '\\' => 2,
        _ => ch.len_utf8(),
    }
}

/// Opt-in cursor and compact seed shared with the one socket owner. The cursor counts
/// confirmed history turns, including assistant turns; the input drain carries user text only.
#[derive(Clone, Default)]
pub struct RealtimeHistory(Arc<Mutex<HistoryState>>);

#[derive(Default)]
struct HistoryState {
    position: u64,
    input: VecDeque<String>,
    input_bytes: usize,
    seed: Option<(u64, Vec<RealtimeHistoryTurn>)>,
}

impl RealtimeHistory {
    /// Drain confirmed inputs and capture the corresponding socket history position.
    ///
    /// # Panics
    /// Panics if the history lock is poisoned.
    #[must_use]
    pub fn take_input(&self) -> (u64, Vec<String>) {
        let mut state = self.0.lock().expect("realtime history");
        state.input_bytes = 0;
        (state.position, state.input.drain(..).collect())
    }

    /// Replaces the captured prefix used on the next reconnect without a provider handle.
    /// Subsequent confirmed socket turns remain a suffix of that seed.
    ///
    /// # Panics
    /// Panics if the history lock is poisoned.
    pub fn replace_prefix(&self, through: u64, seed: Vec<RealtimeHistoryTurn>) {
        let mut state = self.0.lock().expect("realtime history");
        if through <= state.position
            && state
                .seed
                .as_ref()
                .is_none_or(|(prior, _)| *prior <= through)
        {
            state.seed = Some((through, seed));
        }
    }

    pub(crate) fn record(&self, turn: &RealtimeHistoryTurn) {
        let mut state = self.0.lock().expect("realtime history");
        state.position = state
            .position
            .checked_add(1)
            .expect("realtime history position");
        if turn.role == RealtimeHistoryRole::User {
            state.input_bytes += turn.text.len();
            state.input.push_back(turn.text.clone());
            while state.input_bytes > 512 * 1024 || state.input.len() > 512 {
                if let Some(text) = state.input.pop_front() {
                    state.input_bytes -= text.len();
                }
            }
        }
    }

    pub(crate) fn seed(
        &self,
        confirmed: &[RealtimeHistoryTurn],
    ) -> Option<Vec<RealtimeHistoryTurn>> {
        let state = self.0.lock().expect("realtime history");
        let (through, prefix) = state.seed.as_ref()?;
        let suffix = usize::try_from(state.position - through)
            .unwrap_or(usize::MAX)
            .min(confirmed.len());
        Some(
            prefix
                .iter()
                .chain(&confirmed[confirmed.len() - suffix..])
                .cloned()
                .collect(),
        )
    }
}

/// Synchronous notification used to fence native desktop state at the transport boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RealtimeTransportReset {
    Disconnected,
    Reconnected { state_restored: bool },
}

pub(crate) type ImageGuard = Box<dyn FnOnce(&InputReceipt, &mut dyn FnMut() -> bool) + Send>;
pub(crate) type SupplementGuard = Box<dyn FnOnce(&mut dyn FnMut()) + Send>;

pub(crate) enum Command {
    GuardedImage(
        String,
        Bytes,
        ImageGuard,
        oneshot::Sender<Result<Option<InputReceipt>, SafeFailure>>,
    ),
    Send(
        RealtimeInput,
        oneshot::Sender<Result<InputReceipt, SafeFailure>>,
    ),
    Create(
        Box<GenerationBinding>,
        GenerationLimits,
        oneshot::Sender<Result<ModelCallId, EstablishError>>,
    ),
    Result(
        LiveCall,
        RealtimeToolResult,
        Box<dyn Fn() -> bool + Send + Sync>,
        SupplementGuard,
        oneshot::Sender<ResultDelivery>,
    ),
}

pub(crate) struct Interrupt {
    pub response: ResponseId,
    pub playback: Option<Playback>,
    pub reply: oneshot::Sender<Result<(), SafeFailure>>,
}

pub(crate) struct MessageEvent {
    pub event: RealtimeEvent,
    pub suppress: Option<Arc<AtomicBool>>,
}

pub(crate) type CloseHook = dyn FnOnce(&RealtimeClose) + Send + 'static;

pub struct RealtimeConfig {
    pub thread: ThreadId,
    pub instructions: String,
    pub tools: Vec<ToolDefinition>,
    /// Sampling temperature for Gemini Live (0 through 2).
    pub temperature: Option<serde_json::Number>,
    pub max_output_tokens: Option<u64>,
    pub output: OutputMode,
    pub input_audio: Option<RealtimeAudioFormat>,
    pub input_transcription: bool,
    pub output_transcription: bool,
    pub reconnect: ReconnectPolicy,
    pub truncation: RealtimeTruncation,
    pub history: Vec<RealtimeHistoryTurn>,
    pub history_cursor: Option<RealtimeHistory>,
    pub transport_reset: Option<Arc<dyn Fn(RealtimeTransportReset) + Send + Sync>>,
    pub(crate) close_hook: Option<Box<CloseHook>>,
}

impl RealtimeConfig {
    #[must_use]
    pub const fn new(thread: ThreadId) -> Self {
        Self {
            thread,
            instructions: String::new(),
            tools: Vec::new(),
            temperature: None,
            max_output_tokens: None,
            output: OutputMode::Text,
            input_audio: None,
            input_transcription: false,
            output_transcription: true,
            reconnect: ReconnectPolicy {
                max_per_drop: 3,
                max_per_session: 50,
            },
            truncation: RealtimeTruncation::RetentionRatio(80),
            history: Vec::new(),
            history_cursor: None,
            transport_reset: None,
            close_hook: None,
        }
    }

    /// Receives terminal evidence on explicit close, cancellation or drop. This Host hook must
    /// not block or perform I/O, like the generation permit's synchronous handoff hook.
    #[must_use]
    pub fn on_close(mut self, hook: impl FnOnce(&RealtimeClose) + Send + 'static) -> Self {
        self.close_hook = Some(Box::new(hook));
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OutputMode {
    Text,
    /// PCM16 little-endian, mono, 24 kHz, with a separate transcript stream.
    Audio,
}

/// Host-allocated identity for one response, without a primary Run attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RealtimeBinding {
    pub run: RunId,
    pub response: ResponseId,
    pub route: ModelRoute,
    pub contribution: ContributionKey,
}

impl From<RealtimeBinding> for GenerationBinding {
    fn from(binding: RealtimeBinding) -> Self {
        Self {
            attempt: ModelAttemptId::new(format!("realtime:{}", binding.response.as_str())),
            run: binding.run,
            response: binding.response,
            route: binding.route,
            contribution: binding.contribution,
        }
    }
}

pub enum RealtimeInput {
    Text(String),
    /// PCM16 little-endian mono at the session input rate. Each chunk starts on a sample boundary.
    Audio(Bytes),
    Image {
        mime: String,
        bytes: Bytes,
    },
    Commit,
    Clear,
}

impl fmt::Debug for RealtimeInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (variant, len) = match self {
            Self::Text(text) => ("Text", text.len()),
            Self::Audio(bytes) => ("Audio", bytes.len()),
            Self::Image { bytes, .. } => ("Image", bytes.len()),
            Self::Commit => return f.write_str("Commit"),
            Self::Clear => return f.write_str("Clear"),
        };
        f.debug_struct(variant).field("bytes", &len).finish()
    }
}

/// Identifies an input accepted for local delivery. Item, commit and clear acknowledgements
/// arrive separately as events. Audio append has no per-chunk provider acknowledgement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InputReceipt {
    Item(String),
    Audio,
    Commit,
    Clear,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Playback {
    pub item_id: String,
    pub content_index: u32,
    pub audio_end_ms: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutputPart {
    pub response: ResponseId,
    pub item_id: String,
    pub content_index: u32,
}

/// A function-call occurrence received on this connection. It is not authority to execute.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LiveCall {
    pub(crate) session: u64,
    pub(crate) response: ResponseId,
    pub(crate) item_id: String,
    pub(crate) provider_call_id: String,
    pub(crate) ordinal: u32,
}

impl LiveCall {
    #[must_use]
    pub const fn response(&self) -> &ResponseId {
        &self.response
    }
    #[must_use]
    pub fn item_id(&self) -> &str {
        &self.item_id
    }
    #[must_use]
    pub fn provider_call_id(&self) -> &str {
        &self.provider_call_id
    }
    #[must_use]
    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }
}

/// One image in a tool's structured reply, associated with its public geometry ID.
#[derive(Clone)]
pub struct RealtimeResultImage {
    pub id: String,
    pub mime: String,
    pub bytes: Bytes,
}

/// Function output plus adapter-owned visual context. Images are never normal user input.
pub struct RealtimeToolResult {
    pub output: String,
    pub images: Vec<RealtimeResultImage>,
}

impl From<String> for RealtimeToolResult {
    fn from(output: String) -> Self {
        Self {
            output,
            images: Vec::new(),
        }
    }
}

impl From<&str> for RealtimeToolResult {
    fn from(output: &str) -> Self {
        output.to_owned().into()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResultSend {
    pub call: LiveCall,
    pub item_id: String,
    pub supplement_item_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResultDelivery {
    NotSent(SafeFailure),
    Confirmed(ResultSend),
    Unconfirmed(ResultSend),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResponseEnd {
    Completed,
    Interrupted,
    Incomplete,
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResponseOutcome {
    pub end: ResponseEnd,
    pub evidence: GenerationEvidence,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RealtimeClose {
    pub failure: Option<SafeFailure>,
    pub cleanup_failure: Option<SafeFailure>,
    pub response: Option<Box<ResponseOutcome>>,
    pub unresolved_generation: Option<Box<GenerationEvidence>>,
    pub unresolved_results: Vec<ResultSend>,
    pub unresolved_inputs: Vec<InputReceipt>,
    pub unresolved_playback: Option<Playback>,
}

pub enum RealtimeEvent {
    InputTranscriptDelta {
        item_id: String,
        text: String,
    },
    InputTranscriptDone {
        item_id: String,
        text: String,
    },
    ToolCallsCancelled {
        calls: Vec<LiveCall>,
    },
    Reconnected {
        state_restored: bool,
    },
    InputAcknowledged(InputReceipt),
    ResponseStarted {
        response: ResponseId,
        provider_response_id: String,
    },
    TextDelta {
        part: OutputPart,
        text: String,
    },
    TextDone {
        part: OutputPart,
        text: String,
    },
    AudioDelta {
        part: OutputPart,
        audio: Bytes,
    },
    AudioDone(OutputPart),
    TranscriptDelta {
        part: OutputPart,
        text: String,
    },
    TranscriptDone {
        part: OutputPart,
        text: String,
    },
    FunctionArgumentsDelta {
        part: OutputPart,
        provider_call_id: String,
        delta: String,
    },
    FunctionArgumentsDone {
        part: OutputPart,
        provider_call_id: String,
        arguments: String,
    },
    FunctionCall {
        call: LiveCall,
        name: String,
        arguments: String,
    },
    Usage {
        response: ResponseId,
        usage: Box<RequestUsage>,
    },
    /// The preceding calls require replies inside this still-admitted turn.
    /// Only `ResponseDone` terminates the turn and settles its usage.
    FunctionBatchReady {
        evidence: Box<GenerationEvidence>,
        /// The adapter revokes each call immediately, even while the consumer is in a hook.
        calls: std::collections::BTreeMap<LiveCall, CancellationToken>,
    },
    ResponseDone(Box<ResponseOutcome>),
}

impl fmt::Debug for RealtimeEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (variant, len) = match self {
            Self::InputTranscriptDelta { text, .. } => ("InputTranscriptDelta", text.len()),
            Self::InputTranscriptDone { text, .. } => ("InputTranscriptDone", text.len()),
            Self::ToolCallsCancelled { calls } => ("ToolCallsCancelled", calls.len()),
            Self::Reconnected { state_restored } => {
                return f
                    .debug_struct("Reconnected")
                    .field("state_restored", state_restored)
                    .finish();
            }
            Self::TextDelta { text, .. } => ("TextDelta", text.len()),
            Self::TextDone { text, .. } => ("TextDone", text.len()),
            Self::AudioDelta { audio, .. } => ("AudioDelta", audio.len()),
            Self::TranscriptDelta { text, .. } => ("TranscriptDelta", text.len()),
            Self::TranscriptDone { text, .. } => ("TranscriptDone", text.len()),
            Self::FunctionArgumentsDelta { delta, .. } => ("FunctionArgumentsDelta", delta.len()),
            Self::FunctionArgumentsDone { arguments, .. } => {
                ("FunctionArgumentsDone", arguments.len())
            }
            Self::FunctionCall { arguments, .. } => ("FunctionCall", arguments.len()),
            Self::InputAcknowledged(_) => return f.write_str("InputAcknowledged"),
            Self::ResponseStarted { .. } => return f.write_str("ResponseStarted"),
            Self::FunctionBatchReady { .. } => return f.write_str("FunctionBatchReady"),
            Self::AudioDone(_) => return f.write_str("AudioDone"),
            Self::Usage { .. } => return f.write_str("Usage"),
            Self::ResponseDone(outcome) => {
                return f.debug_tuple("ResponseDone").field(&outcome.end).finish();
            }
        };
        f.debug_struct(variant).field("bytes", &len).finish()
    }
}

/// Unique owner of the event stream. Dropping it cancels the connection and hands off evidence.
pub struct RealtimeSession {
    pub(crate) handle: RealtimeHandle,
    pub(crate) events: mpsc::Receiver<MessageEvent>,
    pub(crate) dropped: CancellationToken,
}

impl RealtimeSession {
    #[must_use]
    pub fn handle(&self) -> RealtimeHandle {
        self.handle.clone()
    }

    /// Stop accepting work and wait for the bounded drain, settlement and socket teardown.
    pub async fn close(&self) -> Arc<RealtimeClose> {
        self.handle.close().await
    }
}

impl Stream for RealtimeSession {
    type Item = RealtimeEvent;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        loop {
            let Some(message) = std::task::ready!(self.events.poll_recv(cx)) else {
                return std::task::Poll::Ready(None);
            };
            if !message
                .suppress
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                return std::task::Poll::Ready(Some(message.event));
            }
        }
    }
}

impl Drop for RealtimeSession {
    fn drop(&mut self) {
        self.dropped.cancel();
    }
}

/// Concurrent command handle. It does not own the socket or prolong the event consumer's lifetime.
#[derive(Clone)]
pub struct RealtimeHandle {
    pub(crate) commands: mpsc::Sender<Command>,
    pub(crate) controls: mpsc::Sender<Interrupt>,
    pub(crate) closing: CancellationToken,
    pub(crate) terminal: watch::Receiver<Option<Arc<RealtimeClose>>>,
}

impl RealtimeHandle {
    /// # Errors
    /// Returns a preflight or transport failure. A successful receipt only establishes local write.
    pub async fn send(&self, input: RealtimeInput) -> Result<InputReceipt, SafeFailure> {
        self.command(|reply| Command::Send(input, reply))
            .await
            .ok_or_else(closed)?
    }

    /// Like [`Self::send`], but authorizes image delivery around the synchronous first write.
    /// The guard must not block. To deliver the image, call `write` exactly once before
    /// returning; a guard that does not call it leaves no input awaiting acknowledgment.
    ///
    /// # Errors
    /// Returns a preflight or transport failure. `Ok(None)` is a pre-write rejection.
    pub async fn send_guarded_image(
        &self,
        mime: String,
        bytes: Bytes,
        guard: impl FnOnce(&InputReceipt, &mut dyn FnMut() -> bool) + Send + 'static,
    ) -> Result<Option<InputReceipt>, SafeFailure> {
        self.command(|reply| Command::GuardedImage(mime, bytes, Box::new(guard), reply))
            .await
            .ok_or_else(closed)?
    }

    /// # Errors
    /// Refuses non-ready, exhausted, mismatched or unauthorized generations before dispatch.
    pub async fn create_response(
        &self,
        binding: RealtimeBinding,
        limits: GenerationLimits,
    ) -> Result<ModelCallId, EstablishError> {
        self.command(|reply| Command::Create(Box::new(binding.into()), limits, reply))
            .await
            .ok_or_else(|| establishment(closed()))?
    }

    /// Returns provider confirmation, pre-write rejection, or an unresolved send with its IDs.
    pub async fn send_result(&self, call: LiveCall, output: RealtimeToolResult) -> ResultDelivery {
        self.send_guarded_result(call, output, || true).await
    }

    /// Recheck delivery authority immediately before the first write of each result item.
    /// A refusal before the output is `NotSent`. A refusal after the output is `Unconfirmed`
    /// and ends the session without writing the remaining supplement or replaying the output.
    pub async fn send_guarded_result(
        &self,
        call: LiveCall,
        output: RealtimeToolResult,
        current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> ResultDelivery {
        self.send_guarded_result_parts(call, output, current, |write| write())
            .await
    }

    /// Recheck `current` before either result item. The `supplement` guard authorizes
    /// the visual item's synchronous first write by calling `write` before returning.
    /// The guard must not block. Skipping `write` leaves a started result `Unconfirmed`.
    pub async fn send_guarded_result_parts(
        &self,
        call: LiveCall,
        output: RealtimeToolResult,
        current: impl Fn() -> bool + Send + Sync + 'static,
        supplement: impl FnOnce(&mut dyn FnMut()) + Send + 'static,
    ) -> ResultDelivery {
        self.command(|reply| {
            Command::Result(call, output, Box::new(current), Box::new(supplement), reply)
        })
        .await
        .unwrap_or_else(|| ResultDelivery::NotSent(closed()))
    }

    /// Wait for the named response's drain and any required truncate acknowledgement.
    ///
    /// # Errors
    /// Rejects a stale response or an unknown playback part, or reports a failed drain.
    pub async fn interrupt(
        &self,
        response: ResponseId,
        playback: Option<Playback>,
    ) -> Result<(), SafeFailure> {
        if self.closing.is_cancelled() {
            return Err(closed());
        }
        let (reply, result) = oneshot::channel();
        self.controls
            .send(Interrupt {
                response,
                playback,
                reply,
            })
            .await
            .map_err(|_| closed())?;
        result.await.map_err(|_| closed())?
    }

    /// Stop accepting work and wait for the owner to close the socket and settle its obligations.
    pub async fn close(&self) -> Arc<RealtimeClose> {
        self.closing.cancel();
        self.closed().await
    }

    /// Observe loss of dispatch authority before the socket owner finishes settling obligations.
    #[must_use]
    pub fn is_closing(&self) -> bool {
        self.closing.is_cancelled()
    }

    /// Wait until the owner stops admitting new work, without closing it.
    pub async fn closing(&self) {
        self.closing.cancelled().await;
    }

    /// Wait for terminal evidence without asking the owner to close.
    pub async fn closed(&self) -> Arc<RealtimeClose> {
        let mut terminal = self.terminal.clone();
        while terminal.changed().await.is_ok() {}
        terminal.borrow().clone().unwrap_or_else(|| {
            Arc::new(RealtimeClose {
                failure: Some(closed()),
                ..Default::default()
            })
        })
    }

    async fn command<T>(&self, make: impl FnOnce(oneshot::Sender<T>) -> Command) -> Option<T> {
        if self.closing.is_cancelled() {
            return None;
        }
        let (reply, result) = oneshot::channel();
        self.commands.send(make(reply)).await.ok()?;
        result.await.ok()
    }
}

pub(crate) fn closed() -> SafeFailure {
    protocol("realtime_session_closed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_seed_preserves_recent_unicode_and_marks_older_history() {
        let history = [
            RealtimeHistoryTurn {
                role: RealtimeHistoryRole::User,
                text: "early".repeat(2_000),
            },
            RealtimeHistoryTurn {
                role: RealtimeHistoryRole::Assistant,
                text: format!("{} newest", "🦉\n\"".repeat(500)),
            },
        ];
        let seed = bounded_seed(&history, 512, 512);
        assert_eq!(seed.len(), 1);
        assert_eq!(seed[0].role, RealtimeHistoryRole::Assistant);
        assert!(seed[0].text.starts_with("[Earlier Live history omitted]"));
        assert!(seed[0].text.ends_with("newest"));
        assert!(serde_json::to_vec(&seed[0].text).unwrap().len() < 512);
    }

    #[test]
    fn realtime_debug_omits_payloads() {
        let marker = "private-marker";
        let part = OutputPart {
            response: ResponseId::new("response"),
            item_id: "item".into(),
            content_index: 1,
        };
        let input = RealtimeInput::Audio(Bytes::from_static(marker.as_bytes()));
        assert_eq!(format!("{input:?}"), "Audio { bytes: 14 }");
        for (event, variant) in [
            (
                RealtimeEvent::AudioDelta {
                    part: part.clone(),
                    audio: Bytes::from_static(marker.as_bytes()),
                },
                "AudioDelta",
            ),
            (
                RealtimeEvent::TranscriptDone {
                    part: part.clone(),
                    text: marker.into(),
                },
                "TranscriptDone",
            ),
            (
                RealtimeEvent::FunctionArgumentsDelta {
                    part: part.clone(),
                    provider_call_id: "call".into(),
                    delta: marker.into(),
                },
                "FunctionArgumentsDelta",
            ),
            (
                RealtimeEvent::FunctionArgumentsDone {
                    part,
                    provider_call_id: "call".into(),
                    arguments: marker.into(),
                },
                "FunctionArgumentsDone",
            ),
            (
                RealtimeEvent::FunctionCall {
                    call: LiveCall {
                        session: 1,
                        response: ResponseId::new("response"),
                        item_id: "item".into(),
                        provider_call_id: "call".into(),
                        ordinal: 0,
                    },
                    name: "tool".into(),
                    arguments: marker.into(),
                },
                "FunctionCall",
            ),
        ] {
            assert_eq!(format!("{event:?}"), format!("{variant} {{ bytes: 14 }}"));
        }
    }
}
