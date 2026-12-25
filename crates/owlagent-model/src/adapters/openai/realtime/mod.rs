//! A scoped, manual duplex session. Each response has its own Host admission and budget.
//!
//! Poll events through the owning [`RealtimeSession`] and clone its [`RealtimeHandle`] for
//! commands. A local write is not provider acknowledgement. Keep the handle (or install a close
//! hook) to collect reconciliation evidence even if the event consumer is dropped.

mod owner;
mod wire;

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use bytes::Bytes;
use futures_core::Stream;
use futures_util::{SinkExt, StreamExt};
use owlagent_core::{
    ContributionKey, ModelAttemptId, ModelCallId, RequestUsage, ResponseId, RunId, SafeFailure,
    ThreadId,
};
use reqwest::{
    Client,
    header::{HeaderMap, HeaderValue},
};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use crate::{
    CancellationToken, EstablishError, GenerationAdmission, GenerationBinding, GenerationEvidence,
    GenerationLimits, ModelProfile, ModelRoute, Support, ToolKind, ToolSchemaSpec,
    interface::{cancelled, establishment},
    projection::projection_failure,
    stream::protocol,
};

#[cfg(feature = "oauth")]
pub(crate) use super::super::endpoint::set_live_model;
use super::{
    super::{
        AuthSource, EndpointPolicy, TransportLimits,
        endpoint::{BoundEndpoint, IoScope, scoped_client},
        http::{authorize_target, scoped_headers},
        ws::{Socket, upgrade_socket},
    },
    ModelAffinity,
};
use owner::{Command, Interrupt, MessageEvent};

const QUEUE: usize = 8;
const PCM: &str = "audio/pcm";
static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);

type CloseHook = dyn FnOnce(&RealtimeClose) + Send + 'static;

pub struct RealtimeConfig {
    pub thread: ThreadId,
    pub instructions: String,
    pub tools: Vec<ToolSchemaSpec>,
    pub output: OutputMode,
    close_hook: Option<Box<CloseHook>>,
}

impl RealtimeConfig {
    #[must_use]
    pub const fn new(thread: ThreadId) -> Self {
        Self {
            thread,
            instructions: String::new(),
            tools: Vec::new(),
            output: OutputMode::Text,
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
    /// PCM16 little-endian, mono, 24 kHz. Each chunk starts on a sample boundary.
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
    session: u64,
    response: ResponseId,
    item_id: String,
    provider_call_id: String,
    ordinal: u32,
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
    Unknown(ResultSend),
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
    ResponseDone(Box<ResponseOutcome>),
}

impl fmt::Debug for RealtimeEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (variant, len) = match self {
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
            Self::AudioDone(_) => return f.write_str("AudioDone"),
            Self::Usage { .. } => return f.write_str("Usage"),
            Self::ResponseDone(outcome) => {
                return f.debug_tuple("ResponseDone").field(&outcome.end).finish();
            }
        };
        f.debug_struct(variant).field("bytes", &len).finish()
    }
}

pub struct CodexLiveModel {
    profile: ModelProfile,
    endpoint: BoundEndpoint,
    client: Client,
    auth: Arc<dyn AuthSource>,
}

impl CodexLiveModel {
    #[must_use]
    pub const fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    #[must_use]
    pub const fn private_network_access(&self) -> owlagent_core::PrivateNetworkAccess {
        self.endpoint.private_network_access
    }

    /// Verify the actual fixed destination, including its port. A proxy needs a separate policy.
    pub fn permits_egress<'a>(&self, hosts: impl IntoIterator<Item = &'a str>) -> bool {
        !self.endpoint.via_proxy()
            && hosts.into_iter().any(|host| {
                super::super::endpoint::host_ceiling(host, self.endpoint.target.parsed_url())
            })
    }

    /// Bind a query-free WebSocket URL. The exact credential target includes one `model` query
    /// generated from the route's selected model ID before any auth callback runs.
    ///
    /// # Errors
    /// Rejects an invalid route/account, a profile without affirmative duplex support, or a
    /// destination outside the selected endpoint policy.
    pub fn bind(
        profile: ModelProfile,
        exact_ws_url: &str,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        if profile.capabilities.duplex != Support::Yes {
            return Err(projection_failure("unsupported_duplex_transport"));
        }
        let route = &profile.route;
        if !route.valid()
            || !matches!(route.origin.adapter.as_str(), "openai" | "codex")
            || route.origin.account.as_deref().is_none_or(str::is_empty)
            || route
                .origin
                .model
                .as_ref()
                .is_some_and(|model| model != &route.model_id)
            || profile.capabilities.output_limit == Some(0)
        {
            return Err(projection_failure("invalid_realtime_route"));
        }
        let endpoint = BoundEndpoint::bind_live(exact_ws_url, route, policy, limits)?;
        Ok(Self {
            profile,
            endpoint,
            client: scoped_client(policy, crate::Transport::WebSocket)?,
            auth,
        })
    }

    /// Establish the manual connection. A single background task owns the socket after readiness.
    ///
    /// # Errors
    /// Returns a scoped credential, configuration, deadline or handshake failure without a session.
    pub async fn connect(
        &self,
        config: RealtimeConfig,
        admission: Arc<dyn GenerationAdmission>,
        cancel: CancellationToken,
    ) -> Result<RealtimeSession, SafeFailure> {
        let caps = &self.profile.capabilities;
        if config.thread.as_str().is_empty()
            || config.tools.iter().any(|tool| match &tool.kind {
                ToolKind::Function | ToolKind::NonStrictFunction => {
                    caps.function_tools != Support::Yes
                        || tool.name.is_empty()
                        || !tool.schema.is_object()
                }
                ToolKind::Native { kind } => {
                    caps.native_tools != Support::Yes
                        || !supports(caps.native_tool_kinds.as_ref(), kind)
                }
                ToolKind::Proxy => true,
            })
        {
            return Err(projection_failure("invalid_realtime_configuration"));
        }
        let limits = self.endpoint.limits;
        let pcm = caps.media_bytes == Support::Yes && supports(caps.audio_mime.as_ref(), PCM);
        let update = wire::ClientEvent::SessionUpdate {
            session: wire::SessionUpdate::new(&config, pcm),
        }
        .encode(limits.event_bytes)?;
        let io = IoScope::new(limits, cancel.clone());
        let mut socket = self.upgrade(&config.thread, &cancel, &io).await?;
        write(&mut socket, update, &io).await?;
        let mut remaining = limits.total_bytes;
        loop {
            let text = io.run(read(&mut socket)).await??;
            charge(&mut remaining, text.len())?;
            let frame = decode(&text)?;
            match frame.kind {
                wire::EventKind::SessionUpdated => {
                    frame.assert_manual()?;
                    break;
                }
                wire::EventKind::Error => return Err(protocol("realtime_provider_error")),
                kind if kind.is_response() || kind == wire::EventKind::InputTranscription => {
                    return Err(protocol("realtime_unadmitted_response"));
                }
                _ => (),
            }
        }
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        Ok(owner::start(
            socket,
            self.profile.clone(),
            limits,
            config,
            admission,
            cancel.child_token(),
        ))
    }

    async fn upgrade(
        &self,
        thread: &ThreadId,
        cancel: &CancellationToken,
        io: &IoScope,
    ) -> Result<Socket, SafeFailure> {
        let auth = authorize_target(&self.endpoint, cancel, self.auth.as_ref(), io)
            .await
            .map_err(|e| *e.failure)?;
        let mut owned = HeaderMap::new();
        let affinity = HeaderValue::from_str(&ModelAffinity::from_thread(thread).to_string())
            .expect("UUID header");
        owned.insert("x-session-id", affinity);
        let headers = scoped_headers(&auth, owned.clone()).map_err(|e| *e.failure)?;
        let initial = upgrade_socket(
            &self.client,
            &self.endpoint,
            headers,
            io,
            #[cfg(feature = "oauth")]
            auth.recovery.as_ref().map(|_| true),
        )
        .await;
        #[cfg(feature = "oauth")]
        if initial
            .as_ref()
            .is_err_and(|error| error.disposition == crate::DispatchFailure::ReplayableNeverStarted)
            && let Some(ticket) = auth.recovery
        {
            ticket.note_rejection();
            let auth = io
                .run(ticket.recover(&self.endpoint.target, cancel.clone()))
                .await??;
            let headers = scoped_headers(&auth, owned).map_err(|e| *e.failure)?;
            let second =
                upgrade_socket(&self.client, &self.endpoint, headers, io, Some(false)).await;
            if second
                .as_ref()
                .is_err_and(|error| error.failure.code == "oauth_reauthenticate")
                && let Some(ticket) = auth.recovery
            {
                ticket.note_rejection();
            }
            return second.map_err(|error| *error.failure);
        }
        initial.map_err(|error| *error.failure)
    }
}

/// Unique owner of the event stream. Dropping it cancels the connection and hands off evidence.
pub struct RealtimeSession {
    handle: RealtimeHandle,
    events: mpsc::Receiver<MessageEvent>,
    dropped: CancellationToken,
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
    commands: mpsc::Sender<Command>,
    controls: mpsc::Sender<Interrupt>,
    closing: CancellationToken,
    terminal: watch::Receiver<Option<Arc<RealtimeClose>>>,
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
    /// A refusal before the output is `NotSent`. A refusal after the output is `Unknown`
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
    /// The guard must not block. Skipping `write` leaves a started result `Unknown`.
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

fn supports(set: Option<&std::collections::BTreeSet<String>>, value: &str) -> bool {
    set.is_some_and(|set| set.contains(value))
}

fn closed() -> SafeFailure {
    protocol("realtime_session_closed")
}

fn decode(text: &str) -> Result<wire::Frame<'_>, SafeFailure> {
    serde_json::from_str(text).map_err(|_| protocol("realtime_invalid_event"))
}

fn charge(remaining: &mut usize, bytes: usize) -> Result<(), SafeFailure> {
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or_else(|| protocol("realtime_byte_limit"))?;
    Ok(())
}

async fn read(socket: &mut Socket) -> Result<Utf8Bytes, SafeFailure> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => return Ok(text),
            Some(Ok(Message::Ping(_))) => socket
                .flush()
                .await
                .map_err(|_| protocol("realtime_read_failed"))?,
            Some(Ok(Message::Pong(_))) => (),
            Some(Ok(Message::Close(_))) | None => return Err(protocol("realtime_socket_eof")),
            _ => return Err(protocol("realtime_read_failed")),
        }
    }
}

async fn write(socket: &mut Socket, json: String, io: &IoScope) -> Result<(), SafeFailure> {
    io.run(socket.send(Message::Text(json.into())))
        .await?
        .map_err(|_| protocol("realtime_write_failed"))
}

fn suppress_flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

#[cfg(test)]
mod tests {
    use super::*;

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
