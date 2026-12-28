//! `OpenAI` Realtime WebSocket adapter.

mod owner;
mod wire;

use futures_util::{SinkExt, StreamExt};
use owlagent_core::{SafeFailure, ThreadId};
use reqwest::{
    Client,
    header::{HeaderMap, HeaderValue},
};
use std::sync::{Arc, atomic::AtomicBool};
use tokio_tungstenite::tungstenite::{Message, Utf8Bytes};

use crate::{
    CancellationToken, GenerationAdmission, ModelFuture, ModelProfile, Support, ToolDefinition,
    interface::cancelled,
    projection::projection_failure,
    realtime::{
        RealtimeAudioFormat, RealtimeConfig, RealtimeHistoryRole, RealtimeHistoryTurn,
        RealtimeModel, RealtimeSession, RealtimeTruncation,
    },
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
const PCM: &str = "audio/pcm";

#[derive(Clone)]
pub struct OpenAiRealtime {
    profile: ModelProfile,
    endpoint: Arc<BoundEndpoint>,
    client: Client,
    auth: Arc<dyn AuthSource>,
    #[cfg(feature = "testing")]
    fail_create_write: bool,
}

impl OpenAiRealtime {
    #[must_use]
    pub const fn profile(&self) -> &ModelProfile {
        &self.profile
    }

    #[must_use]
    pub fn private_network_access(&self) -> owlagent_core::PrivateNetworkAccess {
        self.endpoint
            .effective_private_network_access(self.auth.as_ref())
    }

    /// Verify the actual fixed destination, including its port. A proxy needs a separate policy.
    pub fn permits_egress<'a>(&self, hosts: impl IntoIterator<Item = &'a str>) -> bool {
        self.auth.is_network_free()
            && !self.endpoint.via_proxy()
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
            endpoint: Arc::new(endpoint),
            client: scoped_client(policy, crate::Transport::WebSocket)?,
            auth,
            #[cfg(feature = "testing")]
            fail_create_write: false,
        })
    }

    /// Fail the first response.create write on each test connection owner.
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn fail_create_write(mut self) -> Self {
        self.fail_create_write = true;
        self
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
            || config.temperature.is_some()
            || config
                .max_output_tokens
                .is_some_and(|tokens| !(1..=4096).contains(&tokens))
            || config.input_audio.is_some_and(|format| {
                format
                    != RealtimeAudioFormat::Pcm16Mono {
                        sample_rate_hz: 24_000,
                    }
            })
            || matches!(config.truncation, RealtimeTruncation::RetentionRatio(ratio) if !(1..=100).contains(&ratio))
            || config.tools.iter().any(|tool| match tool {
                ToolDefinition::Function {
                    name,
                    input_schema,
                    defer_loading,
                    strict,
                    ..
                } => {
                    caps.function_tools != Support::Yes
                        || name.is_empty()
                        || !input_schema.is_object()
                        || *defer_loading
                        || *strict == crate::Strictness::Required
                }
                ToolDefinition::Native { kind, .. } => {
                    caps.native_tools != Support::Yes
                        || !supports(caps.native_tool_kinds.as_ref(), kind)
                }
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
        let socket = self
            .open_socket(
                &config.thread,
                &update,
                &config.history,
                config.input_transcription,
                &cancel,
            )
            .await?;
        Ok(owner::start(
            socket,
            self.clone(),
            update,
            limits,
            config,
            admission,
            cancel.child_token(),
        ))
    }

    async fn open_socket(
        &self,
        thread: &ThreadId,
        update: &str,
        history: &[RealtimeHistoryTurn],
        input_transcription: bool,
        cancel: &CancellationToken,
    ) -> Result<Socket, SafeFailure> {
        let limits = self.endpoint.limits;
        let io = IoScope::new(limits, cancel.clone());
        let mut socket = self.upgrade(thread, cancel, &io).await?;
        write(&mut socket, update.to_owned(), &io).await?;
        let mut remaining = limits.total_bytes;
        loop {
            let text = io.run(read(&mut socket)).await??;
            charge(&mut remaining, text.len())?;
            let frame = decode(&text)?;
            match frame.kind {
                wire::EventKind::SessionUpdated => {
                    frame.assert_manual(input_transcription)?;
                    break;
                }
                wire::EventKind::Error => return Err(protocol("realtime_provider_error")),
                kind if kind.is_response()
                    || matches!(
                        kind,
                        wire::EventKind::InputTranscription
                            | wire::EventKind::InputTranscriptDelta
                            | wire::EventKind::InputTranscriptDone
                    ) =>
                {
                    return Err(protocol("realtime_unadmitted_response"));
                }
                _ => (),
            }
        }
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        // A seed is restored only after this new socket acknowledges every immutable text item.
        let seed = crate::realtime::bounded_seed(history, remaining / 2, limits.event_bytes);
        for (index, turn) in seed.iter().enumerate() {
            let id = format!("seed_{index}");
            let (role, content) = match turn.role {
                RealtimeHistoryRole::User => {
                    ("user", wire::InputContent::InputText { text: &turn.text })
                }
                RealtimeHistoryRole::Assistant => (
                    "assistant",
                    wire::InputContent::OutputText { text: &turn.text },
                ),
            };
            let item = wire::ClientEvent::Item {
                item: wire::ClientItem::Message {
                    id: &id,
                    role,
                    content: [content],
                },
            }
            .encode(limits.event_bytes)?;
            charge(&mut remaining, item.len())?;
            write(&mut socket, item, &io).await?;
            loop {
                let text = io.run(read(&mut socket)).await??;
                charge(&mut remaining, text.len())?;
                let frame = decode(&text)?;
                match frame.kind {
                    wire::EventKind::ItemAdded | wire::EventKind::ItemDone
                        if frame.item.as_ref().and_then(|item| item.id.as_deref()) == Some(&id) =>
                    {
                        break;
                    }
                    wire::EventKind::Error => return Err(protocol("realtime_seed_rejected")),
                    kind if kind.is_response() => {
                        return Err(protocol("realtime_unadmitted_response"));
                    }
                    _ => (),
                }
            }
        }
        Ok(socket)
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
        if initial.as_ref().is_err_and(|error| {
            error.disposition == crate::DispatchDisposition::ReplayableNeverStarted
        }) && let Some(ticket) = auth.recovery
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

impl RealtimeModel for OpenAiRealtime {
    fn profile(&self) -> &ModelProfile {
        self.profile()
    }
    fn private_network_access(&self) -> owlagent_core::PrivateNetworkAccess {
        self.private_network_access()
    }
    fn permits_egress(&self, hosts: &[&str]) -> bool {
        self.permits_egress(hosts.iter().copied())
    }
    fn connect(
        &self,
        config: RealtimeConfig,
        admission: Arc<dyn GenerationAdmission>,
        cancel: CancellationToken,
    ) -> ModelFuture<'_, Result<RealtimeSession, SafeFailure>> {
        Box::pin(self.connect(config, admission, cancel))
    }
}

fn supports(set: Option<&std::collections::BTreeSet<String>>, value: &str) -> bool {
    set.is_some_and(|set| set.contains(value))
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
            Some(Ok(Message::Close(_)) | Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed | tokio_tungstenite::tungstenite::Error::Protocol(tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake))) | None => return Err(protocol("realtime_socket_eof")),
            Some(Err(tokio_tungstenite::tungstenite::Error::Io(_))) => return Err(protocol("realtime_read_failed")),
            _ => return Err(protocol("realtime_invalid_frame")),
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
