//! Gemini Live WebSocket adapter for Generative Language and Vertex AI.

mod owner;
mod wire;

use std::{sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use owlagent_core::{PrivateNetworkAccess, SafeFailure};
use reqwest::{Client, header::HeaderMap};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use crate::{
    CancellationToken, GenerationAdmission, ModelFuture, ModelProfile, Strictness, Support,
    ToolDefinition, Transport,
    projection::projection_failure,
    realtime::{
        OutputMode, RealtimeAudioFormat, RealtimeConfig, RealtimeModel, RealtimeSession,
        RealtimeTruncation,
    },
    stream::protocol,
};

use super::{
    super::{
        AuthSource, EndpointPolicy, TransportLimits,
        endpoint::{BoundEndpoint, IoScope, host_ceiling, scoped_client},
        http::{authorize_target, scoped_headers},
        ws::{Socket, upgrade_socket},
    },
    GLA_DIALECT, GoogleDeployment, VERTEX_DIALECT, segment,
};

#[derive(Clone, Debug, Default)]
pub struct GoogleRealtimeOptions {
    /// Enables proactivity on a manually admitted audio turn; GLA uses v1alpha.
    pub proactive_audio: bool,
    /// Model-specific thinking budget. Omit to use the provider default.
    pub thinking_budget: Option<u32>,
    /// Use `NON_BLOCKING` declarations and `INTERRUPT` result scheduling.
    pub non_blocking_tools: bool,
}

#[derive(Clone)]
pub struct GoogleRealtime {
    profile: ModelProfile,
    endpoint: Arc<BoundEndpoint>,
    client: Client,
    auth: Arc<dyn AuthSource>,
    model: String,
    credential: &'static str,
    options: GoogleRealtimeOptions,
    #[cfg(feature = "testing")]
    fail_turn_write: Option<usize>,
}

impl GoogleRealtime {
    /// Bind a model and credentials to one exact Live WebSocket destination.
    /// A WebSocket base override changes the host, not the provider method or model resource.
    ///
    /// # Errors
    /// Rejects an unsupported profile, invalid deployment, or denied endpoint.
    pub fn bind(
        profile: ModelProfile,
        deployment: GoogleDeployment,
        base_url: Option<&str>,
        options: GoogleRealtimeOptions,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        let invalid = || projection_failure("invalid_google_live_binding");
        let route = &profile.route;
        let id = &route.model_id;
        if !segment(id)
            || !route.valid()
            || route.origin.adapter != "google"
            || route.origin.account.as_deref().is_none_or(str::is_empty)
            || route.origin.model.as_ref().is_some_and(|model| model != id)
            || profile.capabilities.duplex != Support::Yes
        {
            return Err(invalid());
        }
        let (base, method, model, dialect, credential) = match deployment {
            GoogleDeployment::GenerativeLanguage => {
                let version = if options.proactive_audio {
                    "v1alpha"
                } else {
                    "v1beta"
                };
                (
                    "wss://generativelanguage.googleapis.com".to_owned(),
                    format!(
                        "/ws/google.ai.generativelanguage.{version}.GenerativeService.BidiGenerateContent"
                    ),
                    format!("models/{id}"),
                    GLA_DIALECT,
                    "x-goog-api-key",
                )
            }
            GoogleDeployment::Vertex { project, location } => {
                if !segment(&project)
                    || location.is_empty()
                    || !location
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                {
                    return Err(invalid());
                }
                let base = if location == "global" {
                    "wss://aiplatform.googleapis.com".to_owned()
                } else {
                    format!("wss://{location}-aiplatform.googleapis.com")
                };
                (
                    base,
                    "/ws/google.cloud.aiplatform.v1beta1.LlmBidiService/BidiGenerateContent"
                        .to_owned(),
                    format!(
                        "projects/{project}/locations/{location}/publishers/google/models/{id}"
                    ),
                    VERTEX_DIALECT,
                    "authorization",
                )
            }
        };
        if route.dialect != dialect || route.origin.api_family != dialect {
            return Err(invalid());
        }
        let exact = format!(
            "{}{method}",
            base_url.unwrap_or(&base).trim_end_matches('/')
        );
        let endpoint =
            BoundEndpoint::bind(&exact, &route.origin, Transport::WebSocket, policy, limits)?;
        Ok(Self {
            profile,
            endpoint: Arc::new(endpoint),
            client: scoped_client(policy, Transport::WebSocket)?,
            auth,
            model,
            credential,
            options,
            #[cfg(feature = "testing")]
            fail_turn_write: None,
        })
    }

    /// Fail one zero-based manual-turn write on each test connection owner.
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn fail_turn_write(mut self, index: usize) -> Self {
        self.fail_turn_write = Some(index);
        self
    }

    /// Establish a manually driven Live connection and seed text without generating a response.
    ///
    /// # Errors
    /// Rejects invalid session configuration, denied credentials, or a failed setup exchange.
    pub async fn connect(
        &self,
        mut config: RealtimeConfig,
        admission: Arc<dyn GenerationAdmission>,
        cancel: CancellationToken,
    ) -> Result<RealtimeSession, SafeFailure> {
        let caps = &self.profile.capabilities;
        if let Some(limit) = caps.output_limit {
            config.max_output_tokens = Some(config.max_output_tokens.unwrap_or(limit).min(limit));
        }
        let mut names = std::collections::BTreeSet::new();
        if config.thread.as_str().is_empty()
            || config
                .temperature
                .as_ref()
                .is_some_and(|v| v.as_f64().is_none_or(|t| !(0.0..=2.0).contains(&t)))
            || config
                .max_output_tokens
                .is_some_and(|v| !(1..=i32::MAX as u64).contains(&v))
            || (self.options.proactive_audio && config.output != OutputMode::Audio)
            || config.input_audio.is_some_and(
                |RealtimeAudioFormat::Pcm16Mono { sample_rate_hz }| {
                    !matches!(sample_rate_hz, 16_000 | 24_000)
                        || caps.media_bytes != Support::Yes
                        || caps
                            .audio_mime
                            .as_ref()
                            .is_some_and(|mimes| !mimes.contains("audio/pcm"))
                },
            )
            || matches!(config.truncation, RealtimeTruncation::RetentionRatio(ratio) if !(1..=100).contains(&ratio))
            || config.tools.iter().any(|tool| match tool {
                ToolDefinition::Function {
                    name,
                    input_schema,
                    strict,
                    defer_loading,
                    ..
                } => {
                    caps.function_tools != Support::Yes
                        || name.is_empty()
                        || !names.insert(name)
                        || !input_schema.is_object()
                        || *strict == Strictness::Required
                        || *defer_loading
                }
                ToolDefinition::Native { .. } => true,
            })
        {
            return Err(projection_failure("invalid_google_live_configuration"));
        }
        let setup = wire::setup(&self.model, &self.options, &config, caps.context_limit)?;
        let limits = self.endpoint.limits;
        let socket = self.open(&setup, &config.history, None, &cancel).await?;
        Ok(owner::start(
            self.clone(),
            socket,
            setup,
            config,
            admission,
            cancel.child_token(),
            limits,
        ))
    }

    async fn open(
        &self,
        setup: &Value,
        history: &[crate::realtime::RealtimeHistoryTurn],
        handle: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<Socket, SafeFailure> {
        let limits = self.endpoint.limits;
        let io = IoScope::new(limits, cancel.clone());
        let auth = authorize_target(&self.endpoint, cancel, self.auth.as_ref(), &io)
            .await
            .map_err(|error| *error.failure)?;
        let headers = scoped_headers(&auth, HeaderMap::new()).map_err(|error| *error.failure)?;
        if Some(auth.account()) != self.profile.route.origin.account.as_deref()
            || !headers.contains_key(self.credential)
            || headers.contains_key("x-api-key")
            || (self.credential == "authorization"
                && (headers["authorization"].len() <= 7
                    || !headers["authorization"].as_bytes().starts_with(b"Bearer ")))
            || (self.credential == "x-goog-api-key" && headers.contains_key("authorization"))
        {
            return Err(projection_failure("invalid_google_live_credentials"));
        }
        let mut socket = upgrade_socket(
            &self.client,
            &self.endpoint,
            headers,
            &io,
            #[cfg(feature = "oauth")]
            None,
        )
        .await
        .map_err(|error| *error.failure)?;
        let mut setup = setup.clone();
        if let Some(handle) = handle {
            setup["setup"]["sessionResumption"]["handle"] = handle.into();
        }
        let setup = wire::encode(&setup, limits.event_bytes)?;
        io.run(write(&mut socket, setup)).await??;
        let frame = io.run(read(&mut socket)).await??;
        if frame
            .get("setupComplete")
            .and_then(Value::as_object)
            .is_none()
            || frame.get("serverContent").is_some()
            || frame.get("toolCall").is_some()
        {
            return Err(protocol("google_live_setup_rejected"));
        }
        if handle.is_none() && !history.is_empty() {
            let history = crate::realtime::bounded_seed(
                history,
                limits.event_bytes.min(limits.total_bytes),
                limits.event_bytes,
            );
            if !history.is_empty() {
                let seed = wire::encode(&wire::seed(&history), limits.event_bytes)?;
                io.run(write(&mut socket, seed)).await??;
            }
        }
        Ok(socket)
    }
}

impl RealtimeModel for GoogleRealtime {
    fn profile(&self) -> &ModelProfile {
        &self.profile
    }
    fn private_network_access(&self) -> PrivateNetworkAccess {
        self.endpoint
            .effective_private_network_access(self.auth.as_ref())
    }
    fn permits_egress(&self, hosts: &[&str]) -> bool {
        !self.endpoint.via_proxy()
            && self.auth.is_network_free()
            && hosts
                .iter()
                .any(|host| host_ceiling(host, self.endpoint.target.parsed_url()))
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

async fn read(socket: &mut Socket) -> Result<Value, SafeFailure> {
    loop {
        let value = match socket.next().await {
            Some(Ok(Message::Text(body))) => serde_json::from_str(body.as_str()),
            Some(Ok(Message::Binary(body))) => serde_json::from_slice(&body),
            Some(Ok(Message::Ping(_))) => {
                socket.flush().await.map_err(|_| protocol("google_live_connection_lost"))?;
                continue;
            }
            Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(_)) | Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed | tokio_tungstenite::tungstenite::Error::Io(_) | tokio_tungstenite::tungstenite::Error::Protocol(tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake))) | None => {
                return Err(protocol("google_live_connection_lost"));
            }
            Some(Ok(Message::Frame(_)) | Err(_)) => return Err(protocol("google_live_invalid_frame")),
        }
        .map_err(|_| protocol("google_live_invalid_frame"))?;
        return Ok(value);
    }
}

async fn write(socket: &mut Socket, payload: String) -> Result<(), SafeFailure> {
    socket
        .send(Message::Text(payload.into()))
        .await
        .map_err(|_| protocol("google_live_connection_lost"))
}

fn cleanup_timeout(limits: TransportLimits) -> Duration {
    limits.deadline.min(Duration::from_secs(5))
}
