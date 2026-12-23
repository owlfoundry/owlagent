//! `OpenAI` Responses and Chat Completions streaming.

mod chat;
mod events;
mod lower;
#[cfg(feature = "realtime")]
pub mod realtime;
mod rejection;
mod replay;
mod responses;
#[cfg(feature = "oauth")]
mod unauthorized;

use std::{collections::BTreeSet, fmt, sync::Arc};

use owlagent_core::{SafeFailure, ThreadId};
use reqwest::{
    Client, StatusCode,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    CancellationToken, DispatchError, DispatchFailure, DispatchObservation, DispatchRequest,
    DispatchStream, EstablishError, FinishReason, GenerationAdmission, LocatorTarget, Model,
    ModelFuture, ModelProfile, ModelStream, ModelStreamRequest, PreparedModelRequest,
    ProviderEvent, Rejection, Support, Transport,
    interface::establish_trusted,
    projection::{is_protected_header, projection_digest, projection_failure},
    stream::protocol,
};

use super::{
    AuthSource, EndpointPolicy, TransportLimits,
    endpoint::{BoundEndpoint, IoScope, scoped_client},
    http::{after_send, before_send, execute_create, headers, is_sse, read_error, sse_request},
    sse::SseReader,
    ws::{SocketKey, WsLane, WsLease},
};

#[cfg(not(feature = "oauth"))]
use super::http::authorize_headers;

pub use lower::RetainedPrefix;
use lower::{InputSource, ResponsesRequest};
use replay::{ReplayAttempt, establish_once};
#[cfg(feature = "oauth")]
use unauthorized::Unauthorized;

const REASONING_REPLAY_ARTIFACT: &str = "openai_responses_reasoning_item";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ModelAffinity(Uuid);

impl ModelAffinity {
    #[must_use]
    pub fn from_thread(thread: &ThreadId) -> Self {
        Self(Uuid::new_v5(
            &uuid::uuid!("abaa2d61-05a5-4e7b-b89c-44e34066e70a"),
            thread.as_str().as_bytes(),
        ))
    }
}

impl fmt::Display for ModelAffinity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ResponsesTransport {
    #[default]
    Http,
    PreferWsAllowHttp,
}

#[derive(Clone, Default)]
pub struct ResponsesOptions {
    pub websocket_url: Option<String>,
    pub transport: ResponsesTransport,
    pub prompt_cache_key: bool,
    /// Host-bound header. Explicit permitted request cache keys still take precedence in the body.
    pub affinity_header: Option<HeaderName>,
    pub retained_prefix: Option<RetainedPrefix>,
    /// Designate encrypted reasoning for disclosure. The default stores private replay bytes.
    pub public_encrypted_reasoning: Option<String>,
}

pub struct OpenAiResponses {
    common: Connection,
    websocket: Option<(BoundEndpoint, Client)>,
    lane: Arc<WsLane>,
    options: ResponsesOptions,
}

struct Connection {
    profile: ModelProfile,
    client: Client,
    http: BoundEndpoint,
    auth: Arc<dyn AuthSource>,
}

impl Connection {
    fn new(
        profile: ModelProfile,
        http_url: &str,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        if !profile.route.valid() {
            return Err(projection_failure("invalid_model_route"));
        }
        let http = BoundEndpoint::bind(
            http_url,
            &profile.route.origin,
            Transport::Http,
            policy,
            limits,
        )?;
        Ok(Self {
            profile,
            client: scoped_client(policy, Transport::Http)?,
            http,
            auth,
        })
    }

    async fn sse(
        &self,
        dispatch: &DispatchRequest,
        body: &Value,
        lowered: Option<&ResponsesRequest>,
        owned: &HeaderMap,
        attempt: &mut ReplayAttempt,
    ) -> Result<Wire, DispatchError> {
        #[cfg(feature = "oauth")]
        let auth = attempt
            .authorize(&self.http, dispatch, self.auth.as_ref())
            .await?;
        let io = &attempt.io;
        #[cfg(not(feature = "oauth"))]
        let auth = authorize_headers(&self.http, dispatch, self.auth.as_ref(), io).await?;
        let headers = headers(&dispatch.prepared, &auth, owned)?;
        let body = serde_json::to_vec(body)
            .map_err(|_| before_send(projection_failure("provider_request_invalid")))?;
        let request = sse_request(&self.client, &self.http, headers, body)?;
        let conversation = lowered.and_then(|lowered| lowered.conversation.as_ref());
        let response = execute_create(&self.client, dispatch, request, io, || {
            conversation.map_or(Ok(()), lower::ConversationDispatch::claim)
        })
        .await?;
        #[cfg(feature = "oauth")]
        attempt.note_authorization(&auth);
        let status = response.status();
        if status.is_redirection() {
            return Err(after_send(protocol("provider_redirect_denied")));
        }
        if status == StatusCode::UNAUTHORIZED {
            #[cfg(feature = "oauth")]
            if let Some(ticket) = auth.recovery {
                return Unauthorized::read(
                    response,
                    self.http.limits.error_bytes,
                    attempt,
                    conversation.is_none(),
                    ticket,
                    &auth.headers,
                )
                .await
                .map(Wire::Unauthorized);
            }
            return Err(rejection::error(Some(status), None, None));
        }
        if status != StatusCode::OK {
            let gateway = matches!(
                status,
                StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
            );
            let streaming = is_sse(&response);
            let data = read_error(response, self.http.limits.error_bytes, io)
                .await
                .map_err(after_send)?;
            let mut body = serde_json::from_slice::<Value>(&data).ok();
            let rejection =
                if !streaming && rejection::http_availability(status, body.as_ref(), &data) {
                    Some(Rejection::Availability)
                } else {
                    body.as_ref()
                        .and_then(|body| rejection::classify(Some(status), body, lowered))
                };
            if matches!(rejection, Some(Rejection::InputCount { .. }))
                && let Some(conversation) = conversation
            {
                conversation.allow_exact_trim();
            }
            if rejection.is_none()
                && let Some(body) = body.as_mut().and_then(Value::as_object_mut)
                && ["usage", "response", "output"]
                    .into_iter()
                    .any(|key| body.get(key).is_some_and(|value| !value.is_null()))
            {
                body.insert("type".into(), Value::String("error".into()));
                return Ok(Wire::Single {
                    frame: Some(Frame::Json(Value::Object(std::mem::take(body)))),
                    gateway,
                });
            }
            if gateway {
                return Err(after_send(protocol("openai_gateway_uncertain")));
            }
            let code = body
                .as_ref()
                .and_then(|body| body["error"]["code"].as_str());
            return Err(rejection::error(Some(status), code, rejection));
        }
        if !is_sse(&response) {
            return Err(after_send(protocol("provider_sse_content_type")));
        }
        Ok(Wire::Sse(Box::new(SseReader::new(
            response,
            io.clone(),
            self.http.limits,
        ))))
    }
}

impl OpenAiResponses {
    /// Bind one exact API endpoint, an optional WebSocket transport, and Host-scoped credentials.
    ///
    /// # Errors
    /// Rejects incompatible locations, routing policy or transport configuration.
    pub fn bind(
        profile: ModelProfile,
        http_url: &str,
        mut options: ResponsesOptions,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        if options
            .affinity_header
            .as_ref()
            .is_some_and(|name| is_protected_header(name.as_str()))
            || options
                .public_encrypted_reasoning
                .as_ref()
                .is_some_and(String::is_empty)
        {
            return Err(projection_failure("invalid_responses_options"));
        }
        let common = Connection::new(profile, http_url, policy, limits, auth)?;
        let websocket = options
            .websocket_url
            .take()
            .as_deref()
            .map(|url| {
                Ok::<_, SafeFailure>((
                    BoundEndpoint::bind(
                        url,
                        &common.profile.route.origin,
                        Transport::WebSocket,
                        policy,
                        limits,
                    )?,
                    scoped_client(policy, Transport::WebSocket)?,
                ))
            })
            .transpose()?;
        if options.transport == ResponsesTransport::PreferWsAllowHttp
            && (common.profile.capabilities.http != Support::Yes
                || common.profile.capabilities.websocket != Support::Yes
                || websocket
                    .as_ref()
                    .is_none_or(|(ws, _)| ws.target.url != common.http.target.url))
        {
            return Err(projection_failure("invalid_transport_fallback_binding"));
        }
        Ok(Self {
            common,
            websocket,
            lane: Arc::default(),
            options,
        })
    }

    /// Bind Host-confirmed retention through the accepted response at the exclusive cut.
    /// The Host supplies positive evidence of retention in the selected provider session.
    ///
    /// # Errors
    /// Rejects a foreign route, unsupported transport or a cut without the named accepted response.
    pub fn confirm_retained_prefix(
        &self,
        prepared: &PreparedModelRequest,
        response_id: &str,
        through: usize,
    ) -> Result<RetainedPrefix, SafeFailure> {
        if prepared.profile().route != self.profile().route {
            return Err(projection_failure("provider_prefix_unavailable"));
        }
        RetainedPrefix::confirm(
            prepared,
            lower::PrefixLocator::Predecessor(response_id.to_owned()),
            through,
            self.destination(self.transport(prepared))?,
        )
    }

    /// Bind a Host-confirmed prefix for the exact explicit locator in `prepared`.
    /// Conversation confirmations are shared by clones and claimed at the first create.
    /// A cut of zero attests that the remote seed contains no input or output items.
    /// A nonempty conversation cut attests the canonical items and instruction input items
    /// already stored remotely. A nonempty predecessor cut must end in that accepted response.
    ///
    /// # Errors
    /// Rejects missing locators, foreign routes and invalid prefix cuts.
    pub fn confirm_explicit_prefix(
        &self,
        prepared: &PreparedModelRequest,
        through: usize,
    ) -> Result<RetainedPrefix, SafeFailure> {
        if prepared.profile().route != self.profile().route {
            return Err(projection_failure("provider_prefix_unavailable"));
        }
        let locator = lower::PrefixLocator::explicit(prepared)
            .ok_or_else(|| projection_failure("provider_prefix_unavailable"))?;
        RetainedPrefix::confirm(
            prepared,
            locator,
            through,
            self.destination(self.transport(prepared))?,
        )
    }

    fn destination(&self, transport: Transport) -> Result<[u8; 32], SafeFailure> {
        let target = match transport {
            Transport::Http => &self.common.http.target,
            Transport::WebSocket => {
                &self
                    .websocket
                    .as_ref()
                    .ok_or_else(|| projection_failure("unsupported_transport"))?
                    .0
                    .target
            }
            Transport::InMemory => return Err(projection_failure("unsupported_transport")),
        };
        projection_digest(
            b"owlagent:openai-destination:v1\0",
            &(target.url.as_str(), &target.origin),
        )
    }

    fn transport(&self, prepared: &PreparedModelRequest) -> Transport {
        prepared
            .settings()
            .transport
            .unwrap_or(match self.options.transport {
                ResponsesTransport::Http => Transport::Http,
                ResponsesTransport::PreferWsAllowHttp => Transport::WebSocket,
            })
    }

    fn lower(
        &self,
        prepared: &PreparedModelRequest,
        transport: Transport,
    ) -> Result<ResponsesRequest, SafeFailure> {
        lower::responses(
            prepared,
            &self.options,
            transport,
            self.destination(transport)?,
        )
    }

    async fn establish_on(
        &self,
        request: ModelStreamRequest,
        admission: &dyn GenerationAdmission,
        cancel: CancellationToken,
        transport: Transport,
        permit_switch: bool,
        mut attempt: ReplayAttempt,
    ) -> Result<ModelStream, EstablishError> {
        establish_trusted(
            self.profile(),
            request,
            admission,
            cancel,
            transport,
            |dispatch| async move {
                no_continuation(&dispatch)?;
                let lowered = self
                    .lower(&dispatch.prepared, transport)
                    .map_err(before_send)?;
                let mut owned = HeaderMap::new();
                if let Some(name) = &self.options.affinity_header {
                    let affinity =
                        ModelAffinity::from_thread(&dispatch.prepared.history().scope.thread_id)
                            .to_string();
                    owned.insert(
                        name.clone(),
                        HeaderValue::from_str(&affinity).map_err(|_| {
                            before_send(projection_failure("invalid_affinity_header"))
                        })?,
                    );
                }
                let decoder = Decoder::Responses(ResponsesDecoder::new(
                    dispatch.prepared.output(),
                    self.options.public_encrypted_reasoning.clone(),
                    dispatch.binding.response.clone(),
                ));
                let wire = match transport {
                    Transport::Http => {
                        self.common
                            .sse(
                                &dispatch,
                                &lowered.body,
                                Some(&lowered),
                                &owned,
                                &mut attempt,
                            )
                            .await?
                    }
                    Transport::WebSocket => self
                        .ws(&dispatch, &lowered, &owned, &mut attempt)
                        .await
                        .map_err(|mut error| {
                            if !permit_switch
                                && error.disposition == DispatchFailure::ReplayableUnavailable
                            {
                                error.disposition =
                                    DispatchFailure::Rejected(Rejection::Availability);
                            }
                            error
                        })?,
                    Transport::InMemory => {
                        return Err(before_send(projection_failure("unsupported_transport")));
                    }
                };
                open(
                    wire,
                    decoder,
                    transport,
                    Some(&lowered),
                    #[cfg(feature = "oauth")]
                    &attempt,
                )
                .await
            },
        )
        .await
    }

    async fn ws(
        &self,
        dispatch: &DispatchRequest,
        lowered: &ResponsesRequest,
        owned: &HeaderMap,
        attempt: &mut ReplayAttempt,
    ) -> Result<Wire, DispatchError> {
        let (endpoint, client) = self
            .websocket
            .as_ref()
            .ok_or_else(|| before_send(projection_failure("unsupported_transport")))?;
        #[cfg(feature = "oauth")]
        let auth = attempt
            .authorize(endpoint, dispatch, self.common.auth.as_ref())
            .await?;
        let io = &attempt.io;
        #[cfg(not(feature = "oauth"))]
        let auth = authorize_headers(endpoint, dispatch, self.common.auth.as_ref(), io).await?;
        let headers = headers(&dispatch.prepared, &auth, owned)?;
        let session = lower::websocket_session(&dispatch.prepared).map_err(before_send)?;
        #[cfg(feature = "oauth")]
        attempt.note_authorization(&auth);
        let key = SocketKey {
            credential_scope: auth.scope,
            credential_revision: auth.revision,
            session,
        };
        let mut socket = self.lane.checkout(key, dispatch.cancel.clone())?;
        let body = serde_json::to_string(&lowered.body)
            .map_err(|_| before_send(projection_failure("provider_request_invalid")))?;
        let connected = socket
            .connect(
                client,
                endpoint,
                headers,
                io,
                #[cfg(feature = "oauth")]
                auth.recovery.as_ref().map(|_| attempt.can_recover()),
            )
            .await;
        #[cfg(feature = "oauth")]
        if let Err(error) = &connected
            && error.failure.code == "oauth_reauthenticate"
            && let Some(ticket) = auth.recovery
        {
            ticket.note_rejection();
            if error.disposition == DispatchFailure::ReplayableNeverStarted {
                attempt.record(ticket);
            }
        }
        connected?;
        socket
            .send(dispatch, body, io, || {
                lowered
                    .conversation
                    .as_ref()
                    .map_or(Ok(()), lower::ConversationDispatch::claim)
            })
            .await?;
        Ok(Wire::WebSocket {
            socket: Box::new(socket),
            io: io.clone(),
            remaining: endpoint.limits.total_bytes,
        })
    }
}

impl Model for OpenAiResponses {
    fn profile(&self) -> &ModelProfile {
        &self.common.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(async move {
            let transport = self.transport(&request.prepared);
            let io = IoScope::new(self.common.http.limits, cancel.clone());
            let can_switch = self.options.transport == ResponsesTransport::PreferWsAllowHttp
                && request.prepared.settings().transport.is_none()
                && request.prepared.profile().capabilities.http == Support::Yes;
            establish_once(
                request,
                cancel.clone(),
                transport,
                can_switch,
                io,
                |request, transport, permit_switch, attempt| {
                    self.establish_on(
                        request,
                        admission,
                        cancel.clone(),
                        transport,
                        permit_switch,
                        attempt,
                    )
                },
            )
            .await
        })
    }

    fn repair_projection(
        &self,
        original: &PreparedModelRequest,
        rejection: Rejection,
    ) -> Option<PreparedModelRequest> {
        let transport = self.transport(original);
        let before = self.lower(original, transport).ok()?;
        let next = match rejection {
            Rejection::InputCount { max } => self.trim(original, &before, max, transport)?,
            Rejection::InvalidLocator {
                target: LocatorTarget::Predecessor,
            } if original.settings().predecessor.is_none() && !before.automatic_prefix => {
                return None;
            }
            _ => original.exact_repair(rejection)?,
        };
        let after = self.lower(&next, transport).ok()?;
        (before.body != after.body).then_some(next)
    }
}

impl OpenAiResponses {
    fn trim(
        &self,
        original: &PreparedModelRequest,
        before: &ResponsesRequest,
        max: Option<usize>,
        transport: Transport,
    ) -> Option<PreparedModelRequest> {
        let emitted: Vec<_> = before
            .sources
            .iter()
            .filter_map(|source| match source {
                InputSource::Overlay(index) => Some(*index),
                _ => None,
            })
            .collect();
        let mut eligible: Vec<_> = emitted
            .iter()
            .copied()
            .rev()
            .filter_map(|index| {
                original
                    .overlays()
                    .get(&index)
                    .filter(|overlay| overlay.stale && overlay.replaceable)
                    .map(|overlay| (index, overlay.priority))
            })
            .collect();
        eligible.sort_by_key(|&(_, priority)| priority);
        let emitted_set: BTreeSet<_> = emitted.iter().copied().collect();
        let order = emitted
            .iter()
            .copied()
            .chain((0..original.instructions().len()).filter(|index| !emitted_set.contains(index)));
        let mut removed = BTreeSet::new();
        for (index, _) in eligible {
            removed.insert(index);
            if let Some(max) = max {
                let projection = original.without_overlays(order.clone(), &removed);
                let after = self.lower(&projection, transport).ok()?;
                if after.sources.len() <= max && after.sources.len() < before.sources.len() {
                    return Some(projection);
                }
            }
        }
        if max.is_some() || removed.is_empty() {
            return None;
        }
        let projection = original.without_overlays(order.clone(), &removed);
        let after = self.lower(&projection, transport).ok()?;
        (after.sources.len() < before.sources.len()).then_some(projection)
    }
}

#[derive(Clone)]
pub struct ChatCompletionsOptions {
    pub include_usage: bool,
    /// Name of a compatibility delta property containing private reasoning text.
    pub private_reasoning_field: Option<String>,
}

impl Default for ChatCompletionsOptions {
    fn default() -> Self {
        Self {
            include_usage: true,
            private_reasoning_field: None,
        }
    }
}

pub struct OpenAiChatCompletions {
    common: Connection,
    options: ChatCompletionsOptions,
}

impl OpenAiChatCompletions {
    /// # Errors
    /// Rejects an invalid HTTP endpoint, policy, or conflicting compatibility setting.
    pub fn bind(
        profile: ModelProfile,
        url: &str,
        options: ChatCompletionsOptions,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        if profile.capabilities.http != Support::Yes
            || options
                .private_reasoning_field
                .as_deref()
                .is_some_and(|field| {
                    matches!(
                        field,
                        "" | "content" | "refusal" | "role" | "tool_calls" | "function_call"
                    )
                })
        {
            return Err(projection_failure("invalid_chat_options"));
        }
        Ok(Self {
            common: Connection::new(profile, url, policy, limits, auth)?,
            options,
        })
    }
}

impl Model for OpenAiChatCompletions {
    fn profile(&self) -> &ModelProfile {
        &self.common.profile
    }

    fn stream<'a>(
        &'a self,
        request: ModelStreamRequest,
        admission: &'a dyn GenerationAdmission,
        cancel: CancellationToken,
    ) -> ModelFuture<'a, Result<ModelStream, EstablishError>> {
        Box::pin(async move {
            let io = IoScope::new(self.common.http.limits, cancel.clone());
            establish_once(
                request,
                cancel.clone(),
                Transport::Http,
                false,
                io,
                |request, transport, _, mut attempt| {
                    establish_trusted(
                        self.profile(),
                        request,
                        admission,
                        cancel.clone(),
                        transport,
                        move |dispatch| async move {
                            no_continuation(&dispatch)?;
                            let body = lower::chat(&dispatch.prepared, self.options.include_usage)
                                .map_err(before_send)?;
                            let decoder = Decoder::Chat(ChatDecoder::new(
                                dispatch.prepared.output(),
                                self.options.private_reasoning_field.clone(),
                            ));
                            let wire = self
                                .common
                                .sse(&dispatch, &body, None, &HeaderMap::new(), &mut attempt)
                                .await?;
                            open(
                                wire,
                                decoder,
                                transport,
                                None,
                                #[cfg(feature = "oauth")]
                                &attempt,
                            )
                            .await
                        },
                    )
                },
            )
            .await
        })
    }
}

fn no_continuation(dispatch: &DispatchRequest) -> Result<(), DispatchError> {
    if dispatch.continuation.is_some() {
        Err(before_send(projection_failure(
            "openai_continuation_unsupported",
        )))
    } else {
        Ok(())
    }
}

use chat::ChatDecoder;
use responses::ResponsesDecoder;

enum Wire {
    #[cfg(feature = "oauth")]
    Unauthorized(Box<Unauthorized>),
    Single {
        frame: Option<Frame>,
        gateway: bool,
    },
    Sse(Box<SseReader>),
    WebSocket {
        socket: Box<WsLease>,
        io: IoScope,
        remaining: usize,
    },
}

enum Frame {
    Json(Value),
    ChatDone,
}

impl Wire {
    async fn next(&mut self) -> Result<Option<Frame>, SafeFailure> {
        let (event, text) = match self {
            Self::Single { frame, .. } => return Ok(frame.take()),
            #[cfg(feature = "oauth")]
            Self::Unauthorized(_) => unreachable!("401 handled before opening a stream"),
            Self::Sse(reader) => {
                let Some(frame) = reader.next_frame().await? else {
                    return Ok(None);
                };
                (frame.event, frame.data)
            }
            Self::WebSocket {
                socket,
                io,
                remaining,
            } => {
                let Some(data) = socket.next_text(io).await? else {
                    return Ok(None);
                };
                *remaining = remaining
                    .checked_sub(data.len())
                    .ok_or_else(|| protocol("provider_response_limit"))?;
                (None, data)
            }
        };
        if text == "[DONE]" {
            return Ok(Some(Frame::ChatDone));
        }
        let mut value: Value =
            serde_json::from_str(&text).map_err(|_| protocol("provider_invalid_json"))?;
        if let Some(event) = event.filter(|event| !matches!(event.as_str(), "" | "message")) {
            if let Some(kind) = value["type"].as_str() {
                if kind != event {
                    return Err(protocol("provider_conflicting_sse_event"));
                }
            } else if let Some(object) = value.as_object_mut() {
                object.insert("type".into(), Value::String(event));
            }
        }
        Ok(Some(Frame::Json(value)))
    }
}

enum Decoder {
    Responses(ResponsesDecoder),
    Chat(ChatDecoder),
}

impl Decoder {
    fn decode(&mut self, frame: Frame, events: &mut events::Events) {
        let result = match (self, frame) {
            (Self::Responses(decoder), Frame::Json(value)) => {
                let result = decoder.step(&value, events);
                let observed = decoder.take_native_evidence();
                if !observed.is_empty() {
                    if let Some(ProviderEvent::Metadata { native_effects, .. }) = events.front_mut()
                    {
                        *native_effects = observed;
                    } else {
                        events.push_front(ProviderEvent::Metadata {
                            update: crate::Metadata::default(),
                            usage: None,
                            native_effects: observed,
                        });
                    }
                }
                result
            }
            (Self::Chat(decoder), Frame::Json(value)) => decoder.step(&value, events),
            (Self::Chat(decoder), Frame::ChatDone) => decoder.done(events),
            (Self::Responses(_), Frame::ChatDone) => Err(protocol("openai_unexpected_done_marker")),
        };
        if let Err(error) = result {
            events.push_back(ProviderEvent::Interrupted(error));
        }
    }
}

struct StreamState {
    wire: Wire,
    decoder: Decoder,
    events: events::Events,
}

async fn open(
    mut wire: Wire,
    mut decoder: Decoder,
    transport: Transport,
    lowered: Option<&ResponsesRequest>,
    #[cfg(feature = "oauth")] attempt: &ReplayAttempt,
) -> Result<DispatchStream, DispatchError> {
    #[cfg(feature = "oauth")]
    if let Wire::Unauthorized(rejection) = wire {
        return Err(rejection.into_error(&mut decoder, attempt));
    }
    let first = wire
        .next()
        .await
        .map_err(after_send)?
        .ok_or_else(|| after_send(protocol("missing_terminal_frame")))?;
    if let Wire::WebSocket { socket, .. } = &wire
        && let Some(previous) = socket.previous_response()
    {
        let current = match &first {
            Frame::Json(value)
                if matches!(
                    value["type"].as_str(),
                    Some("response.created" | "response.in_progress")
                ) =>
            {
                value["response"]["id"].as_str()
            }
            _ => None,
        };
        if current.is_none_or(|id| id.is_empty() || id == previous) {
            return Err(after_send(protocol("openai_websocket_stale_lane")));
        }
    }
    let gateway = matches!(wire, Wire::Single { gateway: true, .. });
    if !gateway
        && let Frame::Json(value) = &first
        && leading_rejection(value)
        && let Some(rejection) = rejection::classify(None, value, lowered)
    {
        return Err(rejection::error(None, None, Some(rejection)));
    }
    let mut events = events::Events::new();
    decoder.decode(first, &mut events);
    let initial = observation(&events);
    if gateway {
        let mut error = after_send(protocol("openai_gateway_uncertain"));
        if let Some(observed) = initial {
            error.disposition = DispatchFailure::UncertainObserved(Box::new(observed));
        }
        return Err(error);
    }
    let on_complete = match &wire {
        Wire::WebSocket { socket, .. } => {
            Some(Box::new(socket.completion_ack()) as Box<dyn FnOnce() + Send>)
        }
        Wire::Sse(_) | Wire::Single { .. } => None,
        #[cfg(feature = "oauth")]
        Wire::Unauthorized(_) => unreachable!("401 handled before opening a stream"),
    };
    let source = futures_util::stream::unfold(
        StreamState {
            wire,
            decoder,
            events,
        },
        |mut state| async move {
            loop {
                if let Some(event) = state.events.pop_front() {
                    if let (
                        ProviderEvent::Finished {
                            reason: FinishReason::Stop | FinishReason::ToolRequest,
                            ..
                        },
                        Wire::WebSocket { socket, .. },
                        Decoder::Responses(decoder),
                    ) = (&event, &mut state.wire, &state.decoder)
                        && let Some(id) = decoder.response_id()
                    {
                        socket.completed(id);
                    }
                    return Some((event, state));
                }
                match state.wire.next().await {
                    Ok(Some(frame)) => state.decoder.decode(frame, &mut state.events),
                    Ok(None) => return None,
                    Err(failure) => return Some((ProviderEvent::Interrupted(failure), state)),
                }
            }
        },
    );
    let mut opened = DispatchStream::new(source, transport);
    if let Some(observed) = initial {
        opened.initial_metadata = observed.metadata;
        opened.initial_usage = observed.usage;
        opened.initial_native_effects = observed.native_effects;
    }
    opened.on_complete = on_complete;
    Ok(opened)
}

fn observation(events: &events::Events) -> Option<DispatchObservation> {
    match events.front() {
        Some(ProviderEvent::Metadata {
            update,
            usage,
            native_effects,
        }) => Some(DispatchObservation {
            metadata: update.clone(),
            usage: usage.as_deref().cloned(),
            native_effects: native_effects.clone(),
        }),
        _ => None,
    }
}

fn leading_rejection(value: &Value) -> bool {
    (value["type"] == "error" || (value["type"].is_null() && value["error"].is_object()))
        && [
            "id", "model", "usage", "response", "item", "output", "choices",
        ]
        .into_iter()
        .all(|field| value[field].is_null())
}
