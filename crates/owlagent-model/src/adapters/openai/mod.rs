//! `OpenAI` Responses and Chat Completions streaming.

mod chat;
mod events;
mod lower;
#[cfg(feature = "realtime")]
pub mod realtime;
mod rejection;
mod responses;
#[cfg(feature = "oauth")]
pub(super) mod subscription;

use std::{collections::BTreeSet, fmt, sync::Arc};

use owlagent_core::{SafeFailure, ThreadId};
use reqwest::{
    Client, StatusCode,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchObservation, DispatchRequest,
    DispatchStream, EstablishError, FinishReason, GenerationAdmission, LocatorTarget, Model,
    ModelFuture, ModelProfile, ModelStream, ModelStreamRequest, PreparedModelRequest,
    PrimaryFailureCause, ProviderEvent, Rejection, Support, Transport,
    interface::establish_trusted,
    projection::{is_protected_header, official_https_host, projection_digest, projection_failure},
    stream::protocol,
};

use super::{
    AuthSource, EndpointPolicy, TransportLimits,
    endpoint::{AuthorizedTarget, BoundEndpoint, IoScope, scoped_client},
    http::{
        ReadFailure, SseConnection, SseOperation, SseResponse, account_refusal_envelope,
        after_send, before_send, extract_http_cause, headers, stream_error_cause,
    },
    replay::{ReplayAttempt, establish_once},
    sse::SseReader,
    ws::{SocketKey, WsLane, WsLease},
};

#[cfg(feature = "oauth")]
use super::unauthorized::Unauthorized;
pub use lower::RetainedPrefix;
use lower::{InputSource, ResponsesRequest};

const REASONING_REPLAY_ARTIFACT: &str = "openai_responses_reasoning_item";

fn is_direct_target(target: &AuthorizedTarget, family: &str, path: &str) -> bool {
    let url = target.parsed_url();
    target.origin.adapter == "openai"
        && target.origin.api_family == family
        && official_https_host(url, "api.openai.com")
        && url.path() == path
}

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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PromptCacheKeyPolicy {
    #[default]
    Auto,
    Disabled,
}

#[derive(Clone, Default)]
pub struct ResponsesOptions {
    pub websocket_url: Option<String>,
    pub transport: ResponsesTransport,
    pub prompt_cache_key: PromptCacheKeyPolicy,
    /// Opt in to provider-stored background responses and HTTP stream retrieval.
    pub background: bool,
    /// Host-bound header. Explicit permitted request cache keys still take precedence in the body.
    pub affinity_header: Option<String>,
    pub retained_prefix: Option<RetainedPrefix>,
    /// Designate encrypted reasoning for disclosure. The default stores private replay bytes.
    pub public_encrypted_reasoning: Option<String>,
}

pub struct OpenAiResponses {
    common: Connection,
    websocket: Option<(BoundEndpoint, Client)>,
    lane: Arc<WsLane>,
    affinity_header: Option<HeaderName>,
    options: ResponsesOptions,
}

struct Connection {
    profile: ModelProfile,
    http: SseConnection,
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
            http: SseConnection::new(http, auth, policy)?,
        })
    }

    async fn sse(
        &self,
        dispatch: &DispatchRequest,
        operation: SseOperation<'_>,
        lowered: Option<&ResponsesRequest>,
        owned: &HeaderMap,
        attempt: &mut ReplayAttempt,
    ) -> Result<Wire, DispatchError> {
        let conversation = lowered.and_then(|lowered| lowered.conversation.as_ref());
        let response = match self
            .http
            .send(
                dispatch,
                operation,
                owned,
                attempt,
                |_| Ok(()),
                conversation.map(|conversation| || conversation.claim()),
            )
            .await?
        {
            SseResponse::Stream(reader) => return Ok(Wire::Sse(reader)),
            SseResponse::Rejected(response) => response,
            #[cfg(feature = "oauth")]
            SseResponse::Unauthorized(error) => return Ok(Wire::Unauthorized(error)),
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED {
            return Err(rejection::error(Some(status), None, None));
        }
        let gateway = matches!(
            status,
            StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
        );
        let streaming = response.is_sse();
        let (mut body, (rejection, cause, account_refused)) = response
            .read(attempt, |body, bytes| {
                let cause = extract_http_cause(status, body);
                let rejection = if !streaming
                    && !cause.kind.is_permanent()
                    && rejection::http_availability(status, body, bytes)
                {
                    Some(Rejection::Availability)
                } else {
                    body.and_then(|body| rejection::classify(Some(status), body, lowered))
                };
                (
                    rejection,
                    cause,
                    !streaming
                        && account_refusal_envelope(
                            &self.profile.route.origin.api_family,
                            cause,
                            body,
                            bytes,
                        ),
                )
            })
            .await?;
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
                cause,
            });
        }
        let code = body
            .as_ref()
            .and_then(|body| body["error"]["code"].as_str());
        if gateway {
            return Err(after_send(protocol("openai_gateway_uncertain")).with_cause(cause));
        }
        let mut error = rejection::error(Some(status), code, rejection).with_cause(cause);
        if account_refused {
            error.disposition = DispatchDisposition::NeverStarted;
        }
        Err(error)
    }
}

impl OpenAiResponses {
    #[cfg(feature = "oauth")]
    pub(crate) fn subscription(mut self, codex: bool) -> Self {
        self.common.http.plan = Some(if codex {
            subscription::Plan::Codex(std::sync::Mutex::default())
        } else {
            subscription::Plan::ChatGpt
        });
        self
    }
    /// Bind the named model to the official HTTPS API with environment credentials.
    /// # Errors
    /// Rejects missing or invalid credentials and an invalid binding.
    pub fn from_env(model_id: impl Into<String>) -> Result<Self, SafeFailure> {
        let endpoint = "https://api.openai.com/v1/responses";
        Self::bind(
            super::env_profile(model_id, "openai", "responses", endpoint),
            endpoint,
            ResponsesOptions::default(),
            &EndpointPolicy::default(),
            TransportLimits::default(),
            Arc::new(super::StaticApiKey::new(&super::env_key(
                "OPENAI_API_KEY",
            )?)?),
        )
    }

    /// Consume this adapter and derive egress from its bound transport destinations.
    #[must_use]
    pub fn into_binding(self) -> crate::ModelBinding<'static> {
        let egress = super::endpoint::binding_egress(
            std::iter::once(&self.common.http.endpoint)
                .chain(self.websocket.iter().map(|(endpoint, _)| endpoint)),
            self.common.http.auth.as_ref(),
        );
        crate::ModelBinding::new(Arc::new(self), egress)
    }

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
        let affinity_header = options
            .affinity_header
            .as_deref()
            .map(|name| {
                let parsed = HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| projection_failure("invalid_responses_options"))?;
                if is_protected_header(parsed.as_str()) {
                    return Err(projection_failure("invalid_responses_options"));
                }
                Ok(parsed)
            })
            .transpose()?;
        if options
            .public_encrypted_reasoning
            .as_ref()
            .is_some_and(String::is_empty)
        {
            return Err(projection_failure("invalid_responses_options"));
        }
        if options.background
            && ["stream", "starting_after"]
                .iter()
                .any(|key| policy.fixed_query.contains_key(*key))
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
                    .is_none_or(|(ws, _)| ws.target.url != common.http.endpoint.target.url))
        {
            return Err(projection_failure("invalid_transport_fallback_binding"));
        }
        Ok(Self {
            common,
            websocket,
            lane: Arc::default(),
            affinity_header,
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

    fn target(&self, transport: Transport) -> Result<&AuthorizedTarget, SafeFailure> {
        match transport {
            Transport::Http => Ok(&self.common.http.endpoint.target),
            Transport::WebSocket => self
                .websocket
                .as_ref()
                .map(|(endpoint, _)| &endpoint.target)
                .ok_or_else(|| projection_failure("unsupported_transport")),
            Transport::InMemory => Err(projection_failure("unsupported_transport")),
        }
    }

    fn destination(&self, transport: Transport) -> Result<[u8; 32], SafeFailure> {
        let target = self.target(transport)?;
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
        let settings = prepared.settings();
        let direct = is_direct_target(self.target(transport)?, "responses", "/v1/responses");
        if settings.reasoning_mode.is_some() && !direct {
            return Err(projection_failure("unsupported_reasoning_mode"));
        }
        let codex = {
            #[cfg(feature = "oauth")]
            {
                matches!(self.common.http.plan, Some(subscription::Plan::Codex(_)))
            }
            #[cfg(not(feature = "oauth"))]
            {
                false
            }
        };
        if (settings.service_tier.is_some() || settings.openai_service_tier.is_some())
            && !direct
            && !codex
        {
            return Err(projection_failure("unsupported_service_tier"));
        }
        let lowered = lower::responses(
            prepared,
            &self.options,
            transport,
            self.destination(transport)?,
        )?;
        #[cfg(feature = "oauth")]
        if let Some(plan) = &self.common.http.plan {
            let mut lowered = lowered;
            plan.lower(prepared, &mut lowered.body)?;
            return Ok(lowered);
        }
        Ok(lowered)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "bind establishment to exactly one authorized transport path"
    )]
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
                let mut owned = HeaderMap::new();
                if let Some(name) = &self.affinity_header {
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
                let endpoint_digest = || {
                    use sha2::{Digest as _, Sha256};
                    Sha256::digest(self.common.http.endpoint.target.url().as_bytes()).into()
                };
                if let Some(suspension) = &dispatch.continuation {
                    if !self.options.background || transport != Transport::Http {
                        return Err(before_send(projection_failure(
                            "openai_continuation_unsupported",
                        )));
                    }
                    let requirements = suspension.requirements();
                    let (decoder, starting_after) = ResponsesDecoder::resume(
                        requirements,
                        &dispatch.binding.response,
                        self.options.public_encrypted_reasoning.as_deref(),
                        endpoint_digest(),
                        self.common.http.endpoint.limits.total_bytes,
                    )
                    .map_err(before_send)?;
                    let wire = self
                        .common
                        .sse(
                            &dispatch,
                            SseOperation::Retrieve {
                                response_id: &requirements.predecessor,
                                starting_after,
                            },
                            None,
                            &owned,
                            &mut attempt,
                        )
                        .await?;
                    return open(
                        wire,
                        Decoder::Responses(decoder),
                        transport,
                        None,
                        Some(self.common.http.endpoint.limits.total_bytes),
                        #[cfg(feature = "oauth")]
                        &attempt,
                    )
                    .await;
                }
                let lowered = self
                    .lower(&dispatch.prepared, transport)
                    .map_err(before_send)?;
                let decoder = Decoder::Responses(ResponsesDecoder::new(
                    dispatch.prepared.output(),
                    self.options.public_encrypted_reasoning.clone(),
                    dispatch.binding.response.clone(),
                    self.options.background.then(endpoint_digest),
                ));
                let wire = match transport {
                    Transport::Http => {
                        self.common
                            .sse(
                                &dispatch,
                                SseOperation::Create(&lowered.body),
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
                                && error.disposition == DispatchDisposition::ReplayableUnavailable
                            {
                                error.disposition =
                                    DispatchDisposition::Rejected(Rejection::Availability);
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
                    self.options
                        .background
                        .then_some(self.common.http.endpoint.limits.total_bytes),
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
        let auth = attempt
            .authorize(endpoint, dispatch, self.common.http.auth.as_ref())
            .await?;
        let io = &attempt.io;
        let headers = headers(&dispatch.prepared, &auth, owned)?;
        let session = lower::websocket_session(&dispatch.prepared).map_err(before_send)?;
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
            if error.disposition == DispatchDisposition::ReplayableNeverStarted {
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
    fn private_network_access(&self) -> Option<owlagent_core::PrivateNetworkAccess> {
        Some(
            self.common
                .http
                .endpoint
                .effective_private_network_access(self.common.http.auth.as_ref()),
        )
    }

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
            let io = IoScope::new(self.common.http.endpoint.limits, cancel.clone());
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
            Rejection::InputCount { max } => return self.trim(original, &before, max, transport),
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
        // Each emitted overlay is exactly one top-level item. A retained nonempty
        // prefix emits no overlays and therefore cannot reach the lowering below.
        let count = max.map_or(eligible.len(), |max| {
            before.sources.len().saturating_sub(max).max(1)
        });
        if count == 0 || count > eligible.len() {
            return None;
        }
        let removed = eligible
            .into_iter()
            .take(count)
            .map(|(index, _)| index)
            .collect();
        let projection = original.without_overlays(order, &removed);
        let after = self.lower(&projection, transport).ok()?;
        (after.sources.len() < before.sources.len()
            && max.is_none_or(|max| after.sources.len() <= max)
            && after.body != before.body)
            .then_some(projection)
    }
}

#[derive(Clone)]
pub struct ChatCompletionsOptions {
    pub include_usage: bool,
    pub prompt_cache_key: PromptCacheKeyPolicy,
    /// Name of a compatibility delta property containing private reasoning text.
    pub private_reasoning_field: Option<String>,
}

impl Default for ChatCompletionsOptions {
    fn default() -> Self {
        Self {
            include_usage: true,
            prompt_cache_key: PromptCacheKeyPolicy::Auto,
            private_reasoning_field: None,
        }
    }
}

pub struct OpenAiChatCompletions {
    common: Connection,
    options: ChatCompletionsOptions,
}

impl OpenAiChatCompletions {
    /// Bind the named model to the official HTTPS Chat Completions API.
    /// # Errors
    /// Rejects missing or invalid credentials and an invalid binding.
    pub fn from_env(model_id: impl Into<String>) -> Result<Self, SafeFailure> {
        let endpoint = "https://api.openai.com/v1/chat/completions";
        Self::bind(
            super::env_profile(model_id, "openai", "chat", endpoint),
            endpoint,
            ChatCompletionsOptions::default(),
            &EndpointPolicy::default(),
            TransportLimits::default(),
            Arc::new(super::StaticApiKey::new(&super::env_key(
                "OPENAI_API_KEY",
            )?)?),
        )
    }

    /// Consume this adapter and derive egress from its bound transport and credentials.
    #[must_use]
    pub fn into_binding(self) -> crate::ModelBinding<'static> {
        let egress = super::endpoint::binding_egress(
            std::iter::once(&self.common.http.endpoint),
            self.common.http.auth.as_ref(),
        );
        crate::ModelBinding::new(Arc::new(self), egress)
    }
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
    fn private_network_access(&self) -> Option<owlagent_core::PrivateNetworkAccess> {
        Some(
            self.common
                .http
                .endpoint
                .effective_private_network_access(self.common.http.auth.as_ref()),
        )
    }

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
            let io = IoScope::new(self.common.http.endpoint.limits, cancel.clone());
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
                            let settings = dispatch.prepared.settings();
                            if settings.reasoning_mode.is_some() {
                                return Err(before_send(projection_failure(
                                    "unsupported_reasoning_mode",
                                )));
                            }
                            if (settings.service_tier.is_some()
                                || settings.openai_service_tier.is_some())
                                && !is_direct_target(
                                    &self.common.http.endpoint.target,
                                    "chat",
                                    "/v1/chat/completions",
                                )
                            {
                                return Err(before_send(projection_failure(
                                    "unsupported_service_tier",
                                )));
                            }
                            let body = lower::chat(&dispatch.prepared, &self.options)
                                .map_err(before_send)?;
                            let decoder = Decoder::Chat(ChatDecoder::new(
                                dispatch.prepared.output(),
                                self.options.private_reasoning_field.clone(),
                            ));
                            let wire = self
                                .common
                                .sse(
                                    &dispatch,
                                    SseOperation::Create(&body),
                                    None,
                                    &HeaderMap::new(),
                                    &mut attempt,
                                )
                                .await?;
                            open(
                                wire,
                                decoder,
                                transport,
                                None,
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
        cause: PrimaryFailureCause,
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
    async fn next(&mut self) -> Result<Option<Frame>, ReadFailure> {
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
                return Ok(Some(parse_wire_frame(data.as_str(), None)?));
            }
        };
        Ok(Some(parse_wire_frame(&text, event)?))
    }
}

fn parse_wire_frame(text: &str, event: Option<String>) -> Result<Frame, SafeFailure> {
    if text == "[DONE]" {
        return Ok(Frame::ChatDone);
    }
    let mut value: Value =
        serde_json::from_str(text).map_err(|_| protocol("provider_invalid_json"))?;
    if let Some(event) = event.filter(|event| !matches!(event.as_str(), "" | "message")) {
        if let Some(kind) = value["type"].as_str() {
            if kind != event {
                return Err(protocol("provider_conflicting_sse_event"));
            }
        } else if let Some(object) = value.as_object_mut() {
            object.insert("type".into(), Value::String(event));
        }
    }
    Ok(Frame::Json(value))
}

enum Decoder {
    Responses(ResponsesDecoder),
    Chat(ChatDecoder),
}

impl Decoder {
    fn decode(&mut self, frame: &Frame, events: &mut events::Events) {
        let result = match (self, frame) {
            (Self::Responses(decoder), Frame::Json(value)) => {
                let result = decoder.step(value, events);
                let observed = decoder.take_native_evidence();
                if !observed.is_empty() {
                    if let Some(ProviderEvent::Metadata { native_effects, .. }) = events.front_mut()
                    {
                        *native_effects = observed;
                    } else {
                        events.push_front(ProviderEvent::Metadata {
                            update: crate::ProviderMetadataUpdate::default(),
                            usage: None,
                            native_effects: observed,
                        });
                    }
                }
                result
            }
            (Self::Chat(decoder), Frame::Json(value)) => decoder.step(value, events),
            (Self::Chat(decoder), Frame::ChatDone) => decoder.done(events),
            (Self::Responses(_), Frame::ChatDone) => Err(protocol("openai_unexpected_done_marker")),
        };
        if let Err(error) = result {
            let failure = match frame {
                Frame::Json(value) => ReadFailure::for_frame(error, value),
                Frame::ChatDone => error.into(),
            };
            events.push_back(failure.into_event());
        }
    }
}

struct StreamState {
    wire: Wire,
    decoder: Decoder,
    events: events::Events,
    resume_limit: Option<usize>,
}

async fn open(
    mut wire: Wire,
    mut decoder: Decoder,
    transport: Transport,
    lowered: Option<&ResponsesRequest>,
    resume_limit: Option<usize>,
    #[cfg(feature = "oauth")] attempt: &ReplayAttempt,
) -> Result<DispatchStream, DispatchError> {
    #[cfg(feature = "oauth")]
    if let Wire::Unauthorized(rejection) = wire {
        return Err(rejection.into_error(attempt, |body, cause| {
            unauthorized_error(body, cause, &mut decoder)
        }));
    }
    let first = wire
        .next()
        .await
        .map_err(ReadFailure::after_send)?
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
    let cause = match &wire {
        Wire::Single { cause, .. } => Some(*cause),
        _ => None,
    };
    if cause.is_none()
        && let Frame::Json(value) = &first
        && leading_rejection(value)
        && let Some(rejection) = rejection::classify(None, value, lowered)
    {
        return Err(
            rejection::error(None, None, Some(rejection)).with_cause(stream_error_cause(value))
        );
    }
    let mut events = events::Events::new();
    decoder.decode(&first, &mut events);
    let initial = events.front().and_then(DispatchObservation::from_event);
    if cause.is_some_and(|cause| matches!(cause.http_status, Some(502 | 504))) {
        let mut error = after_send(protocol("openai_gateway_uncertain")).with_cause(cause);
        if let Some(observed) = initial {
            error.disposition = DispatchDisposition::UncertainObserved(Box::new(observed));
        }
        return Err(error);
    }
    if let Some(cause) = cause {
        annotate_interruption(&mut events, cause);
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
            resume_limit,
        },
        StreamState::next,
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

fn annotate_interruption(events: &mut events::Events, cause: crate::PrimaryFailureCause) {
    for event in events {
        match event {
            ProviderEvent::Interrupted(failure) => {
                *event = ProviderEvent::InterruptedWithCause {
                    failure: failure.clone(),
                    cause,
                };
            }
            ProviderEvent::InterruptedWithCause {
                cause: stream_cause,
                ..
            } => *stream_cause = cause,
            _ => (),
        }
    }
}

impl StreamState {
    async fn next(mut self) -> Option<(ProviderEvent, Self)> {
        loop {
            if let Some(event) = self.events.pop_front() {
                if let (
                    ProviderEvent::Finished {
                        reason: FinishReason::Stop | FinishReason::ToolRequest,
                        ..
                    },
                    Wire::WebSocket { socket, .. },
                    Decoder::Responses(decoder),
                ) = (&event, &mut self.wire, &self.decoder)
                    && let Some(id) = decoder.response_id()
                {
                    socket.completed(id);
                }
                return Some((event, self));
            }
            match self.wire.next().await {
                Ok(Some(frame)) => self.decoder.decode(&frame, &mut self.events),
                Ok(None) => {
                    let event = self.suspend()?;
                    return Some((event, self));
                }
                Err(failure) => {
                    let event = if failure.failure.code == "provider_http_io"
                        && matches!(&self.wire, Wire::Sse(reader) if reader.at_frame_boundary())
                    {
                        self.suspend().unwrap_or_else(|| failure.into_event())
                    } else {
                        failure.into_event()
                    };
                    return Some((event, self));
                }
            }
        }
    }

    fn suspend(&mut self) -> Option<ProviderEvent> {
        let limit = self.resume_limit.take()?;
        if let (Wire::Sse(_), Decoder::Responses(decoder)) = (&self.wire, &self.decoder) {
            return decoder.suspension(limit).map(ProviderEvent::Suspended);
        }
        None
    }
}

#[cfg(feature = "oauth")]
fn unauthorized_error(
    body: Option<Value>,
    cause: PrimaryFailureCause,
    decoder: &mut Decoder,
) -> DispatchError {
    let status = StatusCode::UNAUTHORIZED;
    let mut error = rejection::error(Some(status), None, None).with_cause(cause);
    if let Some(Value::Object(mut body)) = body {
        preserve_observation_fields(&mut body, matches!(decoder, Decoder::Chat(_)));
        body.insert("type".into(), Value::String("error".into()));
        let mut events = events::Events::new();
        decoder.decode(&Frame::Json(Value::Object(body)), &mut events);
        if let Some(observed) = events.front().and_then(DispatchObservation::from_event) {
            error.disposition = DispatchDisposition::UncertainObserved(Box::new(observed));
        }
    }
    error
}

#[cfg(feature = "oauth")]
fn preserve_observation_fields(body: &mut serde_json::Map<String, Value>, chat: bool) {
    if body.get("id").is_none_or(Value::is_null)
        && let Some(id) = body.remove("response_id")
    {
        body.insert("id".into(), id);
    }
    let Some(Value::Object(mut nested)) = body.remove("response") else {
        return;
    };
    // Responses decodes a nested response; Chat decodes the outer envelope.
    // A gateway can report usage beside a nested ID, or vice versa.
    let (target, source) = if chat {
        (&mut *body, &mut nested)
    } else {
        (&mut nested, &mut *body)
    };
    for field in [
        "id",
        "usage",
        "model",
        "service_tier",
        "speed",
        "processing",
        "output",
    ] {
        if target.get(field).is_none_or(Value::is_null)
            && let Some(value) = source.remove(field)
        {
            target.insert(field.into(), value);
        }
    }
    if !chat {
        body.insert("response".into(), Value::Object(nested));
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
