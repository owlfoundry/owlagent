use std::{collections::VecDeque, sync::Arc};

use owlagent_core::{RequestUsage, SafeFailure, UsageUpdate, UsageUpdateMode};
use reqwest::{Client, StatusCode, header::HeaderMap};
use serde_json::Value;

use crate::{
    DispatchError, DispatchFailure, DispatchObservation, DispatchRequest, DispatchStream,
    FinishReason, Metadata, ModelProfile, OutputRequirement, PartDelta, PartId, PartKind,
    PartValue, ProviderEvent, Transport, projection::projection_failure, stream::protocol,
};

use super::{
    AuthSource, EndpointPolicy, TransportLimits,
    endpoint::{BoundEndpoint, IoScope, scoped_client},
    http::{
        after_send, authorize_headers, before_send, execute_create, headers, is_sse, read_error,
        sse_request,
    },
    sse::SseReader,
};

pub(super) struct HttpModel {
    pub profile: ModelProfile,
    endpoint: BoundEndpoint,
    client: Client,
    auth: Arc<dyn AuthSource>,
}

impl HttpModel {
    pub fn bind(
        mut profile: ModelProfile,
        url: &str,
        adapter: &str,
        dialect: &str,
        policy: &EndpointPolicy,
        limits: TransportLimits,
        auth: Arc<dyn AuthSource>,
    ) -> Result<Self, SafeFailure> {
        let mut endpoint =
            BoundEndpoint::bind(url, &profile.route.origin, Transport::Http, policy, limits)?;
        let origin = &mut profile.route.origin;
        origin.adapter = adapter.into();
        origin.api_family = dialect.into();
        origin.endpoint_or_deployment = endpoint.target.url.as_str().into();
        origin.model = Some(profile.route.model_id.clone());
        profile.route.dialect = dialect.into();
        if !profile.route.valid()
            || profile
                .route
                .origin
                .account
                .as_deref()
                .is_none_or(str::is_empty)
        {
            return Err(projection_failure("invalid_model_route"));
        }
        endpoint.target.origin = profile.route.origin.clone();
        if adapter == "google" {
            endpoint = endpoint.with_sse_query()?;
        }
        Ok(Self {
            profile,
            endpoint,
            client: scoped_client(policy, Transport::Http)?,
            auth,
        })
    }

    async fn request_headers(
        &self,
        request: &DispatchRequest,
        owned: &HeaderMap,
        credentials: &[&str],
        io: &IoScope,
    ) -> Result<HeaderMap, DispatchError> {
        let auth = authorize_headers(&self.endpoint, request, self.auth.as_ref(), io).await?;
        let invalid_auth =
            || before_send(projection_failure("provider_credentials_scope_mismatch"));
        if Some(auth.scope.as_str()) != self.profile.route.origin.account.as_deref() {
            return Err(invalid_auth());
        }
        let mut present = ["authorization", "x-api-key", "x-goog-api-key"]
            .into_iter()
            .filter(|name| auth.headers.contains_key(*name));
        let credential = present.next().filter(|name| credentials.contains(name));
        let value = credential.and_then(|name| {
            let mut values = auth.headers.get_all(name).iter();
            let value = values.next()?.to_str().ok()?;
            if values.next().is_some() {
                return None;
            }
            if name == "authorization" {
                let (scheme, token) = value.split_once(' ')?;
                scheme.eq_ignore_ascii_case("Bearer").then_some(token)
            } else {
                Some(value)
            }
        });
        if present.next().is_some()
            || value.is_none_or(|value| {
                value.is_empty() || !value.bytes().all(|b| b.is_ascii_graphic())
            })
        {
            return Err(invalid_auth());
        }
        if auth.headers.keys().any(|name| {
            matches!(
                name.as_str(),
                "anthropic-version"
                    | "anthropic-beta"
                    | "x-goog-user-project"
                    | "x-goog-request-params"
                    | "x-vertex-ai-endpoint-id"
                    | "x-vertex-ai-llm-request-type"
                    | "x-vertex-ai-llm-shared-request-type"
            )
        }) {
            return Err(before_send(projection_failure("protected_model_header")));
        }
        headers(&request.prepared, &auth, owned)
    }

    pub async fn dispatch(
        &self,
        request: DispatchRequest,
        body: Value,
        owned: &HeaderMap,
        credentials: &[&str],
        mut decoder: impl Decoder,
    ) -> Result<DispatchStream, DispatchError> {
        let io = IoScope::new(self.endpoint.limits, request.cancel.clone());
        let headers = self
            .request_headers(&request, owned, credentials, &io)
            .await?;
        let body = serde_json::to_vec(&body)
            .map_err(|_| before_send(projection_failure("provider_request_invalid")))?;
        let wire_request = sse_request(&self.client, &self.endpoint, headers, body)?;
        let response = execute_create(&self.client, &request, wire_request, &io, || Ok(())).await?;
        let status = response.status();
        let mut events = Events::new();
        if status.is_redirection() {
            return Err(after_send(protocol("provider_redirect_denied")));
        }
        if status != StatusCode::OK {
            let bytes = read_error(response, self.endpoint.limits.error_bytes, &io)
                .await
                .map_err(after_send)?;
            if let Ok(body) = serde_json::from_slice(&bytes) {
                let _ = decoder.evidence(&body, &mut events);
            }
            let code = if matches!(
                status,
                StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
            ) {
                "provider_gateway_uncertain"
            } else {
                "provider_http_rejected"
            };
            return Err(observed_error(protocol(code), &events));
        }
        if !is_sse(&response) {
            return Err(after_send(protocol("provider_sse_content_type")));
        }
        let mut reader = SseReader::new(response, io, self.endpoint.limits);
        // Skip control frames until there is something to report or a leading failure.
        while events.is_empty() {
            match read(&mut reader, &mut decoder, &mut events).await {
                Ok(true) if events.is_empty() => {
                    return Err(after_send(protocol("missing_terminal_frame")));
                }
                Ok(_) => (),
                Err(failure) => return Err(observed_error(failure, &events)),
            }
        }
        let initial = observation(&events);
        let source = futures_util::stream::unfold(
            (reader, decoder, events, false),
            |(mut reader, mut decoder, mut events, mut closed)| async move {
                loop {
                    if let Some(event) = events.pop_front() {
                        return Some((event, (reader, decoder, events, closed)));
                    }
                    if closed {
                        return None;
                    }
                    match read(&mut reader, &mut decoder, &mut events).await {
                        Ok(eof) => closed = eof,
                        Err(failure) => {
                            // Preserve frame evidence, but never emit content from a failed frame.
                            events.retain(|event| matches!(event, ProviderEvent::Metadata { .. }));
                            events.push_back(ProviderEvent::Interrupted(failure));
                            closed = true;
                        }
                    }
                }
            },
        );
        let mut opened = DispatchStream::new(source, Transport::Http);
        if let Some(initial) = initial {
            opened.initial_metadata = initial.metadata;
            opened.initial_usage = initial.usage;
            opened.initial_native_effects = initial.native_effects;
        }
        Ok(opened)
    }
}

pub(super) type Events = VecDeque<ProviderEvent>;

pub(super) trait Decoder: Send + 'static {
    /// Queue all metadata, accounting and attributable native evidence before content.
    fn evidence(&mut self, value: &Value, events: &mut Events) -> Result<(), SafeFailure>;
    fn frame(
        &mut self,
        event: Option<&str>,
        value: &Value,
        events: &mut Events,
    ) -> Result<(), SafeFailure>;
    fn eof(&mut self, events: &mut Events) -> Result<(), SafeFailure>;
}

async fn read(
    reader: &mut SseReader,
    decoder: &mut impl Decoder,
    events: &mut Events,
) -> Result<bool, SafeFailure> {
    let Some(frame) = reader.next_frame().await? else {
        decoder.eof(events)?;
        return Ok(true);
    };
    let value: Value =
        serde_json::from_str(&frame.data).map_err(|_| protocol("provider_invalid_json"))?;
    if !value.is_object() {
        return Err(protocol("provider_invalid_json"));
    }
    decoder.evidence(&value, events)?;
    decoder.frame(frame.event.as_deref(), &value, events)?;
    Ok(false)
}

fn observation(events: &Events) -> Option<DispatchObservation> {
    if let Some(ProviderEvent::Metadata {
        update,
        usage,
        native_effects,
    }) = events.front()
    {
        Some(DispatchObservation {
            metadata: update.clone(),
            usage: usage.as_deref().cloned(),
            native_effects: native_effects.clone(),
        })
    } else {
        None
    }
}

fn observed_error(failure: SafeFailure, events: &Events) -> DispatchError {
    let mut error = after_send(failure);
    if let Some(evidence) = observation(events) {
        error.disposition = DispatchFailure::UncertainObserved(Box::new(evidence));
    }
    error
}

pub(super) fn stateless(dispatch: &DispatchRequest) -> Result<(), DispatchError> {
    let settings = dispatch.prepared.settings();
    if dispatch.continuation.is_some()
        || dispatch.prepared.requires_predecessor()
        || settings.predecessor.is_some()
        || settings.conversation.is_some()
    {
        return Err(before_send(projection_failure(
            "provider_continuation_unsupported",
        )));
    }
    if settings.prompt_cache_key.is_some()
        || settings.deferral.is_some()
        || settings.search.is_some()
        || settings.addition.is_some()
        || settings.duplex
        || settings.reasoning.is_some()
    {
        return Err(before_send(projection_failure(
            "unsupported_provider_setting",
        )));
    }
    Ok(())
}

pub(super) fn optional_text<'a>(
    value: &'a Value,
    field: &str,
) -> Result<Option<&'a str>, SafeFailure> {
    match &value[field] {
        Value::Null => Ok(None),
        Value::String(value) => Ok(Some(value)),
        _ => Err(protocol("provider_invalid_field")),
    }
}

pub(super) fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str, SafeFailure> {
    optional_text(value, field)?.ok_or_else(|| protocol("provider_missing_field"))
}

pub(super) fn identity<'a>(value: &'a Value, field: &str) -> Result<&'a str, SafeFailure> {
    let value = text(value, field)?;
    if value.is_empty() {
        return Err(protocol("provider_missing_field"));
    }
    Ok(value)
}

pub(super) fn count(value: &Value, field: &str) -> Result<Option<u64>, SafeFailure> {
    if value[field].is_null() {
        Ok(None)
    } else {
        value[field]
            .as_u64()
            .map(Some)
            .ok_or_else(|| protocol("provider_invalid_usage"))
    }
}

pub(super) fn metadata(
    events: &mut Events,
    update: Metadata,
    usage: Option<RequestUsage>,
    position: &mut u64,
    native_effects: Vec<crate::NativeEffectEvidence>,
) {
    if update != Metadata::default() || usage.is_some() || !native_effects.is_empty() {
        let usage = usage.map(|usage| {
            *position += 1;
            Box::new(UsageUpdate {
                position: *position,
                mode: UsageUpdateMode::Cumulative,
                usage,
            })
        });
        events.push_back(ProviderEvent::Metadata {
            update,
            usage,
            native_effects,
        });
    }
}

pub(super) fn terminal(events: &mut Events, reason: FinishReason) {
    events.push_back(ProviderEvent::Finished {
        reason,
        safe_detail: None,
    });
}

#[derive(Default)]
pub(super) struct Parts(PartId);

impl Parts {
    pub fn start(&mut self, kind: PartKind, events: &mut Events) -> PartId {
        let id = self.0;
        self.0 += 1;
        events.push_back(ProviderEvent::PartStart { id, kind });
        id
    }

    pub fn complete(&mut self, kind: PartKind, value: PartValue, events: &mut Events) -> PartId {
        let id = self.start(kind, events);
        events.push_back(ProviderEvent::PartEnd {
            id,
            value: Some(value),
        });
        id
    }
}

/// One public answer assembled by a provider that transports JSON as text fragments.
pub(super) enum JsonAnswer {
    Native(Option<String>),
    Prompted(Option<PartId>),
}

impl JsonAnswer {
    pub fn new(output: &OutputRequirement) -> Option<Self> {
        match output {
            OutputRequirement::Native { .. } => Some(Self::Native(None)),
            OutputRequirement::Prompted { .. } => Some(Self::Prompted(None)),
            _ => None,
        }
    }

    pub fn push(&mut self, text: &str, parts: &mut Parts, events: &mut Events) {
        match self {
            Self::Native(buffer) => buffer.get_or_insert_default().push_str(text),
            Self::Prompted(id) => {
                let id = *id.get_or_insert_with(|| parts.start(PartKind::Text, events));
                events.push_back(ProviderEvent::PartDelta {
                    id,
                    delta: PartDelta::Text(text.into()),
                });
            }
        }
    }

    /// Close the current segment as ordinary text before emitting a non-answer part.
    pub fn cut(&mut self, parts: &mut Parts, events: &mut Events) -> Option<PartId> {
        match self {
            Self::Native(buffer) => buffer
                .take()
                .map(|text| parts.complete(PartKind::Text, PartValue::Text(text), events)),
            Self::Prompted(id) => id.take().inspect(|&id| {
                events.push_back(ProviderEvent::PartEnd { id, value: None });
            }),
        }
    }

    pub fn finish(
        &mut self,
        reason: FinishReason,
        parts: &mut Parts,
        events: &mut Events,
    ) -> Result<Option<PartId>, SafeFailure> {
        match self {
            Self::Native(buffer) if reason == FinishReason::Stop => buffer
                .take()
                .map(|buffer| {
                    let value = serde_json::from_str(&buffer)
                        .map_err(|_| protocol("invalid_structured_part"))?;
                    Ok(parts.complete(
                        PartKind::Structured {
                            role: "output".into(),
                        },
                        PartValue::Json(value),
                        events,
                    ))
                })
                .transpose(),
            Self::Native(buffer) if reason != FinishReason::ToolRequest => {
                *buffer = None;
                Ok(None)
            }
            _ => Ok(self.cut(parts, events)),
        }
    }
}
