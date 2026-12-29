use std::{collections::VecDeque, sync::Arc};

use owlagent_core::{RequestUsage, SafeFailure, UsageUpdate, UsageUpdateMode};
use reqwest::{StatusCode, header::HeaderMap};
use serde_json::Value;

use crate::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchObservation, DispatchRequest,
    DispatchStream, EstablishError, FinishReason, GenerationAdmission, ModelProfile, ModelStream,
    ModelStreamRequest, OutputRequirement, PartDelta, PartId, PartKind, PartValue,
    PrimaryFailureCause, ProviderEvent, ProviderMetadataUpdate, Transport,
    interface::establish_trusted, projection::projection_failure, stream::protocol,
};

use super::{
    AuthSource, EndpointPolicy, ScopedHeaders, TransportLimits,
    endpoint::{BoundEndpoint, IoScope, append_sse_query},
    http::{
        ReadFailure, SseConnection, SseOperation, SseResponse, after_send, bearer_token,
        before_send,
    },
    replay::{ReplayAttempt, establish_once},
    sse::SseReader,
};

pub(super) struct HttpModel {
    pub profile: ModelProfile,
    connection: SseConnection,
}

impl HttpModel {
    pub(super) const fn total_bytes(&self) -> usize {
        self.connection.endpoint.limits.total_bytes
    }
    pub fn private_network_access(&self) -> owlagent_core::PrivateNetworkAccess {
        self.connection
            .endpoint
            .effective_private_network_access(self.connection.auth.as_ref())
    }

    pub(super) fn egress(&self) -> crate::EgressPolicy {
        super::endpoint::binding_egress([&self.connection.endpoint], self.connection.auth.as_ref())
    }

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
        if matches!(
            dialect,
            super::google::GLA_DIALECT | super::google::VERTEX_DIALECT
        ) {
            append_sse_query(&mut endpoint.target.url)?;
        }
        Ok(Self {
            profile,
            connection: SseConnection::new(endpoint, auth, policy)?,
        })
    }

    fn validate_headers(
        &self,
        auth: &ScopedHeaders,
        credentials: &[&str],
    ) -> Result<(), DispatchError> {
        let invalid_auth =
            || before_send(projection_failure("provider_credentials_scope_mismatch"));
        if Some(auth.account()) != self.profile.route.origin.account.as_deref() {
            return Err(invalid_auth());
        }
        let mut present = ["authorization", "x-api-key", "x-goog-api-key"]
            .into_iter()
            .filter(|name| auth.headers.contains_key(*name));
        let credential = present.next().filter(|name| credentials.contains(name));
        let value = credential.and_then(|name| {
            let mut values = auth.headers.get_all(name).iter();
            let value = values.next()?;
            if values.next().is_some() {
                return None;
            }
            if name == "authorization" {
                bearer_token(value)
            } else {
                value.to_str().ok()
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
        Ok(())
    }

    pub async fn stream<D: Decoder>(
        &self,
        request: ModelStreamRequest,
        admission: &dyn GenerationAdmission,
        cancel: CancellationToken,
        owned: &HeaderMap,
        credentials: &[&str],
        prepare: impl Fn(&DispatchRequest) -> Result<(Value, D), DispatchError> + Sync,
    ) -> Result<ModelStream, EstablishError> {
        let io = IoScope::new(self.connection.endpoint.limits, cancel.clone());
        establish_once(
            request,
            cancel.clone(),
            Transport::Http,
            false,
            io,
            |request, transport, _, mut attempt| {
                let prepare = &prepare;
                establish_trusted(
                    &self.profile,
                    request,
                    admission,
                    cancel.clone(),
                    transport,
                    move |dispatch| async move {
                        stateless(&dispatch)?;
                        let (body, decoder) = prepare(&dispatch)?;
                        self.dispatch(&dispatch, body, owned, credentials, decoder, &mut attempt)
                            .await
                    },
                )
            },
        )
        .await
    }

    async fn dispatch(
        &self,
        request: &DispatchRequest,
        body: Value,
        owned: &HeaderMap,
        credentials: &[&str],
        mut decoder: impl Decoder,
        attempt: &mut ReplayAttempt,
    ) -> Result<DispatchStream, DispatchError> {
        let mut events = Events::new();
        let mut reader = match self
            .connection
            .send(
                request,
                SseOperation::Create(&body),
                owned,
                attempt,
                |auth| self.validate_headers(auth, credentials),
                None::<fn() -> Result<(), SafeFailure>>,
            )
            .await?
        {
            SseResponse::Stream(reader) => reader,
            SseResponse::Rejected(response) => {
                let status = response.status();
                #[cfg(feature = "oauth")]
                if self.profile.route.origin.api_family == "google-ai-plan"
                    && status == StatusCode::TOO_MANY_REQUESTS
                    && !response.is_sse()
                    && attempt.can_recover()
                {
                    return Err(
                        super::google::burst_rejection(response, attempt, &mut decoder).await,
                    );
                }
                let (body, (cause, account_refused)) = response
                    .read_refusal(attempt, &self.profile.route.origin.api_family)
                    .await?;
                return Err(rejected(
                    status,
                    body.as_ref(),
                    &mut decoder,
                    cause,
                    account_refused,
                ));
            }
            #[cfg(feature = "oauth")]
            SseResponse::Unauthorized(error) => {
                return Err(error.into_error(attempt, |body, cause| {
                    rejected(
                        StatusCode::UNAUTHORIZED,
                        body.as_ref(),
                        &mut decoder,
                        cause,
                        false,
                    )
                }));
            }
        };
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
        let initial = events.front().and_then(DispatchObservation::from_event);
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
                            events.push_back(failure.into_event());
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

pub(super) fn rejected(
    status: StatusCode,
    body: Option<&Value>,
    decoder: &mut impl Decoder,
    cause: PrimaryFailureCause,
    account_refused: bool,
) -> DispatchError {
    let mut events = Events::new();
    let evidence_valid = body.is_none_or(|body| decoder.evidence(body, &mut events).is_ok());
    let code = if matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::GATEWAY_TIMEOUT
    ) {
        "provider_gateway_uncertain"
    } else {
        "provider_http_rejected"
    };
    if account_refused && evidence_valid && events.is_empty() {
        return before_send(protocol(code)).with_cause(cause);
    }
    observed_error(
        ReadFailure {
            failure: protocol(code),
            cause: Some(cause),
        },
        &events,
    )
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
) -> Result<bool, ReadFailure> {
    let Some(frame) = reader.next_frame().await? else {
        decoder.eof(events)?;
        return Ok(true);
    };
    let value: Value =
        serde_json::from_str(&frame.data).map_err(|_| protocol("provider_invalid_json"))?;
    if !value.is_object() {
        return Err(protocol("provider_invalid_json").into());
    }
    decoder.evidence(&value, events)?;
    decoder
        .frame(frame.event.as_deref(), &value, events)
        .map_err(|failure| ReadFailure::for_frame(failure, &value))?;
    Ok(false)
}

fn observed_error(failure: ReadFailure, events: &Events) -> DispatchError {
    let mut error = failure.after_send();
    if let Some(evidence) = events.front().and_then(DispatchObservation::from_event) {
        error.disposition = DispatchDisposition::UncertainObserved(Box::new(evidence));
    }
    error
}

pub(super) fn stateless(dispatch: &DispatchRequest) -> Result<(), DispatchError> {
    let settings = dispatch.prepared.settings();
    let anthropic = dispatch.prepared.profile().route.origin.adapter == "anthropic";
    if (dispatch.continuation.is_some() && !anthropic)
        || dispatch.prepared.requires_predecessor()
        || settings.predecessor.is_some()
        || settings.conversation.is_some()
    {
        return Err(before_send(projection_failure(
            "provider_continuation_unsupported",
        )));
    }
    if settings.prompt_cache_key.is_some()
        || (!anthropic
            && (settings.deferral.is_some()
                || settings.search.is_some()
                || settings.addition.is_some()))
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

pub(super) fn price_context(
    tier: Option<&str>,
    speed: Option<&str>,
    processing: Option<&str>,
) -> owlagent_core::PriceContext {
    use owlagent_core::PriceContext;
    let mut context = PriceContext::default();
    for (key, value) in [
        (PriceContext::SERVICE_TIER, tier),
        (PriceContext::SPEED, speed),
        (PriceContext::PROCESSING, processing),
    ] {
        if let Some(value) = value {
            // Discard malformed optional provider labels without discarding measured usage.
            let _ = context.insert(key, value);
        }
    }
    context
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
    update: ProviderMetadataUpdate,
    usage: Option<RequestUsage>,
    position: &mut u64,
    native_effects: Vec<crate::NativeEffectEvidence>,
) {
    if update != ProviderMetadataUpdate::default() || usage.is_some() || !native_effects.is_empty()
    {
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
    pub(super) const fn at(next: PartId) -> Self {
        Self(next)
    }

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
#[derive(serde::Serialize, serde::Deserialize)]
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
                    let value = super::output::output_json(&buffer);
                    Ok(parts.complete(
                        PartKind::Structured {
                            role: "output".into(),
                        },
                        value,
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
