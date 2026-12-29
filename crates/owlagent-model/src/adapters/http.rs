use std::{collections::BTreeSet, sync::Arc};

use bytes::{Bytes, BytesMut};
use owlagent_core::SafeFailure;
use reqwest::{
    Client, Request, Response, StatusCode,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
};

use serde::de;
use serde_json::Value;

use crate::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchRequest, PreparedModelRequest,
    PrimaryFailureCause, PrimaryFailureKind, ProviderEvent,
    projection::{is_protected_header, projection_failure},
    stream::protocol,
};

use super::{
    auth::{AuthSource, ScopedHeaders},
    endpoint::{
        BoundEndpoint, EndpointPolicy, IoScope, address_denied, is_address_denied, scoped_client,
    },
    replay::ReplayAttempt,
    sse::SseReader,
};

#[cfg(feature = "oauth")]
use super::unauthorized::Unauthorized;

pub(super) enum SseOperation<'a> {
    Create(&'a Value),
    Retrieve {
        response_id: &'a str,
        starting_after: u64,
    },
}

pub(super) struct SseConnection {
    pub endpoint: BoundEndpoint,
    pub auth: Arc<dyn AuthSource>,
    #[cfg(feature = "oauth")]
    pub plan: Option<super::openai::subscription::Plan>,
    client: Client,
}

pub(super) enum SseResponse {
    Stream(Box<SseReader>),
    Rejected(HttpRejection),
    #[cfg(feature = "oauth")]
    Unauthorized(Box<Unauthorized>),
}

impl SseConnection {
    pub(super) fn new(
        endpoint: BoundEndpoint,
        auth: Arc<dyn AuthSource>,
        policy: &EndpointPolicy,
    ) -> Result<Self, SafeFailure> {
        Ok(Self {
            endpoint,
            auth,
            #[cfg(feature = "oauth")]
            plan: None,
            client: scoped_client(policy, crate::Transport::Http)?,
        })
    }

    fn retrieval(
        &self,
        operation: &SseOperation<'_>,
    ) -> Result<Option<BoundEndpoint>, DispatchError> {
        let bad = || before_send(projection_failure("provider_request_invalid"));
        let mut retrieval = None;
        if let SseOperation::Retrieve {
            response_id,
            starting_after,
        } = operation
        {
            let mut endpoint = self.endpoint.clone();
            endpoint
                .target
                .url
                .path_segments_mut()
                .map_err(|()| bad())?
                .pop_if_empty()
                .push(response_id);
            endpoint
                .target
                .url
                .query_pairs_mut()
                .append_pair("stream", "true")
                .append_pair("starting_after", &starting_after.to_string());
            retrieval = Some(endpoint);
        }
        Ok(retrieval)
    }

    pub(super) async fn send(
        &self,
        dispatch: &DispatchRequest,
        operation: SseOperation<'_>,
        owned: &HeaderMap,
        attempt: &mut ReplayAttempt,
        validate: impl FnOnce(&ScopedHeaders) -> Result<(), DispatchError>,
        before_create: Option<impl FnOnce() -> Result<(), SafeFailure>>,
    ) -> Result<SseResponse, DispatchError> {
        let bad = || before_send(projection_failure("provider_request_invalid"));
        let retrieval = self.retrieval(&operation)?;
        let endpoint = retrieval.as_ref().unwrap_or(&self.endpoint);
        let auth = attempt
            .authorize(endpoint, dispatch, self.auth.as_ref())
            .await?;
        if (matches!(operation, SseOperation::Retrieve { .. })
            || matches!(operation, SseOperation::Create(body) if body["background"] == true))
            && Some(auth.account()) != endpoint.target.origin.account.as_deref()
        {
            return Err(before_send(projection_failure(
                "provider_credentials_scope_mismatch",
            )));
        }
        validate(&auth)?;
        #[cfg(feature = "oauth")]
        let auth = if let Some(plan) = &self.plan
            && let SseOperation::Create(body) = operation
        {
            let mut auth = auth;
            plan.headers(dispatch, body, &mut auth.headers)
                .map_err(before_send)?;
            auth
        } else {
            auth
        };
        let headers = headers(&dispatch.prepared, &auth, owned)?;
        let request = match operation {
            SseOperation::Create(body) => {
                let body = serde_json::to_vec(body).map_err(|_| bad())?;
                sse_request(&self.client, endpoint, headers, body)?
            }
            SseOperation::Retrieve { .. } => self
                .client
                .get(endpoint.target.url.clone())
                .headers(headers)
                .header(ACCEPT, "text/event-stream")
                .build()
                .map_err(|_| bad())?,
        };
        #[cfg(feature = "oauth")]
        let replayable_body = before_create.is_none();
        let response = execute_create(&self.client, dispatch, request, &attempt.io, || {
            before_create.map_or(Ok(()), |claim| claim())
        })
        .await?;
        attempt.note_authorization(&auth);

        let status = response.status();
        if status.is_redirection() {
            return Err(after_send(protocol("provider_redirect_denied")));
        }
        if status != StatusCode::OK {
            let rejection = HttpRejection {
                response,
                sent_headers: auth.headers,
                limit: self.endpoint.limits.error_bytes,
            };
            #[cfg(feature = "oauth")]
            if status == StatusCode::UNAUTHORIZED
                && let Some(ticket) = auth.recovery
            {
                return Unauthorized::read(
                    rejection,
                    attempt,
                    replayable_body,
                    ticket,
                    &self.endpoint.target.origin.api_family,
                )
                .await
                .map(SseResponse::Unauthorized);
            }
            return Ok(SseResponse::Rejected(rejection));
        }
        if !is_sse(&response) {
            return Err(after_send(protocol("provider_sse_content_type")));
        }
        #[cfg(feature = "oauth")]
        if let Some(plan) = &self.plan {
            plan.observe(dispatch, response.headers());
        }
        Ok(SseResponse::Stream(Box::new(SseReader::new(
            response,
            attempt.io.clone(),
            self.endpoint.limits,
        ))))
    }
}

// Keep the safe failure and optional typed evidence together until the adapter crosses
// either the establishment or the stream boundary.
pub(super) struct ReadFailure {
    pub failure: SafeFailure,
    pub cause: Option<PrimaryFailureCause>,
}

impl ReadFailure {
    pub(super) fn transport(error: &reqwest::Error) -> Self {
        Self {
            failure: protocol("provider_http_io"),
            cause: transport_cause(error),
        }
    }

    pub(super) fn for_frame(failure: SafeFailure, body: &Value) -> Self {
        let mut error = Self::from(failure);
        if matches!(
            error.failure.code.as_str(),
            "anthropic_stream_error"
                | "google_stream_error"
                | "openai_provider_error"
                | "openai_provider_failed"
        ) {
            error.cause = stream_error_cause(body).or(error.cause);
        }
        error
    }

    pub(super) fn after_send(self) -> DispatchError {
        after_send(self.failure).with_cause(self.cause)
    }

    pub(super) fn into_event(self) -> ProviderEvent {
        match self.cause {
            Some(cause) => ProviderEvent::InterruptedWithCause {
                failure: self.failure,
                cause,
            },
            None => ProviderEvent::Interrupted(self.failure),
        }
    }
}

impl From<SafeFailure> for ReadFailure {
    fn from(failure: SafeFailure) -> Self {
        let cause = PrimaryFailureCause::from_safe_code(&failure);
        Self { failure, cause }
    }
}

pub(super) fn transport_cause(error: &reqwest::Error) -> Option<PrimaryFailureCause> {
    use std::{error::Error, io::ErrorKind};
    let kind = if error.is_timeout() {
        PrimaryFailureKind::Timeout
    } else {
        // `is_connect` alone also covers TLS and other unidentified connect failures.
        let io = std::iter::successors(error.source(), |source| (*source).source())
            .find_map(|source| source.downcast_ref::<std::io::Error>())?;
        match io.kind() {
            ErrorKind::ConnectionRefused
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
                if error.is_connect() =>
            {
                PrimaryFailureKind::Connect
            }
            ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::UnexpectedEof => PrimaryFailureKind::Closed,
            ErrorKind::BrokenPipe => PrimaryFailureKind::ReadWrite,
            _ => return None,
        }
    };
    Some(PrimaryFailureCause::new(kind))
}

pub(super) fn extract_http_cause(status: StatusCode, body: Option<&Value>) -> PrimaryFailureCause {
    use PrimaryFailureKind as Kind;
    let kind = body
        .and_then(error_kind)
        .filter(|kind| kind.is_permanent())
        .unwrap_or_else(|| match status.as_u16() {
            400 | 422 => Kind::InvalidRequest,
            401 | 403 => Kind::Auth,
            402 => Kind::Billing,
            _ => Kind::Unknown,
        });
    PrimaryFailureCause::http(status.as_u16(), kind)
}

pub(super) fn stream_error_cause(body: &Value) -> Option<PrimaryFailureCause> {
    error_kind(body).map(PrimaryFailureCause::new)
}

fn error_kind(value: &Value) -> Option<PrimaryFailureKind> {
    use PrimaryFailureKind as Kind;
    let envelope = match value.as_array().map(Vec::as_slice) {
        Some([envelope]) => envelope,
        _ => value,
    };
    let error = envelope
        .pointer("/response/error")
        .filter(|error| error.is_object())
        .or_else(|| envelope.get("error").filter(|error| error.is_object()))
        .unwrap_or(envelope);
    let kinds = ["code", "type", "status"]
        .into_iter()
        .filter_map(|key| error[key].as_str())
        .chain(
            error["details"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|detail| detail["reason"].as_str()),
        )
        .filter_map(error_code_kind);
    // Examine every recognized field before treating an error as availability.
    let mut eligible = None;
    for kind in kinds {
        if kind.is_permanent() {
            return Some(kind);
        }
        eligible.get_or_insert(kind);
    }
    eligible.or_else(|| match error["code"].as_u64() {
        Some(408 | 504) => Some(Kind::Timeout),
        Some(429 | 500 | 502 | 503 | 529) => Some(Kind::Availability),
        _ => None,
    })
}

fn error_code_kind(code: &str) -> Option<PrimaryFailureKind> {
    use PrimaryFailureKind as Kind;
    Some(match code {
        "invalid_api_key"
        | "authentication_error"
        | "permission_error"
        | "UNAUTHENTICATED"
        | "PERMISSION_DENIED"
        | "API_KEY_INVALID" => Kind::Auth,
        "insufficient_quota" | "quota_exceeded" | "QUOTA_EXCEEDED" => Kind::Quota,
        "billing_hard_limit_reached"
        | "billing_not_active"
        | "billing_error"
        | "BILLING_DISABLED" => Kind::Billing,
        "content_filter" | "content_policy_violation" => Kind::ContentFilter,
        "invalid_request_error" | "INVALID_ARGUMENT" => Kind::InvalidRequest,
        "context_length_exceeded" | "context_window_exceeded" => Kind::ContextLength,
        "DEADLINE_EXCEEDED" => Kind::Timeout,
        "overloaded_error"
        | "rate_limit_error"
        | "api_error"
        | "server_error"
        | "server_overloaded"
        | "rate_limit_exceeded"
        | "service_unavailable"
        | "UNAVAILABLE"
        | "RESOURCE_EXHAUSTED" => Kind::Availability,
        _ => return None,
    })
}

pub(super) fn before_send(failure: SafeFailure) -> DispatchError {
    DispatchError::new(failure, DispatchDisposition::NeverStarted)
}

pub(super) fn after_send(failure: SafeFailure) -> DispatchError {
    DispatchError::new(failure, DispatchDisposition::Uncertain)
}

pub(super) async fn authorize_headers(
    endpoint: &BoundEndpoint,
    request: &DispatchRequest,
    auth: &dyn AuthSource,
    io: &IoScope,
) -> Result<ScopedHeaders, DispatchError> {
    authorize_target(endpoint, &request.cancel, auth, io).await
}

pub(super) async fn authorize_target(
    endpoint: &BoundEndpoint,
    cancel: &CancellationToken,
    auth: &dyn AuthSource,
    io: &IoScope,
) -> Result<ScopedHeaders, DispatchError> {
    io.run(auth.headers(&endpoint.target, cancel.clone()))
        .await
        .map_err(before_send)?
        .map_err(auth_failure)
        .and_then(|scoped| {
            if scoped.target != endpoint.target
                || scoped.scope.is_empty()
                || scoped.revision.is_empty()
            {
                Err(before_send(projection_failure(
                    "provider_credentials_scope_mismatch",
                )))
            } else {
                Ok(scoped)
            }
        })
}

fn auth_failure(failure: SafeFailure) -> DispatchError {
    #[cfg(feature = "oauth")]
    if let Some(failure) = crate::oauth::OAuthError::normalize(&failure) {
        return before_send(failure);
    }
    drop(failure);
    before_send(projection_failure("provider_credentials_unavailable"))
}

pub(super) fn headers(
    prepared: &PreparedModelRequest,
    auth: &ScopedHeaders,
    owned: &HeaderMap,
) -> Result<HeaderMap, DispatchError> {
    let denied = || before_send(projection_failure("protected_model_header"));
    let mut headers = scoped_headers(auth, owned.clone())?;
    for (name, value) in prepared.headers() {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| denied())?;
        if is_protected_header(name.as_str()) || headers.contains_key(&name) {
            return Err(denied());
        }
        headers.insert(name, HeaderValue::from_str(value).map_err(|_| denied())?);
    }
    Ok(headers)
}

pub(super) fn scoped_headers(
    auth: &ScopedHeaders,
    mut headers: HeaderMap,
) -> Result<HeaderMap, DispatchError> {
    let denied = || before_send(projection_failure("protected_model_header"));
    for name in auth.headers.keys() {
        if headers.contains_key(name)
            || is_framing(name.as_str())
            || auth.headers.get_all(name).iter().count() != 1
        {
            return Err(denied());
        }
        for value in auth.headers.get_all(name) {
            headers.append(name.clone(), value.clone());
        }
    }
    Ok(headers)
}

fn is_framing(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "proxy-authorization"
            | "proxy-connection"
            | "forwarded"
            | "via"
            | "content-length"
            | "content-type"
            | "content-encoding"
            | "accept"
            | "accept-encoding"
            | "transfer-encoding"
            | "connection"
            | "upgrade"
            | "keep-alive"
            | "te"
            | "trailer"
            | "expect"
            | "x-http-method-override"
    ) || name.starts_with("sec-websocket-")
        || name.starts_with("x-forwarded-")
}

fn sse_request(
    client: &Client,
    endpoint: &BoundEndpoint,
    headers: HeaderMap,
    body: Vec<u8>,
) -> Result<Request, DispatchError> {
    client
        .post(endpoint.target.parsed_url().clone())
        .headers(headers)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "text/event-stream")
        .body(body)
        .build()
        .map_err(|_| before_send(projection_failure("provider_request_invalid")))
}

async fn execute_create(
    client: &Client,
    dispatch: &DispatchRequest,
    request: Request,
    io: &IoScope,
    before_create: impl FnOnce() -> Result<(), SafeFailure>,
) -> Result<Response, DispatchError> {
    io.run(async {
        before_create().map_err(before_send)?;
        dispatch.mark_dispatch_possible();
        client.execute(request).await.map_err(|error| {
            if is_address_denied(&error) {
                before_send(address_denied())
            } else {
                ReadFailure::transport(&error).after_send()
            }
        })
    })
    .await
    .map_err(|failure| {
        if dispatch.dispatch_may_have_started() {
            after_send(failure)
        } else {
            before_send(failure)
        }
    })?
}

fn is_sse(response: &Response) -> bool {
    let mut values = response.headers().get_all(CONTENT_TYPE).iter();
    values
        .next()
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .split(';')
                .next()
                .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("text/event-stream"))
        })
        && values.next().is_none()
}

pub(super) struct HttpRejection {
    response: Response,
    sent_headers: HeaderMap,
    limit: usize,
}

impl HttpRejection {
    pub(super) fn status(&self) -> StatusCode {
        self.response.status()
    }

    pub(super) fn is_sse(&self) -> bool {
        is_sse(&self.response)
    }

    #[cfg(feature = "oauth")]
    pub(super) fn headers(&self) -> &HeaderMap {
        self.response.headers()
    }

    pub(super) async fn read_refusal(
        self,
        attempt: &ReplayAttempt,
        family: &str,
    ) -> Result<(Option<Value>, (PrimaryFailureCause, bool)), DispatchError> {
        let status = self.status();
        let streaming = self.is_sse();
        self.read(attempt, |body, bytes| {
            let cause = extract_http_cause(status, body);
            (
                cause,
                !streaming && account_refusal_envelope(family, cause, body, bytes),
            )
        })
        .await
    }

    /// Inspect the original envelope for rejection proofs; return only scrubbed evidence.
    pub(super) async fn read<T>(
        self,
        attempt: &ReplayAttempt,
        classify: impl FnOnce(Option<&Value>, &[u8]) -> T,
    ) -> Result<(Option<Value>, T), DispatchError> {
        let status = self.status();
        let bytes = read_error(self.response, self.limit, &attempt.io)
            .await
            .map_err(|failure| {
                failure
                    .after_send()
                    .with_cause(Some(extract_http_cause(status, None)))
            })?;
        let mut body = serde_json::from_slice(&bytes).ok();
        let classification = classify(body.as_ref(), &bytes);
        if let Some(body) = &mut body {
            #[cfg(feature = "oauth")]
            let previous = attempt.previous_authorization();
            #[cfg(not(feature = "oauth"))]
            let previous = None;
            let secrets = self
                .sent_headers
                .iter()
                .filter(|(_, value)| value.is_sensitive())
                .chain(previous.map(|value| (&AUTHORIZATION, value)))
                .filter_map(|(name, value)| {
                    if name == AUTHORIZATION
                        && let Some(token) = bearer_token(value)
                    {
                        return Some(token.trim_start_matches(' '));
                    }
                    value.to_str().ok()
                })
                .filter(|secret| !secret.is_empty());
            for secret in secrets {
                redact_echo(body, secret);
            }
        }
        Ok((body, classification))
    }
}

pub(super) fn bearer_token(value: &HeaderValue) -> Option<&str> {
    let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
    scheme.eq_ignore_ascii_case("Bearer").then_some(token)
}

fn redact_echo(value: &mut Value, secret: &str) {
    match value {
        Value::String(text) if text.contains(secret) => *value = Value::Null,
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| redact_echo(value, secret)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|value| redact_echo(value, secret)),
        _ => (),
    }
}

async fn read_error(
    mut response: Response,
    limit: usize,
    io: &IoScope,
) -> Result<Bytes, ReadFailure> {
    let mut body = BytesMut::new();
    while let Some(chunk) = io
        .run(response.chunk())
        .await?
        .map_err(|error| ReadFailure::transport(&error))?
    {
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err(protocol("provider_error_limit").into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}

pub(super) fn account_refusal_envelope(
    family: &str,
    cause: PrimaryFailureCause,
    body: Option<&Value>,
    bytes: &[u8],
) -> bool {
    crate::recovery::is_subscription_family(family)
        && cause.is_account_refusal()
        && body.and_then(Value::as_object).is_some_and(|body| {
            body.get("error").is_some_and(Value::is_object)
                && body
                    .iter()
                    .all(|(key, value)| key == "error" || (key == "type" && value == "error"))
        })
        && non_consumption_envelope(bytes)
}

fn generation_field(key: &str) -> bool {
    matches!(
        key,
        "id" | "response_id"
            | "response"
            | "usage"
            | "output"
            | "output_index"
            | "item"
            | "item_id"
            | "choices"
            | "native_effects"
            | "tool_calls"
            | "responseId"
            | "usageMetadata"
            | "modelVersion"
            | "candidates"
            | "promptFeedback"
            | "interaction"
            | "steps"
            | "delta"
            | "event_type"
            | "content_block"
            | "tool_use_id"
            | "stop_reason"
    )
}

/// A non-consumption proof must be a complete object without ambiguous keys or evidence.
pub(super) fn non_consumption_envelope(bytes: &[u8]) -> bool {
    #[derive(Default)]
    struct EnvelopeValue {
        event_type: bool,
        content: bool,
    }

    impl<'de> de::DeserializeSeed<'de> for EnvelopeValue {
        type Value = ();

        fn deserialize<D: de::Deserializer<'de>>(self, decoder: D) -> Result<(), D::Error> {
            decoder.deserialize_any(self)
        }
    }

    impl<'de> de::Visitor<'de> for EnvelopeValue {
        type Value = ();

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an unambiguous error envelope without consumption evidence")
        }

        fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
            if self.content {
                return Err(de::Error::custom("structured content in error envelope"));
            }
            let mut keys = BTreeSet::new();
            while let Some(key) = map.next_key::<String>()? {
                if generation_field(&key) {
                    return Err(de::Error::custom("consumption evidence in error envelope"));
                }
                let message = key == "message";
                let seed = Self {
                    event_type: key == "type",
                    content: key == "content",
                };
                if !keys.insert(key) {
                    return Err(de::Error::custom("duplicate key in error envelope"));
                }
                if message {
                    map.next_value::<String>()?;
                } else {
                    map.next_value_seed(seed)?;
                }
            }
            Ok(())
        }

        fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
            if self.content {
                return Err(de::Error::custom("structured content in error envelope"));
            }
            while seq.next_element_seed(Self::default())?.is_some() {}
            Ok(())
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
            if self.event_type
                && (["response.", "message_", "content_block_"]
                    .iter()
                    .any(|prefix| value.starts_with(prefix))
                    || ["_tool_result", "_tool_use"]
                        .iter()
                        .any(|suffix| value.ends_with(suffix)))
            {
                return Err(E::custom("provider event in error envelope"));
            }
            Ok(())
        }

        fn visit_bool<E: de::Error>(self, _: bool) -> Result<(), E> {
            Ok(())
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<(), E> {
            Ok(())
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<(), E> {
            Ok(())
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<(), E> {
            Ok(())
        }
        fn visit_unit<E: de::Error>(self) -> Result<(), E> {
            Ok(())
        }
    }

    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    de::Deserializer::deserialize_map(&mut decoder, EnvelopeValue::default()).is_ok()
        && decoder.end().is_ok()
}

#[cfg(test)]
mod tests {
    use super::{StatusCode, extract_http_cause, non_consumption_envelope, stream_error_cause};
    use crate::{PrimaryFailureCause, PrimaryFailureKind as Kind};

    #[test]
    fn typed_primary_http_cause_preserves_status_and_permanent_detail() {
        for status in [408, 429, 500, 502, 503, 504, 529, 501] {
            let wire = StatusCode::from_u16(status).unwrap();
            assert_eq!(
                extract_http_cause(wire, None),
                PrimaryFailureCause::http(status, Kind::Unknown)
            );
            for (code, kind) in [
                ("invalid_api_key", Kind::Auth),
                ("insufficient_quota", Kind::Quota),
                ("billing_not_active", Kind::Billing),
                ("content_policy_violation", Kind::ContentFilter),
                ("invalid_request_error", Kind::InvalidRequest),
                ("context_length_exceeded", Kind::ContextLength),
            ] {
                assert_eq!(
                    extract_http_cause(wire, Some(&serde_json::json!({"error": {"code": code}}))),
                    PrimaryFailureCause::http(status, kind)
                );
            }
        }
        assert_eq!(
            extract_http_cause(
                StatusCode::UNAUTHORIZED,
                Some(&serde_json::json!({"error": {"code": "nonportable-provider-detail"}}))
            ),
            PrimaryFailureCause::http(401, Kind::Auth)
        );
    }

    #[test]
    fn stream_reason_checks_every_field_without_inventing_an_http_status() {
        let body = serde_json::json!({"error": {
            "status": "RESOURCE_EXHAUSTED", "code": 429,
            "details": [{"reason": "API_KEY_INVALID"}]
        }});
        assert_eq!(
            stream_error_cause(&body),
            Some(PrimaryFailureCause::new(Kind::Auth))
        );
    }

    #[test]
    fn permanent_error_type_takes_priority_over_missing_or_availability_code() {
        for (error_type, code, kind) in [
            ("insufficient_quota", serde_json::Value::Null, Kind::Quota),
            (
                "billing_not_active",
                "unknown-vendor-code".into(),
                Kind::Billing,
            ),
            (
                "insufficient_quota",
                "rate_limit_exceeded".into(),
                Kind::Quota,
            ),
        ] {
            let body = serde_json::json!({"type":"error","error":{"type":error_type,"code":code}});
            assert_eq!(
                extract_http_cause(StatusCode::TOO_MANY_REQUESTS, Some(&body)),
                PrimaryFailureCause::http(429, kind)
            );
            assert_eq!(
                stream_error_cause(&body),
                Some(PrimaryFailureCause::new(kind))
            );
        }
    }

    #[test]
    fn error_envelope_rejects_structured_provider_evidence_at_any_depth() {
        assert!(non_consumption_envelope(
            br#"{"error":{"type":"authentication_error","message":"expired","content":"diagnostic"}}"#
        ));
        for evidence in [
            r#""message":null"#,
            r#""message":{"role":"assistant"}"#,
            r#""content":[]"#,
            r#""content":{}"#,
            r#""tool_use_id":"tool-1""#,
            r#""stop_reason":"end_turn""#,
            r#""type":"web_search_tool_result""#,
            r#""type":"server_tool_use""#,
            r#""candidates":[]"#,
            r#""usageMetadata":{}"#,
        ] {
            let body = format!(r#"{{"error":{{"details":[{{{evidence}}}]}}}}"#);
            assert!(!non_consumption_envelope(body.as_bytes()), "{evidence}");
        }
    }
}
