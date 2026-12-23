use std::{collections::BTreeSet, sync::Arc};

use bytes::{Bytes, BytesMut};
use owlagent_core::SafeFailure;
use reqwest::{
    Client, Request, Response, StatusCode,
    header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
};

use serde::de;
use serde_json::Value;

use crate::{
    CancellationToken, DispatchError, DispatchFailure, DispatchRequest, PreparedModelRequest,
    projection::{is_protected_header, projection_failure},
    stream::protocol,
};

use super::{
    auth::{AuthSource, ScopedHeaders},
    endpoint::{BoundEndpoint, EndpointPolicy, IoScope, scoped_client},
    replay::ReplayAttempt,
    sse::SseReader,
};

#[cfg(feature = "oauth")]
use super::unauthorized::Unauthorized;

pub(super) struct SseConnection {
    pub endpoint: BoundEndpoint,
    pub auth: Arc<dyn AuthSource>,
    client: Client,
}

pub(super) enum SseResponse {
    Stream(Box<SseReader>),
    Rejected(Response),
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
            client: scoped_client(policy, crate::Transport::Http)?,
        })
    }

    pub(super) async fn send(
        &self,
        dispatch: &DispatchRequest,
        body: &Value,
        owned: &HeaderMap,
        attempt: &mut ReplayAttempt,
        validate: impl FnOnce(&ScopedHeaders) -> Result<(), DispatchError>,
        before_create: Option<impl FnOnce() -> Result<(), SafeFailure>>,
    ) -> Result<SseResponse, DispatchError> {
        let auth = attempt
            .authorize(&self.endpoint, dispatch, self.auth.as_ref())
            .await?;
        validate(&auth)?;
        let headers = headers(&dispatch.prepared, &auth, owned)?;
        let body = serde_json::to_vec(body)
            .map_err(|_| before_send(projection_failure("provider_request_invalid")))?;
        let request = sse_request(&self.client, &self.endpoint, headers, body)?;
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
        #[cfg(feature = "oauth")]
        if status == StatusCode::UNAUTHORIZED
            && let Some(ticket) = auth.recovery
        {
            return Unauthorized::read(
                response,
                self.endpoint.limits.error_bytes,
                attempt,
                replayable_body,
                ticket,
                &auth.headers,
                &self.endpoint.target.origin.api_family,
            )
            .await
            .map(SseResponse::Unauthorized);
        }
        if status != StatusCode::OK {
            return Ok(SseResponse::Rejected(response));
        }
        if !is_sse(&response) {
            return Err(after_send(protocol("provider_sse_content_type")));
        }
        Ok(SseResponse::Stream(Box::new(SseReader::new(
            response,
            attempt.io.clone(),
            self.endpoint.limits,
        ))))
    }
}

pub(super) fn before_send(failure: SafeFailure) -> DispatchError {
    DispatchError {
        failure: Box::new(failure),
        disposition: DispatchFailure::NeverStarted,
    }
}

pub(super) fn after_send(failure: SafeFailure) -> DispatchError {
    DispatchError {
        failure: Box::new(failure),
        disposition: DispatchFailure::Uncertain,
    }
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
        .post(endpoint.target.url.clone())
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
        client
            .execute(request)
            .await
            .map_err(|_| after_send(protocol("provider_http_io")))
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

pub(super) fn is_sse(response: &Response) -> bool {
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

pub(super) async fn read_error(
    mut response: Response,
    limit: usize,
    io: &IoScope,
) -> Result<Bytes, SafeFailure> {
    let mut body = BytesMut::new();
    while let Some(chunk) = io
        .run(response.chunk())
        .await?
        .map_err(|_| protocol("provider_http_io"))?
    {
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err(protocol("provider_error_limit"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body.freeze())
}

/// A non-consumption proof must be a complete object without ambiguous keys or evidence.
pub(super) fn non_consumption_envelope(bytes: &[u8]) -> bool {
    struct EnvelopeValue {
        event_type: bool,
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
            let mut keys = BTreeSet::new();
            while let Some(key) = map.next_key::<String>()? {
                if matches!(
                    key.as_str(),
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
                        | "content_block"
                ) {
                    return Err(de::Error::custom("consumption evidence in error envelope"));
                }
                let event_type = key == "type";
                if !keys.insert(key) {
                    return Err(de::Error::custom("duplicate key in error envelope"));
                }
                map.next_value_seed(Self { event_type })?;
            }
            Ok(())
        }

        fn visit_seq<S: de::SeqAccess<'de>>(self, mut seq: S) -> Result<(), S::Error> {
            while seq.next_element_seed(Self { event_type: false })?.is_some() {}
            Ok(())
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
            if self.event_type
                && ["response.", "message_", "content_block_"]
                    .iter()
                    .any(|prefix| value.starts_with(prefix))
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
    de::Deserializer::deserialize_map(&mut decoder, EnvelopeValue { event_type: false }).is_ok()
        && decoder.end().is_ok()
}
