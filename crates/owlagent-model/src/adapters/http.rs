use bytes::{Bytes, BytesMut};
use owlagent_core::SafeFailure;
use reqwest::{
    Client, Request, Response,
    header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
};

use crate::{
    CancellationToken, DispatchError, DispatchFailure, DispatchRequest, PreparedModelRequest,
    projection::{is_protected_header, projection_failure},
    stream::protocol,
};

use super::{
    auth::{AuthSource, ScopedHeaders},
    endpoint::{BoundEndpoint, IoScope},
};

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

pub(super) fn sse_request(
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

pub(super) async fn execute_create(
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
