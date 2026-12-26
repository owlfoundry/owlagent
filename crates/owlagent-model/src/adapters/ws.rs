use std::{
    error::Error,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::{SinkExt, StreamExt};
use owlagent_core::SafeFailure;
use reqwest::{
    Client, Response, StatusCode, Upgraded,
    header::{CONNECTION, HeaderMap, UPGRADE},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Error as WsError, Message, Utf8Bytes,
        error::ProtocolError,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};

use super::endpoint::{BoundEndpoint, IoScope, address_denied, is_address_denied};
use super::http::{ReadFailure, after_send, before_send, extract_http_cause, transport_cause};
use crate::{
    CancellationToken, DispatchDisposition, DispatchError, DispatchRequest, PrimaryFailureCause,
    PrimaryFailureKind, projection::projection_failure, stream::protocol,
};

pub(super) type Socket = WebSocketStream<Upgraded>;

#[derive(Clone, Eq, PartialEq)]
pub(super) struct SocketKey {
    pub(super) credential_scope: String,
    pub(super) credential_revision: String,
    pub(super) session: [u8; 32],
}

#[derive(Default)]
pub(super) struct WsLane(Mutex<LaneState>);

#[derive(Default)]
struct LaneState {
    owned: bool,
    idle: Option<(SocketKey, Socket, String)>,
}

pub(super) struct WsLease {
    lane: Arc<WsLane>,
    key: SocketKey,
    socket: Option<Socket>,
    previous_response: Option<String>,
    completed_response: Option<String>,
    accepted_terminal: Arc<AtomicBool>,
    cancel: CancellationToken,
}

impl WsLane {
    pub(super) fn checkout(
        self: &Arc<Self>,
        key: SocketKey,
        cancel: CancellationToken,
    ) -> Result<WsLease, DispatchError> {
        let mut slot = self.0.lock().expect("no user code or awaits in lane lock");
        if slot.owned {
            return Err(handshake_unavailable());
        }
        slot.owned = true;
        let (socket, previous_response) = slot
            .idle
            .take()
            .filter(|(previous, _, _)| *previous == key)
            .map_or((None, None), |(_, socket, id)| (Some(socket), Some(id)));
        Ok(WsLease {
            lane: self.clone(),
            key,
            socket,
            previous_response,
            completed_response: None,
            accepted_terminal: Arc::new(AtomicBool::new(false)),
            cancel,
        })
    }
}

impl Drop for WsLease {
    fn drop(&mut self) {
        let mut slot = self
            .lane
            .0
            .lock()
            .expect("no user code or awaits in lane lock");
        slot.owned = false;
        if self.accepted_terminal.load(Ordering::Relaxed)
            && !self.cancel.is_cancelled()
            && let Some(id) = self.completed_response.take()
        {
            slot.idle = self
                .socket
                .take()
                .map(|socket| (self.key.clone(), socket, id));
        }
    }
}

impl WsLease {
    pub(super) async fn connect(
        &mut self,
        client: &Client,
        endpoint: &BoundEndpoint,
        headers: HeaderMap,
        io: &IoScope,
        #[cfg(feature = "oauth")] oauth_replay: Option<bool>,
    ) -> Result<(), DispatchError> {
        if self.socket.is_some() {
            return Ok(());
        }
        self.socket = Some(
            upgrade_socket(
                client,
                endpoint,
                headers,
                io,
                #[cfg(feature = "oauth")]
                oauth_replay,
            )
            .await?,
        );
        Ok(())
    }

    pub(super) async fn send(
        &mut self,
        dispatch: &DispatchRequest,
        body: String,
        io: &IoScope,
        before_create: impl FnOnce() -> Result<(), SafeFailure>,
    ) -> Result<(), DispatchError> {
        let socket = self.socket.as_mut().expect("connected before create");
        io.run(async {
            before_create().map_err(before_send)?;
            dispatch.mark_dispatch_possible();
            socket
                .send(Message::Text(body.into()))
                .await
                .map_err(|error| {
                    after_send(protocol("provider_websocket_send_io")).with_cause(ws_cause(&error))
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

    pub(super) async fn next_text(
        &mut self,
        io: &IoScope,
    ) -> Result<Option<Utf8Bytes>, ReadFailure> {
        let socket = self.socket.as_mut().expect("connected before read");
        loop {
            match io.run(socket.next()).await? {
                Some(Ok(Message::Text(value))) => return Ok(Some(value)),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
                Some(Ok(Message::Close(_))) | None => return Ok(None),
                Some(Err(error)) => {
                    return Err(ReadFailure {
                        failure: protocol("provider_websocket_read_io"),
                        cause: ws_cause(&error),
                    });
                }
                Some(Ok(_)) => return Err(protocol("provider_websocket_read_io").into()),
            }
        }
    }

    pub(super) fn completion_ack(&self) -> impl FnOnce() + Send + 'static {
        let accepted_terminal = self.accepted_terminal.clone();
        move || accepted_terminal.store(true, Ordering::Relaxed)
    }

    pub(super) fn previous_response(&self) -> Option<&str> {
        self.previous_response.as_deref()
    }

    pub(super) fn completed(&mut self, id: &str) {
        self.completed_response = Some(id.into());
    }
}

fn ws_cause(error: &WsError) -> Option<PrimaryFailureCause> {
    use PrimaryFailureKind as Kind;
    use std::io::ErrorKind as Io;
    Some(PrimaryFailureCause::new(match error {
        WsError::ConnectionClosed
        | WsError::AlreadyClosed
        | WsError::Protocol(ProtocolError::ResetWithoutClosingHandshake) => Kind::Closed,
        WsError::Io(error) => match error.kind() {
            Io::ConnectionAborted | Io::ConnectionReset | Io::NotConnected | Io::UnexpectedEof => {
                Kind::Closed
            }
            Io::TimedOut => Kind::Timeout,
            _ => Kind::ReadWrite,
        },
        _ => return None,
    }))
}

pub(super) async fn upgrade_socket(
    client: &Client,
    endpoint: &BoundEndpoint,
    headers: HeaderMap,
    io: &IoScope,
    #[cfg(feature = "oauth")] oauth_replay: Option<bool>,
) -> Result<Socket, DispatchError> {
    let key = generate_key();
    let request = client
        .get(endpoint.target.url.clone())
        .headers(headers)
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", &key)
        .build()
        .map_err(|_| before_send(projection_failure("provider_request_invalid")))?;
    let response = io
        .run(client.execute(request))
        .await
        .map_err(before_send)?
        .map_err(|err| {
            if is_address_denied(&err) {
                return before_send(address_denied());
            }
            let failure = if !endpoint.via_proxy() && connection_refused(&err) {
                handshake_unavailable()
            } else {
                before_send(protocol("provider_websocket_handshake_io"))
            };
            failure.with_cause(transport_cause(&err))
        })?;
    let status = response.status();
    if matches!(
        status,
        StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
            | StatusCode::UPGRADE_REQUIRED
            | StatusCode::NOT_IMPLEMENTED
    ) {
        return Err(handshake_unavailable().with_cause(Some(extract_http_cause(status, None))));
    }
    #[cfg(feature = "oauth")]
    if status == StatusCode::UNAUTHORIZED
        && let Some(replayable) = oauth_replay
    {
        return Err(DispatchError {
            cause: Some(extract_http_cause(status, None)),
            failure: Box::new(crate::oauth::OAuthError::Reauthenticate.into()),
            disposition: if replayable {
                DispatchDisposition::ReplayableNeverStarted
            } else {
                DispatchDisposition::NeverStarted
            },
        });
    }
    if !valid_handshake(&response, &key) {
        return Err(
            before_send(protocol("provider_websocket_handshake_rejected"))
                .with_cause(Some(extract_http_cause(status, None))),
        );
    }
    let upgraded = io
        .run(response.upgrade())
        .await
        .map_err(before_send)?
        .map_err(|error| {
            before_send(protocol("provider_websocket_upgrade_io"))
                .with_cause(transport_cause(&error))
        })?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(endpoint.limits.event_bytes))
        .max_frame_size(Some(endpoint.limits.event_bytes));
    Ok(WebSocketStream::from_raw_socket(upgraded, Role::Client, Some(config)).await)
}

fn handshake_unavailable() -> DispatchError {
    DispatchError {
        cause: None,
        failure: Box::new(protocol("provider_websocket_unavailable")),
        disposition: DispatchDisposition::ReplayableUnavailable,
    }
}

fn connection_refused(error: &reqwest::Error) -> bool {
    if !error.is_connect() {
        return false;
    }
    let mut source = error.source();
    while let Some(error) = source {
        if error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::ConnectionRefused)
        {
            return true;
        }
        source = error.source();
    }
    false
}

fn valid_handshake(response: &Response, key: &str) -> bool {
    let headers = response.headers();
    let mut accept = headers.get_all("sec-websocket-accept").iter();
    response.status() == StatusCode::SWITCHING_PROTOCOLS
        && tokens(headers, "connection", "upgrade")
        && tokens(headers, "upgrade", "websocket")
        && accept
            .next()
            .is_some_and(|value| value.as_bytes() == derive_accept_key(key.as_bytes()).as_bytes())
        && accept.next().is_none()
        && !headers.contains_key("sec-websocket-extensions")
        && !headers.contains_key("sec-websocket-protocol")
}

fn tokens(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    let mut found = false;
    for value in headers.get_all(name) {
        let Ok(value) = value.to_str() else {
            return false;
        };
        for token in value.split(',').map(str::trim) {
            if reqwest::header::HeaderName::from_bytes(token.as_bytes()).is_err() {
                return false;
            }
            found |= token.eq_ignore_ascii_case(expected);
        }
    }
    found
}
