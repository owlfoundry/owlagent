//! Reverse WebSocket upgrade on a Host-admitted stream, with no dialing or TLS setup.

use std::{future::poll_fn, pin::Pin, time::Duration};

use futures_util::{
    Sink as _, SinkExt as _, StreamExt as _,
    stream::{SplitSink, SplitStream},
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{ErrorResponse, Request, Response},
        http::{HeaderValue, StatusCode, header},
        protocol::WebSocketConfig,
    },
};

use super::{
    Client, Config, TransportError,
    framed::{FirstWrite, Framed, ReadWire, Wire, WriteWire},
};
use crate::protocol::Limits;

const SUBPROTOCOL: &str = "eip.v1";

/// Validate the upgrade on the Host-selected stream, including any outer TLS. The
/// callback receives only a sensitive authorization header. Bind it to this attachment.
///
/// # Errors
/// Rejects an unauthorized, malformed or timed-out upgrade, or invalid carrier configuration.
pub async fn accept<S, F>(
    stream: S,
    config: Config,
    handshake_deadline: Duration,
    authorize: F,
) -> Result<Client, TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    F: FnOnce(&HeaderValue) -> bool + Send + Unpin,
{
    let limits = config.checked()?;
    let size = limits.response.max(limits.frame);
    let options = WebSocketConfig::default()
        .max_frame_size(Some(size))
        .max_message_size(Some(size))
        .write_buffer_size(0)
        .max_write_buffer_size(limits.request.max(limits.frame).saturating_add(1024));
    let mut reverse_credential = None;
    let callback = |request: &Request, mut response: Response| {
        let headers = request.headers();
        let mut protocols = headers.get_all(header::SEC_WEBSOCKET_PROTOCOL).iter();
        let mut credentials = headers.get_all(header::AUTHORIZATION).iter();
        let credential = credentials.next().cloned().filter(|value| {
            value
                .as_bytes()
                .strip_prefix(b"Bearer ")
                .is_some_and(|token| !token.is_empty() && token.iter().all(u8::is_ascii_graphic))
        });
        let allowed = protocols.next().is_some_and(|v| v == SUBPROTOCOL)
            && protocols.next().is_none()
            && credentials.next().is_none()
            && !headers.contains_key(header::COOKIE)
            && !headers.contains_key(header::CONTENT_ENCODING)
            && request.uri().query().is_none()
            && credential.is_some_and(|mut value| {
                value.set_sensitive(true);
                if !authorize(&value) {
                    return false;
                }
                reverse_credential = Some(value);
                true
            });
        if !allowed {
            let mut error = ErrorResponse::new(None);
            *error.status_mut() = StatusCode::UNAUTHORIZED;
            return Err(error);
        }
        response.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(SUBPROTOCOL),
        );
        Ok(response)
    };
    let socket = tokio::time::timeout(
        handshake_deadline,
        accept_hdr_async_with_config(stream, callback, Some(options)),
    )
    .await
    .map_err(|_| TransportError::Rejected)?
    .map_err(|_| TransportError::Rejected)?;
    let (sink, stream) = socket.split();
    Client::new(
        Framed::start(
            Reader { stream, limits },
            Writer(sink),
            config,
            Some(reverse_credential.ok_or(TransportError::Rejected)?),
        )?,
        config,
    )
}

struct Reader<S> {
    stream: SplitStream<WebSocketStream<S>>,
    limits: Limits,
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> ReadWire for Reader<S> {
    async fn read(&mut self) -> Result<Wire, TransportError> {
        match self
            .stream
            .next()
            .await
            .ok_or(TransportError::Disconnected)?
            .map_err(|_| TransportError::Disconnected)?
        {
            Message::Text(text) if text.len() <= self.limits.response => {
                Ok(Wire::Control(text.into()))
            }
            Message::Binary(body) => Ok(Wire::Binary(body)),
            Message::Ping(payload) => Ok(Wire::Ping(payload)),
            Message::Pong(payload) => Ok(Wire::Pong(payload)),
            _ => Err(TransportError::Disconnected),
        }
    }
}

struct Writer<S>(SplitSink<WebSocketStream<S>, Message>);

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> WriteWire for Writer<S> {
    async fn write(
        &mut self,
        packet: Wire,
        begin: &mut FirstWrite<'_>,
    ) -> Result<(), TransportError> {
        let message = match packet {
            Wire::Control(body) => {
                Message::Text(body.try_into().map_err(|_| TransportError::Disconnected)?)
            }
            Wire::Binary(body) => Message::Binary(body),
            Wire::Ping(nonce) => Message::Ping(nonce),
            // The reader already queued the Pong with this payload in Tungstenite. A
            // second explicit send could duplicate it if another poll flushed it first.
            Wire::Pong(_) => {
                return self
                    .0
                    .flush()
                    .await
                    .map_err(|_| TransportError::Disconnected);
            }
        };
        poll_fn(|cx| Pin::new(&mut self.0).poll_ready(cx))
            .await
            .map_err(|_| TransportError::Disconnected)?;
        let mut message = Some(message);
        let mut started = Ok(());
        begin(&mut || {
            started =
                Pin::new(&mut self.0).start_send(message.take().expect("first websocket handoff"));
            true
        })?;
        started.map_err(|_| TransportError::Disconnected)?;
        self.0
            .flush()
            .await
            .map_err(|_| TransportError::Disconnected)
    }
}
