//! Host admission and ordered UTF-8 messages for a Device's reverse CDP tunnel.

use std::{
    any::Any,
    future::poll_fn,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::{BufMut as _, Bytes, BytesMut};
use futures_util::{Sink, SinkExt as _, Stream, StreamExt as _};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, oneshot, watch},
    time::{self, Instant},
};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        self, Message,
        handshake::server::{ErrorResponse, Request, Response},
        http::{HeaderValue, StatusCode, header},
        protocol::{CloseFrame, WebSocketConfig, frame::coding::CloseCode},
    },
};

use crate::{
    session::{Device, DeviceIdentity},
    transport::TransportError,
};

const PROTOCOL: &str = "a13n.cdp.v1";
const TOKEN_HEADER: &str = "x-a13n-tunnel-token";
const CHUNK: usize = 262_143;
const MAX_MESSAGE: usize = 32 * 1024 * 1024;
const PONG: Duration = Duration::from_secs(20);
const WRITE: Duration = Duration::from_secs(10);
const MESSAGE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowserMode {
    Attach,
    Managed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowserStop {
    Disconnect,
    Stop,
}

pub struct BrowserState(Value, Arc<Registry>);

impl BrowserState {
    #[must_use]
    pub fn descriptor(&self) -> &Value {
        &self.0
    }

    /// Original slot of a retained resumable attachment, for observation only.
    #[must_use]
    pub fn retained_slot(&self) -> Option<&str> {
        self.0["retained_slot"].as_str()
    }

    fn slot(&self) -> &str {
        self.0["slot"].as_str().expect("validated browser slot")
    }
    fn phase(&self) -> &str {
        self.0["phase"].as_str().expect("validated browser phase")
    }
    fn retained_disconnect(&self) -> bool {
        self.phase() == "disconnected" && self.retained_slot().is_some()
    }
    fn idle(&self) -> bool {
        matches!(self.phase(), "idle" | "stopped" | "failed")
            || self.phase() == "disconnected" && !self.retained_disconnect()
    }
}

struct Claim {
    slot: String,
    mode: Value,
    token: String,
    inbound: Option<oneshot::Sender<Tunnel>>,
    revoked: watch::Sender<bool>,
}

#[derive(Default)]
pub(crate) struct Registry(Mutex<Option<Claim>>);

impl Registry {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Claim>> {
        self.0.lock().expect("EIP browser slot")
    }

    fn token(&self) -> Option<String> {
        self.lock().as_ref().map(|claim| claim.token.clone())
    }

    fn clear(&self, token: &str, revoke: bool) {
        let mut current = self.lock();
        if current.as_ref().is_some_and(|claim| claim.token == token)
            && let Some(claim) = current.take()
            && revoke
        {
            claim.revoked.send_replace(true);
        }
    }

    fn reconcile(&self, token: &str, state: &BrowserState) {
        let mut current = self.lock();
        if current.as_ref().is_some_and(|claim| {
            claim.token == token
                && (claim.slot != state.slot()
                    || claim.mode != state.0["mode"]
                    || state.idle()
                    || state.phase() == "stopping")
        }) && let Some(claim) = current.take()
        {
            claim.revoked.send_replace(true);
        }
    }
}

/// Host capability for the browser slot of one admitted reverse EIP attachment.
#[derive(Clone)]
pub struct BrowserSlot {
    device: Device,
    registry: Arc<Registry>,
}

impl Device {
    /// # Errors
    /// Browser methods require the Device's authenticated reverse WebSocket carrier.
    pub fn browser(&self) -> Result<BrowserSlot, TransportError> {
        let attachment = self
            .client
            .reverse_attachment()
            .ok_or(TransportError::Attachment)?;
        if *attachment.stopped.borrow() {
            return Err(TransportError::Attachment);
        }
        Ok(BrowserSlot {
            device: self.clone(),
            registry: self.browser_registry.clone(),
        })
    }
}

impl BrowserSlot {
    async fn call(&self, name: &str, mut params: Value) -> Result<BrowserState, TransportError> {
        let DeviceIdentity { id, generation } = self.device.identity();
        params["expected_device_id"] = json!(id);
        params["expected_generation"] = json!(generation);
        let claim = self.registry.token();
        let result = self.device.device_call(name, params).await?;
        if !self.device.matches_result(&result) {
            return Err(crate::session::invalid());
        }
        let state = BrowserState(result, self.registry.clone());
        if let Some(token) = claim {
            self.registry.reconcile(&token, &state);
        }
        Ok(state)
    }

    fn verify(&self, state: &BrowserState) -> Result<(), TransportError> {
        if Arc::ptr_eq(&self.registry, &state.1) && self.device.matches_result(&state.0) {
            Ok(())
        } else {
            Err(TransportError::Attachment)
        }
    }

    /// # Errors
    /// Reports a failed or mismatched observation of the current slot, including idle slots.
    pub async fn describe(&self) -> Result<BrowserState, TransportError> {
        self.call("browser.describe", json!({})).await
    }

    /// # Errors
    /// Rejects a stale slot, conflicting active mode or incompatible result.
    pub async fn prepare(
        &self,
        expected: &BrowserState,
        mode: Option<BrowserMode>,
    ) -> Result<BrowserState, TransportError> {
        self.verify(expected)?;
        if !expected.idle() && mode.is_some_and(|mode| json!(mode) != expected.0["mode"]) {
            return Err(TransportError::Attachment);
        }
        let state = self
            .call(
                "browser.prepare",
                json!({"expected_slot": expected.slot(), "mode": mode}),
            )
            .await?;
        if expected.idle() == (state.slot() == expected.slot())
            || mode.is_some_and(|mode| json!(mode) != state.0["mode"])
        {
            return Err(crate::session::invalid());
        }
        Ok(state)
    }

    /// # Errors
    /// Rejects an invalid slot or failed disconnect/stop; Envd owns the native browser process.
    pub async fn stop(
        &self,
        expected: &BrowserState,
        action: BrowserStop,
    ) -> Result<BrowserState, TransportError> {
        self.verify(expected)?;
        let state = self
            .call(
                "browser.stop",
                json!({"expected_slot": expected.slot(), "action": action}),
            )
            .await?;
        if state.slot() != expected.slot() {
            return Err(crate::session::invalid());
        }
        Ok(state)
    }

    /// Revoke tunnel admission and close the associated socket without affecting EIP Sessions.
    pub fn revoke(&self) {
        if let Some(claim) = self.registry.lock().take() {
            claim.revoked.send_replace(true);
        }
    }

    /// Register one opaque token before sending the sole `browser.open_cdp` operation. Delivery
    /// requires an accepted socket and authoritative acknowledgement in either order.
    ///
    /// # Errors
    /// Rejects an already claimed or non-prepared slot, invalid acknowledgement or late upgrade.
    pub async fn open(&self, prepared: &BrowserState) -> Result<Tunnel, TransportError> {
        self.verify(prepared)?;
        if prepared.phase() != "prepared" {
            return Err(TransportError::Attachment);
        }
        self.open_claim(prepared, None).await
    }

    /// Claim a prepared browser or reconnect a retained local browser with a fresh tunnel token.
    ///
    /// # Errors
    /// Rejects an invalid key, stale slot, unretained disconnect or failed native binding.
    pub async fn open_resumable(
        &self,
        state: &BrowserState,
        continuity_key: &str,
    ) -> Result<Tunnel, TransportError> {
        self.verify(state)?;
        if !(1..=256).contains(&continuity_key.len())
            || !continuity_key
                .bytes()
                .all(|byte| (0x21..=0x7e).contains(&byte))
            || !(state.phase() == "prepared" || state.retained_disconnect())
        {
            return Err(TransportError::Attachment);
        }
        self.open_claim(state, Some(continuity_key)).await
    }

    async fn open_claim(
        &self,
        expected: &BrowserState,
        continuity_key: Option<&str>,
    ) -> Result<Tunnel, TransportError> {
        let mut attachment = self
            .device
            .client
            .reverse_attachment()
            .ok_or(TransportError::Attachment)?;
        let slot = expected.slot();
        let token = uuid::Uuid::new_v4().to_string();
        let (accept, inbound) = oneshot::channel();
        let (revoked, mut revocation) = watch::channel(false);
        {
            let mut claim = self.registry.lock();
            if claim.is_some() || *attachment.stopped.borrow() {
                return Err(TransportError::Attachment);
            }
            *claim = Some(Claim {
                slot: slot.to_owned(),
                mode: expected.0["mode"].clone(),
                token: token.clone(),
                inbound: Some(accept),
                revoked,
            });
        }
        let mut guard = Admission {
            registry: &self.registry,
            token: Some(&token),
        };
        let native = async {
            let mut params = json!({"expected_slot": slot, "tunnel_token": token});
            let method = if let Some(key) = continuity_key {
                params["continuity_key"] = json!(key);
                "browser.open_resumable_cdp"
            } else {
                "browser.open_cdp"
            };
            // Keep time for state reconciliation within the opening window, even when the
            // carrier's configured control deadline is as long as the window itself.
            let reply = time::timeout(WRITE, self.call(method, params)).await;
            let (opening, reconciled) = match reply {
                Ok(Ok(state)) => (state, false),
                Ok(Err(TransportError::Disconnected | TransportError::InvalidResponse(_)))
                | Err(_) => (self.describe().await?, true),
                Ok(Err(error)) => return Err(error),
            };
            if opening.slot() != slot
                || !(opening.phase() == "opening" || reconciled && opening.phase() == "connected")
                || opening.0["mode"] != expected.0["mode"]
                || expected
                    .retained_slot()
                    .is_some_and(|slot| opening.retained_slot() != Some(slot))
            {
                return Err(crate::session::invalid());
            }
            inbound.await.map_err(|_| TransportError::Disconnected)
        };
        let outcome = tokio::select! {
            biased;
            _ = attachment.stopped.wait_for(|stopped| *stopped) => return Err(TransportError::Disconnected),
            _ = revocation.wait_for(|revoked| *revoked) => return Err(TransportError::Rejected),
            result = time::timeout(MESSAGE, native) => result.map_err(|_| TransportError::Disconnected)??,
        };
        // Linearize publication against slot replacement and explicit revocation.
        let current = self.registry.lock();
        if *attachment.stopped.borrow()
            || outcome.send.is_closed()
            || current.as_ref().is_none_or(|claim| {
                claim.token != token || claim.inbound.is_some() || *claim.revoked.borrow()
            })
        {
            return Err(TransportError::Rejected);
        }
        guard.token = None;
        Ok(outcome)
    }

    /// Accept a separate, Host-routed reverse tunnel stream after TLS (if applicable). The
    /// upgrade must use the credential from this exact EIP attachment and consume its token.
    ///
    /// # Errors
    /// Rejects an unauthorized, malformed, duplicate or late upgrade.
    pub async fn accept<S>(&self, stream: S) -> Result<(), TransportError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let mut attachment = self
            .device
            .client
            .reverse_attachment()
            .ok_or(TransportError::Attachment)?;
        let mut admission = None;
        let callback = |request: &Request, mut response: Response| {
            let headers = request.headers();
            let single = |name| {
                let mut values = headers.get_all(name).iter();
                let value = values.next()?;
                values.next().is_none().then_some(value)
            };
            let token = single(TOKEN_HEADER).and_then(|v| v.to_str().ok());
            let authorized = request.uri().query().is_none()
                && !headers.contains_key(header::SEC_WEBSOCKET_EXTENSIONS)
                && !headers.contains_key(header::COOKIE)
                && !headers.contains_key(header::CONTENT_ENCODING)
                && !*attachment.stopped.borrow()
                && single("authorization") == Some(&attachment.credential)
                && single("sec-websocket-protocol").is_some_and(|v| v == PROTOCOL);
            if authorized {
                let mut state = self.registry.lock();
                if let Some(claim) = state.as_mut()
                    && token == Some(claim.token.as_str())
                    && !*claim.revoked.borrow()
                    && let Some(inbound) = claim.inbound.take()
                {
                    admission = Some((inbound, claim.revoked.subscribe(), claim.token.clone()));
                    response.headers_mut().insert(
                        header::SEC_WEBSOCKET_PROTOCOL,
                        HeaderValue::from_static(PROTOCOL),
                    );
                    return Ok(response);
                }
            }
            let mut error = ErrorResponse::new(None);
            *error.status_mut() = StatusCode::UNAUTHORIZED;
            Err(error)
        };
        let options = WebSocketConfig::default()
            .max_frame_size(Some(CHUNK + 1))
            .max_message_size(Some(CHUNK + 1))
            .write_buffer_size(0)
            .max_write_buffer_size(CHUNK + 1024);
        // Clone the changed receiver; authentication borrows the sensitive credential only.
        let mut stopped = attachment.stopped.clone();
        let socket = tokio::select! {
            biased;
            _ = stopped.wait_for(|lost| *lost) => return Err(TransportError::Disconnected),
            result = time::timeout(WRITE, accept_hdr_async_with_config(stream, callback, Some(options))) => {
                result.map_err(|_| TransportError::Rejected)?.map_err(|_| TransportError::Rejected)?
            }
        };
        let (inbound, mut revoked, token) = admission.ok_or(TransportError::Rejected)?;
        if *revoked.borrow() || *attachment.stopped.borrow() {
            return Err(TransportError::Rejected);
        }
        let (writer, reader) = socket.split();
        let (send, outgoing) = mpsc::channel(1);
        let (reads, receive) = mpsc::channel(1);
        let (closed, mut caller_closed) = watch::channel(false);
        let client = Tunnel {
            send,
            receive: tokio::sync::Mutex::new(receive),
            closed,
        };
        if inbound.send(client).is_err() {
            return Err(TransportError::Rejected);
        }
        let registry = self.registry.clone();
        tokio::spawn(async move {
            let (pongs, flush) = mpsc::channel(1);
            let mut writer = writer;
            let cut = [
                caller_closed.clone(),
                revoked.clone(),
                attachment.stopped.clone(),
            ];
            let end = tokio::select! {
                biased;
                _ = attachment.stopped.wait_for(|lost| *lost) => CloseCode::Policy,
                _ = revoked.wait_for(|revoked| *revoked) => CloseCode::Policy,
                _ = caller_closed.wait_for(|closed| *closed) => CloseCode::Normal,
                code = receive_messages(reader, reads, pongs) => code,
                code = send_messages(&mut writer, outgoing, flush, &cut) => code,
            };
            registry.clear(&token, false);
            let close = Message::Close(Some(CloseFrame {
                code: end,
                reason: "".into(),
            }));
            let _ = time::timeout(WRITE, writer.send(close)).await;
        });
        Ok(())
    }
}

struct Admission<'a> {
    registry: &'a Registry,
    token: Option<&'a str>,
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Some(token) = self.token {
            self.registry.clear(token, true);
        }
    }
}

type Rejection = Box<dyn Any + Send>;
type WriteResult = Result<Result<(), Rejection>, TransportError>;
type SendGuard =
    Box<dyn FnOnce(&mut dyn FnMut() -> Result<(), TransportError>) -> Option<Rejection> + Send>;

struct Outgoing(Bytes, SendGuard, oneshot::Sender<WriteResult>);

/// A message-oriented CDP channel. Neither EIP Sessions nor browser process ownership transfer.
pub struct Tunnel {
    send: mpsc::Sender<Outgoing>,
    receive: tokio::sync::Mutex<mpsc::Receiver<Bytes>>,
    closed: watch::Sender<bool>,
}

impl Tunnel {
    /// # Errors
    /// Rejects an empty, oversized or non-UTF-8 message, or an incomplete delivery.
    pub async fn send(&self, message: Bytes) -> Result<(), TransportError> {
        match self
            .send_guarded(message, |write| {
                let _ = write();
                Ok::<_, std::convert::Infallible>(())
            })
            .await?
        {
            Ok(()) => Ok(()),
            Err(never) => match never {},
        }
    }

    /// Call `guard` once at the first fragment's synchronous write boundary. The guard
    /// must perform the supplied write synchronously or reject without calling it.
    /// Returning an admission error without writing does not close the tunnel. The write
    /// callback returns `TransportError::NotAdmitted` if close or revoke wins before the first fragment.
    ///
    /// # Errors
    /// The outer result reports invalid messages and transport failures. The inner
    /// result preserves the caller's pre-write rejection unchanged.
    pub async fn send_guarded<E: Send + 'static>(
        &self,
        message: Bytes,
        guard: impl FnOnce(&mut dyn FnMut() -> Result<(), TransportError>) -> Result<(), E>
        + Send
        + 'static,
    ) -> Result<Result<(), E>, TransportError> {
        if *self.closed.borrow() {
            return Err(TransportError::Disconnected);
        }
        if message.is_empty()
            || message.len() > MAX_MESSAGE
            || std::str::from_utf8(&message).is_err()
        {
            return Err(TransportError::Transfer);
        }
        let (done, result) = oneshot::channel();
        let guard = Box::new(
            move |write: &mut dyn FnMut() -> Result<(), TransportError>| {
                guard(write).err().map(|error| Box::new(error) as Rejection)
            },
        );
        self.send
            .send(Outgoing(message, guard, done))
            .await
            .map_err(|_| TransportError::Disconnected)?;
        match result.await.map_err(|_| TransportError::Disconnected)?? {
            Ok(()) => Ok(Ok(())),
            Err(error) => error
                .downcast::<E>()
                .map(|error| Err(*error))
                .map_err(|_| TransportError::Rejected),
        }
    }

    /// Receive a complete UTF-8 message. `None` means the tunnel has closed.
    pub async fn receive(&self) -> Option<Bytes> {
        let mut closed = self.closed.subscribe();
        let receive = async { self.receive.lock().await.recv().await };
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => None,
            message = receive => message,
        }
    }

    /// Close only this tunnel. Does not revoke a later claim or close the Device.
    pub fn close(&self) {
        self.closed
            .send_if_modified(|closed| !std::mem::replace(closed, true));
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.close();
    }
}

async fn receive_messages(
    mut socket: impl Stream<Item = Result<Message, tungstenite::Error>> + Unpin,
    messages: mpsc::Sender<Bytes>,
    pongs: mpsc::Sender<Instant>,
) -> CloseCode {
    let mut pending = None::<(Instant, Bytes, Option<Vec<u8>>)>;
    loop {
        let next = if let Some((until, ..)) = &pending {
            let Ok(next) = time::timeout_at(*until, socket.next()).await else {
                return CloseCode::Error;
            };
            next
        } else {
            socket.next().await
        };
        match next {
            Some(Ok(Message::Binary(body))) => {
                let Some((&flag, payload)) = body.split_first() else {
                    return CloseCode::Protocol;
                };
                if flag > 1
                    || payload.is_empty()
                    || payload.len() > CHUNK
                    || flag == 0 && payload.len() != CHUNK
                {
                    return CloseCode::Protocol;
                }
                let end = flag == 1;
                let message = if let Some((_, first, aggregate)) = &mut pending {
                    let current = aggregate.as_ref().map_or(first.len(), Vec::len);
                    let needed = current + payload.len();
                    if needed > MAX_MESSAGE {
                        return CloseCode::Size;
                    }
                    let buffer = aggregate.get_or_insert_with(|| {
                        let mut buffer = Vec::with_capacity(needed);
                        buffer.extend_from_slice(first);
                        *first = Bytes::new();
                        buffer
                    });
                    if needed > buffer.capacity() {
                        let capacity = (buffer.capacity() * 2).max(needed).min(MAX_MESSAGE);
                        buffer.reserve_exact(capacity - buffer.len());
                    }
                    buffer.extend_from_slice(payload);
                    if !end {
                        continue;
                    }
                    Bytes::from(
                        pending
                            .take()
                            .and_then(|(_, _, buffer)| buffer)
                            .expect("pending CDP message"),
                    )
                } else if end {
                    body.slice(1..)
                } else {
                    pending = Some((Instant::now() + MESSAGE, body.slice(1..), None));
                    continue;
                };
                if std::str::from_utf8(&message).is_err() {
                    return CloseCode::Invalid;
                }
                if !matches!(
                    time::timeout(WRITE, messages.send(message)).await,
                    Ok(Ok(()))
                ) {
                    return CloseCode::Error;
                }
            }
            Some(Ok(Message::Ping(_))) => {
                let _ = pongs.try_send(Instant::now() + PONG);
            }
            Some(Ok(Message::Pong(_))) => (),
            Some(Ok(Message::Close(_))) | None => return CloseCode::Normal,
            Some(Err(tungstenite::Error::Capacity(_))) => return CloseCode::Size,
            _ => return CloseCode::Protocol,
        }
    }
}

async fn send_messages(
    socket: &mut (impl Sink<Message, Error = tungstenite::Error> + Unpin),
    mut messages: mpsc::Receiver<Outgoing>,
    mut pongs: mpsc::Receiver<Instant>,
    cut: &[watch::Receiver<bool>; 3],
) -> CloseCode {
    loop {
        let Outgoing(message, guard, mut done) = tokio::select! {
            biased;
            Some(deadline) = pongs.recv() => {
                if !matches!(time::timeout_at(deadline.min(Instant::now() + WRITE), socket.flush()).await, Ok(Ok(()))) { return CloseCode::Error; }
                continue;
            }
            item = messages.recv() => match item { Some(item) => item, None => return CloseCode::Normal },
        };
        let until = Instant::now() + MESSAGE;
        let mut chunks = message.chunks(CHUNK).peekable();
        let first = chunks.next().expect("nonempty CDP message");
        let mut first = Some(fragment(first, chunks.peek().is_none()));
        let deadline = until.min(Instant::now() + WRITE);
        let ready = time::timeout_at(
            deadline,
            poll_fn(|cx| Pin::new(&mut *socket).poll_ready(cx)),
        );
        tokio::select! {
            biased;
            () = done.closed() => continue,
            result = ready => if !matches!(result, Ok(Ok(()))) { return CloseCode::Error; },
        }
        let mut started = None;
        let mut stopped = false;
        let rejection = guard(&mut || {
            let frame = first.take().ok_or(TransportError::Transfer)?;
            // Linearize the first write with close/revoke without holding watch
            // guards while the caller can itself close or revoke the tunnel.
            let states = cut.each_ref().map(watch::Receiver::borrow);
            if states.iter().any(|closed| **closed) {
                stopped = true;
                return Err(TransportError::NotAdmitted);
            }
            let result = Pin::new(&mut *socket)
                .start_send(frame)
                .map_err(|_| TransportError::Disconnected);
            started = Some(result.is_ok());
            result
        });
        if stopped {
            return CloseCode::Normal;
        }
        match started {
            None => {
                let _ = done
                    .send(rejection.map_or(Err(TransportError::Rejected), |error| Ok(Err(error))));
                continue;
            }
            Some(false) => return CloseCode::Error,
            Some(true) => (),
        }
        if !matches!(time::timeout_at(deadline, socket.flush()).await, Ok(Ok(()))) {
            return CloseCode::Error;
        }
        while let Some(chunk) = chunks.next() {
            if !matches!(
                time::timeout_at(
                    until.min(Instant::now() + WRITE),
                    socket.send(fragment(chunk, chunks.peek().is_none()))
                )
                .await,
                Ok(Ok(()))
            ) {
                return CloseCode::Error;
            }
        }
        let _ = done.send(Ok(Ok(())));
    }
}

fn fragment(chunk: &[u8], end: bool) -> Message {
    let mut body = BytesMut::with_capacity(chunk.len() + 1);
    body.put_u8(u8::from(end));
    body.extend_from_slice(chunk);
    Message::Binary(body.freeze())
}
