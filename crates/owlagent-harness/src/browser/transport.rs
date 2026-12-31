use std::{sync::Arc, task::Poll, time::Duration};

use futures_util::{
    Sink, Stream,
    future::{BoxFuture, poll_fn},
};
use reqwest::{StatusCode, Url, Version, header::HeaderMap};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        handshake::{client::generate_key, derive_accept_key},
        protocol::{Role, WebSocketConfig},
    },
};

use tokio_util::sync::{CancellationToken, PollSender};

use super::{BrowserError, CDP_BYTES};

/// One ordered CDP channel. The runtime owns one reader and serializes writes.
/// The carrier must admit each write through the supplied permit exactly at its
/// synchronous send boundary, after waiting for capacity. It must bound incoming
/// messages and never retry writes. The runtime may cancel all I/O on retirement.
pub trait CdpTransport: Send + Sync + 'static {
    fn send(
        &self,
        message: String,
        permit: CdpSendPermit,
    ) -> BoxFuture<'_, Result<(), BrowserError>>;
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>>;
    fn close(&self) -> BoxFuture<'_, ()>;
}

pub(super) type Commit<'a> = dyn FnMut() -> Result<(), BrowserError> + 'a;
type Admit = dyn for<'a> FnOnce(&mut Commit<'a>) -> Result<(), BrowserError> + Send;

/// One-shot admission for the synchronous transport write. The closure must
/// send to the ready carrier and return without waiting or calling the runtime.
pub struct CdpSendPermit(pub(super) Box<Admit>);

impl CdpSendPermit {
    /// # Errors
    /// Admission closed or the synchronous carrier write failed. The write must report
    /// `Dispatch::NotDispatched` only if no bytes could have been sent; on an ambiguous
    /// failure it must report `Dispatch::Unknown`.
    pub fn commit(
        self,
        mut write: impl FnMut() -> Result<(), BrowserError>,
    ) -> Result<(), BrowserError> {
        (self.0)(&mut write)
    }
}

type Socket = WebSocketStream<reqwest::Upgraded>;

/// Direct WS(S) carrier for an explicitly Host-authorized CDP endpoint.
pub struct WebSocketTransport {
    writes: mpsc::Sender<Write>,
    incoming: Mutex<mpsc::Receiver<String>>,
    shutdown: CancellationToken,
    stopped: CancellationToken,
}

struct Write {
    message: String,
    permit: CdpSendPermit,
    done: oneshot::Sender<Result<(), BrowserError>>,
}

impl WebSocketTransport {
    /// # Errors
    /// The endpoint is invalid, times out, or rejects the WebSocket upgrade.
    pub async fn connect(endpoint: &str) -> Result<Arc<Self>, BrowserError> {
        Self::connect_with_access(endpoint, owlagent_core::PrivateNetworkAccess::Deny).await
    }

    /// Use an explicit direct address ceiling when connecting to an operator-owned browser.
    ///
    /// # Errors
    /// Rejects an invalid or denied endpoint, timeout, or failed WebSocket upgrade.
    pub async fn connect_with_access(
        endpoint: &str,
        access: owlagent_core::PrivateNetworkAccess,
    ) -> Result<Arc<Self>, BrowserError> {
        tokio::time::timeout(Duration::from_secs(15), Self::upgrade(endpoint, access))
            .await
            .map_err(|_| BrowserError::refused("browser_connection_timeout"))?
    }

    async fn upgrade(
        endpoint: &str,
        access: owlagent_core::PrivateNetworkAccess,
    ) -> Result<Arc<Self>, BrowserError> {
        use owlagent_model::adapters::{GuardedResolver, check_literal, is_address_denied};
        let denied = || BrowserError::refused("address_denied");
        let invalid = || BrowserError::refused("browser_endpoint_invalid");
        let failed = || BrowserError::refused("browser_websocket_upgrade_failed");
        let mut url = Url::parse(endpoint).map_err(|_| invalid())?;
        let scheme = match url.scheme() {
            "ws" => "http",
            "wss" => "https",
            _ => return Err(invalid()),
        };
        if url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        url.set_scheme(scheme).map_err(|()| invalid())?;
        check_literal(&url, access).map_err(|_| denied())?;
        let client = reqwest::Client::builder()
            .http1_only()
            .no_proxy()
            .dns_resolver(Arc::new(GuardedResolver(access)))
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| failed())?;
        let key = generate_key();
        let response = client
            .get(url)
            .version(Version::HTTP_11)
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", &key)
            .send()
            .await
            .map_err(|error| {
                if is_address_denied(&error) {
                    denied()
                } else {
                    failed()
                }
            })?;
        let headers = response.headers();
        let mut accept = headers.get_all("sec-websocket-accept").iter();
        if response.status() != StatusCode::SWITCHING_PROTOCOLS
            || !contains_token(headers, "connection", "upgrade")
            || !contains_token(headers, "upgrade", "websocket")
            || !accept.next().is_some_and(|value| {
                value.as_bytes() == derive_accept_key(key.as_bytes()).as_bytes()
            })
            || accept.next().is_some()
            || headers.contains_key("sec-websocket-extensions")
            || headers.contains_key("sec-websocket-protocol")
        {
            return Err(failed());
        }
        let upgraded = response.upgrade().await.map_err(|_| failed())?;
        let config = WebSocketConfig::default()
            .write_buffer_size(0)
            .max_write_buffer_size(CDP_BYTES + 4096)
            .max_message_size(Some(CDP_BYTES))
            .max_frame_size(Some(CDP_BYTES));
        let socket = WebSocketStream::from_raw_socket(upgraded, Role::Client, Some(config)).await;
        let (writes, outbound) = mpsc::channel(1);
        let (inbound, incoming) = mpsc::channel(16);
        let shutdown = CancellationToken::new();
        let stopped = CancellationToken::new();
        tokio::spawn(drive_socket(
            socket,
            outbound,
            inbound,
            shutdown.clone(),
            stopped.clone(),
        ));
        Ok(Arc::new(Self {
            writes,
            incoming: Mutex::new(incoming),
            shutdown,
            stopped,
        }))
    }
}

fn contains_token(headers: &HeaderMap, header: &'static str, token: &str) -> bool {
    headers
        .get_all(header)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
}

impl CdpTransport for WebSocketTransport {
    fn send(
        &self,
        message: String,
        permit: CdpSendPermit,
    ) -> BoxFuture<'_, Result<(), BrowserError>> {
        Box::pin(async move {
            let disconnected = || BrowserError::refused("browser_disconnected");
            let (done, completed) = oneshot::channel();
            self.writes
                .send(Write {
                    message,
                    permit,
                    done,
                })
                .await
                .map_err(|_| disconnected())?;
            completed.await.map_err(|_| disconnected())?
        })
    }

    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async move {
            let mut incoming = self.incoming.lock().await;
            tokio::select! {
                biased;
                text = incoming.recv() => Ok(text),
                () = self.shutdown.cancelled() => Ok(None),
            }
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.shutdown.cancel();
        Box::pin(self.stopped.cancelled())
    }
}

impl Drop for WebSocketTransport {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn drive_socket(
    mut socket: Socket,
    mut outbound: mpsc::Receiver<Write>,
    inbound: mpsc::Sender<String>,
    shutdown: CancellationToken,
    stopped: CancellationToken,
) {
    let mut pending = None;
    let mut inbound = PollSender::new(inbound);
    let mut received = None;
    let mut flushing = None::<oneshot::Sender<Result<(), BrowserError>>>;
    let mut pong = false;
    while tokio::select! {
        biased;
        () = shutdown.cancelled() => false,
        keep = poll_fn(|cx| {
            let mut progressed = false;
            let mut socket = Pin::new(&mut socket);
            if pong || flushing.is_some() {
                match socket.as_mut().poll_flush(cx) {
                    Poll::Ready(Ok(())) => {
                        pong = false;
                        if let Some(done) = flushing.take() {
                            let _ = done.send(Ok(()));
                        }
                        progressed = true;
                    }
                    Poll::Ready(Err(_)) => return Poll::Ready(false),
                    Poll::Pending => (),
                }
            }
            if !pong && flushing.is_none() {
                if pending.is_none() && let Poll::Ready(request) = outbound.poll_recv(cx) {
                    let Some(request) = request else { return Poll::Ready(false) };
                    pending = Some(request);
                }
                if let Some(write) = &pending {
                    if write.done.is_closed() {
                        pending = None;
                        progressed = true;
                    } else {
                        match socket.as_mut().poll_ready(cx) {
                            Poll::Ready(Ok(())) => {
                                let Write { message, permit, done } = pending.take().expect("pending write");
                                let mut message = Some(Message::text(message));
                                let result = permit.commit(|| {
                                    socket.as_mut().start_send(message.take().expect("one commit"))
                                        .map_err(|_| BrowserError::unknown("browser_disconnected"))
                                });
                                if let Err(error) = result {
                                    let disconnected = error.reason == "browser_disconnected";
                                    let _ = done.send(Err(error));
                                    if disconnected { return Poll::Ready(false); }
                                } else {
                                    flushing = Some(done);
                                }
                                progressed = true;
                            }
                            Poll::Ready(Err(_)) => return Poll::Ready(false),
                            Poll::Pending => (),
                        }
                    }
                }
            }
            if received.is_some() {
                match inbound.poll_reserve(cx) {
                    Poll::Ready(Ok(())) => {
                        return Poll::Ready(inbound.send_item(received.take().expect("pending frame")).is_ok());
                    }
                    Poll::Ready(Err(_)) => return Poll::Ready(false),
                    Poll::Pending if progressed => return Poll::Ready(true),
                    Poll::Pending => return Poll::Pending,
                }
            }
            match socket.poll_next(cx) {
                Poll::Ready(Some(Ok(Message::Text(text)))) => {
                    received = Some(text.to_string());
                    Poll::Ready(true)
                }
                Poll::Ready(Some(Ok(Message::Ping(_)))) => {
                    // Tungstenite enqueued the Pong while reading the Ping.
                    pong = true;
                    Poll::Ready(true)
                }
                Poll::Ready(Some(Ok(Message::Pong(_)))) => Poll::Ready(true),
                Poll::Ready(_) => Poll::Ready(false),
                Poll::Pending if progressed => Poll::Ready(true),
                Poll::Pending => Poll::Pending,
            }
        }) => keep,
    } {}
    // Drop the actual socket before publishing that shutdown has completed.
    drop((socket, pending, flushing, outbound, inbound));
    stopped.cancel();
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures_util::{SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio::{net::TcpListener, time::Instant};
    use tokio_tungstenite::accept_async;

    use super::*;
    use crate::browser::cdp::{CdpClient, Command};

    #[tokio::test]
    async fn websocket_backpressure_keeps_writes_live_and_preserves_the_reply() {
        const EVENTS: usize = 40;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (probe_seen, probe) = oneshot::channel();
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            for i in 0..EVENTS {
                socket
                    .feed(Message::text(
                        json!({"method":"Target.targetCreated","params":{"index":i}}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
            socket.flush().await.unwrap();
            assert_eq!(
                socket.next().await.unwrap().unwrap(),
                Message::text("probe")
            );
            probe_seen.send(()).unwrap();
            let request = socket.next().await.unwrap().unwrap();
            let command: Value = serde_json::from_str(request.to_text().unwrap()).unwrap();
            socket
                .send(Message::text(
                    json!({"id":command["id"],"result":{"ok":true}}).to_string(),
                ))
                .await
                .unwrap();
        });
        let transport = WebSocketTransport::connect_with_access(
            &format!("ws://{address}/devtools/browser/burst"),
            owlagent_core::PrivateNetworkAccess::AllowLocal,
        )
        .await
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        tokio::time::timeout_at(deadline, async {
            // Deliberately keep the consumer disconnected from the driver until
            // the bounded queue fills and a writer crosses that backpressure.
            while transport.incoming.lock().await.len() < 16 {
                assert!(!transport.stopped.is_cancelled());
                tokio::task::yield_now().await;
            }
            transport
                .send("probe".into(), CdpSendPermit(Box::new(|commit| commit())))
                .await
                .unwrap();
            probe.await.unwrap();
        })
        .await
        .unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let client = CdpClient::new(
            transport,
            Arc::new({
                let count = count.clone();
                move |_, method, params| {
                    assert_eq!(method, "Target.targetCreated");
                    assert_eq!(params["index"], count.fetch_add(1, Ordering::Relaxed));
                }
            }),
            || {},
        );
        let result = client
            .command(Command {
                session: None,
                method: "Target.getTargets",
                params: json!({}),
                deadline,
                cancel: &CancellationToken::new(),
                dialog: None,
                lost: None,
                admission: Box::new(|commit| commit()),
                late: None,
            })
            .await
            .unwrap();
        assert_eq!(result, json!({"ok":true}));
        assert_eq!(count.load(Ordering::Relaxed), EVENTS);
        peer.await.unwrap();
    }
}
