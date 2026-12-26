//! Host-dialed HTTP EIP: one fixed origin, independent control/transfer bodies, no replay.

use std::{
    collections::HashMap,
    error::Error as _,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use futures_util::{future::BoxFuture, stream};
use owlagent_core::{AddressDenied, PrivateNetworkAccess};
use reqwest::{
    Body, Method, RequestBuilder, StatusCode, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::{self, HeaderValue},
    redirect::Policy,
};
use tokio::{
    sync::{Notify, Semaphore, mpsc},
    task::JoinHandle,
};

use super::{
    Carrier, Client, Config, Data, Dispatch, RESOURCE_SLOTS, TRANSFER_SLOTS, TransferOptions,
    TransportError, acquisition,
};
use crate::{
    eipd::Selectors,
    inventory::Direction,
    protocol::{Outbound, ProtocolError, Response, RoutedResponse, SessionId},
};

struct ExternalResolver(PrivateNetworkAccess);

impl Resolve for ExternalResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let access = self.0;
        Box::pin(async move {
            let answers: Vec<_> = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            if answers.is_empty() {
                return Err(io::Error::new(io::ErrorKind::NotFound, "empty DNS result").into());
            }
            access.check_resolved(&answers)?;
            Ok(Box::new(answers.into_iter()) as Addrs)
        })
    }
}

fn send_error(error: &reqwest::Error) -> TransportError {
    for source in std::iter::successors(error.source(), |source| (*source).source()) {
        if source.is::<AddressDenied>() {
            return TransportError::AddressDenied;
        }
        if matches!(
            source.downcast_ref::<TransportError>(),
            Some(TransportError::NotAdmitted)
        ) {
            return TransportError::NotAdmitted;
        }
    }
    TransportError::Disconnected
}

const CONTROL: &str = "/eip/control";
const TRANSFER: &str = "/eip/transfer";
const OCTETS: &str = "application/octet-stream";
const JSON: &str = "application/json";

/// Bind a fixed trusted origin. HTTPS uses the platform-independent `WebPKI` roots.
/// Plaintext outside loopback requires opt-in and a private IP literal.
///
/// # Errors
/// Rejects invalid endpoints or credentials, and invalid transport configuration.
pub fn connect(
    origin: &str,
    bearer: &str,
    allow_private_plaintext: bool,
    config: Config,
) -> Result<Client, TransportError> {
    connect_with_access(
        origin,
        bearer,
        allow_private_plaintext,
        config,
        PrivateNetworkAccess::Deny,
    )
}

/// Bind an external HTTP EIP origin under an explicit direct address ceiling.
///
/// # Errors
/// Rejects denied addresses, invalid endpoints or credentials, and invalid transport configuration.
pub fn connect_with_access(
    origin: &str,
    bearer: &str,
    allow_private_plaintext: bool,
    config: Config,
    access: PrivateNetworkAccess,
) -> Result<Client, TransportError> {
    let origin = endpoint(origin, allow_private_plaintext)?;
    if let Some(ip) = origin
        .host_str()
        .and_then(|host| host.trim_matches(['[', ']']).parse().ok())
    {
        access
            .check(ip)
            .map_err(|_| TransportError::AddressDenied)?;
    }
    if origin.scheme() == "http" && origin.host_str() == Some("localhost") {
        access
            .check(Ipv4Addr::LOCALHOST.into())
            .map_err(|_| TransportError::AddressDenied)?;
    }
    if bearer.is_empty() || !bearer.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(TransportError::Configuration);
    }
    let mut auth = HeaderValue::from_str(&format!("Bearer {bearer}"))
        .map_err(|_| TransportError::Configuration)?;
    auth.set_sensitive(true);
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .redirect(Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .dns_resolver(Arc::new(ExternalResolver(access)))
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .connect_timeout(config.deadline)
        .pool_max_idle_per_host(8);
    if origin.scheme() == "http" && origin.host_str() == Some("localhost") {
        builder = builder.resolve_to_addrs(
            "localhost",
            &[
                SocketAddr::from((Ipv6Addr::LOCALHOST, 0)),
                SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            ],
        );
    }
    let client = builder.build().map_err(|_| TransportError::Configuration)?;
    Client::new(
        Http(Arc::new(HttpInner {
            origin,
            client,
            auth,
            deadline: config.deadline,
            transfers: Mutex::default(),
            detach: Notify::new(),
            delete: Semaphore::new(4),
        })),
        config,
    )
}

fn endpoint(source: &str, allow_private: bool) -> Result<Url, TransportError> {
    let origin = Url::parse(source).map_err(|_| TransportError::Configuration)?;
    let authority = source
        .split_once("://")
        .map(|(_, rest)| rest.split('/').next().unwrap_or_default())
        .ok_or(TransportError::Configuration)?;
    if authority.contains('@')
        || !origin.username().is_empty()
        || origin.password().is_some()
        || origin.query().is_some()
        || origin.fragment().is_some()
        || origin.path() != "/"
        || origin.host_str().is_none()
    {
        return Err(TransportError::Configuration);
    }
    match origin.scheme() {
        "https" => (),
        "http" => {
            let host = origin.host_str().ok_or(TransportError::Configuration)?;
            if host != "localhost" {
                let addr = host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .map_err(|_| TransportError::Configuration)?;
                if !(addr.is_loopback()
                    || allow_private
                        && match addr {
                            IpAddr::V4(v4) => v4.is_private(),
                            IpAddr::V6(v6) => v6.is_unique_local(),
                        })
                {
                    return Err(TransportError::Configuration);
                }
            }
        }
        _ => return Err(TransportError::Configuration),
    }
    Ok(origin)
}

struct HttpInner {
    origin: Url,
    client: reqwest::Client,
    auth: HeaderValue,
    deadline: Duration,
    transfers: Mutex<HashMap<Selectors, Arc<AtomicBool>>>,
    detach: Notify,
    delete: Semaphore,
}

impl HttpInner {
    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let mut url = self.origin.clone();
        url.set_path(path);
        self.client
            .request(method, url)
            .header(header::AUTHORIZATION, self.auth.clone())
    }

    fn transfer(
        &self,
        method: Method,
        selectors: &Selectors,
        direction: Direction,
    ) -> Result<RequestBuilder, TransportError> {
        fn sensitive(s: &str) -> Result<HeaderValue, TransportError> {
            let mut value = HeaderValue::from_str(s).map_err(|_| TransportError::Configuration)?;
            value.set_sensitive(true);
            Ok(value)
        }
        let direction = match direction {
            Direction::ServerToClient => "read",
            Direction::ClientToServer => "write",
        };
        Ok(self
            .request(method, TRANSFER)
            .header(header::CONTENT_TYPE, OCTETS)
            .header("EIP-Session", sensitive(selectors.session())?)
            .header("EIP-Transfer-Handle", sensitive(selectors.handle())?)
            .header("EIP-Transfer-Direction", direction))
    }

    fn active(&self, selectors: &Selectors, token: &Arc<AtomicBool>) -> bool {
        self.transfers
            .lock()
            .expect("HTTP EIP transfers")
            .get(selectors)
            .is_some_and(|current| Arc::ptr_eq(current, token))
    }

    fn finish(&self, selectors: &Selectors, token: &Arc<AtomicBool>) {
        let mut transfers = self.transfers.lock().expect("HTTP EIP transfers");
        if transfers
            .get(selectors)
            .is_some_and(|current| Arc::ptr_eq(current, token))
        {
            transfers.remove(selectors);
            token.store(false, Ordering::Release);
        }
        self.detach.notify_waiters();
    }

    fn reserve(
        &self,
        options: &TransferOptions,
        limit: usize,
    ) -> Result<Arc<AtomicBool>, TransportError> {
        let mut transfers = self.transfers.lock().expect("HTTP EIP transfers");
        if !options.session_active.load(Ordering::Acquire) {
            return Err(TransportError::Attachment);
        }
        if transfers.len() >= limit || transfers.contains_key(&options.selectors) {
            return Err(TransportError::Busy);
        }
        let token = Arc::new(AtomicBool::new(true));
        transfers.insert(options.selectors.clone(), token.clone());
        Ok(token)
    }

    fn retire_session(&self, session: &SessionId, owner: Option<&AtomicBool>) {
        let mut transfers = self.transfers.lock().expect("HTTP EIP transfers");
        // A malformed response must not retire transfers from an epoch that took over
        // while that response was in flight. Serialize the check with transfer admission.
        if owner.is_some_and(|owner| !owner.swap(false, Ordering::AcqRel)) {
            return;
        }
        transfers.retain(|key, active| {
            if key.session() != session.as_str() {
                return true;
            }
            active.store(false, Ordering::Release);
            false
        });
        drop(transfers);
        self.detach.notify_waiters();
    }

    async fn wait_session(&self, active: Option<&Arc<AtomicBool>>) {
        let Some(active) = active else {
            return std::future::pending().await;
        };
        loop {
            let changed = self.detach.notified();
            if !active.load(Ordering::Acquire) {
                return;
            }
            changed.await;
        }
    }

    async fn wait_detach(&self, selectors: &Selectors, token: &Arc<AtomicBool>) {
        loop {
            let changed = self.detach.notified();
            if !self.active(selectors, token) {
                return;
            }
            changed.await;
        }
    }

    async fn abandon(
        &self,
        selectors: &Selectors,
        token: &Arc<AtomicBool>,
        direction: Direction,
    ) -> Result<(), TransportError> {
        let _permit = self
            .delete
            .acquire()
            .await
            .map_err(|_| TransportError::CleanupUnconfirmed)?;
        if !self.active(selectors, token) {
            return Err(TransportError::CleanupUnconfirmed);
        }
        let request = self
            .transfer(Method::DELETE, selectors, direction)?
            .body(Bytes::new())
            .timeout(self.deadline);
        let response = request
            .send()
            .await
            .map_err(|_| TransportError::CleanupUnconfirmed)?;
        check(&response, StatusCode::NO_CONTENT, None)
            .map_err(|_| TransportError::CleanupUnconfirmed)?;
        self.finish(selectors, token);
        Ok(())
    }
}

struct Http(Arc<HttpInner>);

fn check(
    response: &reqwest::Response,
    status: StatusCode,
    content: Option<&str>,
) -> Result<(), TransportError> {
    if response.status() != status {
        return Err(match response.status().as_u16() {
            400 | 401 | 404 | 405 | 409 | 413 | 415 | 429 => TransportError::Rejected,
            _ => TransportError::Disconnected,
        });
    }
    let headers = response.headers();
    if [header::CONTENT_ENCODING, header::SET_COOKIE, header::COOKIE]
        .iter()
        .any(|key| headers.contains_key(key))
    {
        return Err(TransportError::Disconnected);
    }
    if let Some(content) = content {
        let mut types = headers.get_all(header::CONTENT_TYPE).iter();
        if !types
            .next()
            .and_then(|value| value.to_str().ok())
            .is_some_and(|actual| {
                actual.eq_ignore_ascii_case(content)
                    || content == JSON
                        && actual.eq_ignore_ascii_case("application/json; charset=utf-8")
            })
            || types.next().is_some()
        {
            return Err(TransportError::Disconnected);
        }
    }
    Ok(())
}

impl HttpInner {
    async fn exchange(
        &self,
        request: Outbound,
        mut dispatch: Dispatch,
    ) -> Result<Response, TransportError> {
        let deadline = if acquisition(request.method) {
            self.deadline.saturating_mul(2)
        } else {
            self.deadline
        };
        // The HTTP connection (including TLS) can remain pending long after send() is
        // polled. Release the complete EIP envelope only at the body handoff.
        let length = request.body.len();
        let body = Body::wrap_stream(stream::once(async move {
            let mut chunk = Bytes::new();
            let mut body = Some(request.body);
            dispatch.commit(&mut || {
                chunk = body.take().expect("first HTTP body handoff");
                true
            })?;
            Ok::<_, TransportError>(chunk)
        }));
        let mut response = self
            .request(Method::POST, CONTROL)
            .header(header::CONTENT_TYPE, JSON)
            .header(header::CONTENT_LENGTH, length)
            .body(body)
            .timeout(deadline)
            .send()
            .await
            .map_err(|error| send_error(&error))?;
        check(&response, StatusCode::OK, Some(JSON))?;
        let budget = request.response_limit;
        if response.content_length().is_some_and(|n| n > budget as u64) {
            return Err(TransportError::InvalidResponse(ProtocolError::TooLarge));
        }
        let mut body = BytesMut::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| TransportError::Disconnected)?
        {
            if chunk.len() > budget - body.len() {
                return Err(TransportError::InvalidResponse(ProtocolError::TooLarge));
            }
            body.extend_from_slice(&chunk);
        }
        let routed =
            RoutedResponse::route(&body, budget).map_err(TransportError::InvalidResponse)?;
        if routed.route != request.route {
            return Err(TransportError::InvalidResponse(ProtocolError::Route));
        }
        routed
            .decode(request.method, budget)
            .map_err(TransportError::InvalidResponse)
    }
}

impl Carrier for Http {
    fn control(
        &self,
        request: Outbound,
        dispatch: Dispatch,
    ) -> BoxFuture<'static, Result<Response, TransportError>> {
        let http = self.0.clone();
        Box::pin(async move {
            if !dispatch.allowed() {
                return Err(TransportError::NotAdmitted);
            }
            let session = request.route.session.clone();
            let active = dispatch.session.clone();
            let result = tokio::select! {
                biased;
                () = http.wait_session(active.as_ref()) => Err(TransportError::Disconnected),
                result = http.exchange(request, dispatch) => result,
            };
            if matches!(result, Err(TransportError::InvalidResponse(_)))
                && let (Some(active), Some(session)) = (active.as_ref(), session)
            {
                http.retire_session(&session, Some(active));
            }
            result
        })
    }

    fn open(
        &self,
        options: TransferOptions,
        claimed: bool,
    ) -> BoxFuture<'_, Result<Box<dyn Data>, TransportError>> {
        Box::pin(async move {
            let method = if options.live {
                Method::GET
            } else {
                Method::POST
            };
            let request = self
                .0
                .transfer(method, &options.selectors, options.direction)?;
            let token = self.0.reserve(&options, TRANSFER_SLOTS)?;
            let mut data = HttpData {
                inner: self.0.clone(),
                selectors: options.selectors,
                direction: options.direction,
                token,
                live: options.live,
                body: None,
                sender: None,
                upload: None,
                state: if claimed {
                    TransferState::ClaimAttaching
                } else {
                    TransferState::Owned
                },
                runtime: tokio::runtime::Handle::current(),
            };
            if options.direction == Direction::ServerToClient {
                let response =
                    tokio::time::timeout(self.0.deadline, request.body(Bytes::new()).send())
                        .await
                        .map_err(|_| TransportError::Disconnected)?
                        .map_err(|error| send_error(&error))?;
                check(&response, StatusCode::OK, Some(OCTETS))?;
                data.body = Some(response);
            } else {
                let (sender, receiver) = mpsc::channel(1);
                let body = Body::wrap_stream(stream::unfold(
                    receiver,
                    async |mut receiver: mpsc::Receiver<Bytes>| {
                        receiver
                            .recv()
                            .await
                            .map(|item| (Ok::<_, io::Error>(item), receiver))
                    },
                ));
                data.upload = Some(tokio::spawn(async move {
                    let response = request
                        .body(body)
                        .send()
                        .await
                        .map_err(|error| send_error(&error))?;
                    check(&response, StatusCode::NO_CONTENT, None)
                }));
                data.sender = Some(sender);
            }
            data.state = TransferState::Owned;
            Ok(Box::new(data) as Box<dyn Data>)
        })
    }

    fn discard_unclaimed(
        &self,
        options: TransferOptions,
    ) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            let token = self.0.reserve(&options, TRANSFER_SLOTS + RESOURCE_SLOTS)?;
            self.0
                .abandon(&options.selectors, &token, options.direction)
                .await
        })
    }

    fn detach(&self, session: &SessionId) {
        self.0.retire_session(session, None);
    }
}

enum TransferState {
    ClaimAttaching,
    Owned,
    Abandoning,
    Finished,
}

struct HttpData {
    inner: Arc<HttpInner>,
    selectors: Selectors,
    token: Arc<AtomicBool>,
    live: bool,
    direction: Direction,
    body: Option<reqwest::Response>,
    sender: Option<mpsc::Sender<Bytes>>,
    upload: Option<JoinHandle<Result<(), TransportError>>>,
    state: TransferState,
    runtime: tokio::runtime::Handle,
}

impl HttpData {
    fn stop_body(&mut self) {
        self.body = None;
        if let Some(task) = self.upload.take() {
            task.abort();
        }
        self.sender = None;
    }

    fn start_abandon(&mut self) -> JoinHandle<Result<(), TransportError>> {
        self.stop_body();
        self.state = TransferState::Abandoning;
        let (inner, selectors, token, direction) = (
            self.inner.clone(),
            self.selectors.clone(),
            self.token.clone(),
            self.direction,
        );
        self.runtime
            .spawn(async move { inner.abandon(&selectors, &token, direction).await })
    }
}

impl Data for HttpData {
    fn completion(&self) -> Arc<AtomicBool> {
        self.token.clone()
    }

    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, TransportError>> {
        Box::pin(async move {
            let body = self.body.as_mut().ok_or(TransportError::Transfer)?;
            tokio::select! {
                biased;
                () = self.inner.wait_detach(&self.selectors, &self.token) => Err(TransportError::Disconnected),
                chunk = async {
                    if self.live { body.chunk().await } else {
                        tokio::time::timeout(self.inner.deadline, body.chunk()).await.map_err(|_| TransportError::Disconnected)?
                    }.map_err(|_| TransportError::Disconnected)
                } => chunk,
            }
        })
    }
    fn consumed(&mut self) -> Result<(), TransportError> {
        if self.active() {
            Ok(())
        } else {
            Err(TransportError::Disconnected)
        }
    }

    fn send(&mut self, chunk: Bytes) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            let sender = self.sender.as_ref().ok_or(TransportError::Transfer)?;
            tokio::select! {
                biased;
                () = self.inner.wait_detach(&self.selectors, &self.token) => Err(TransportError::Disconnected),
                send = tokio::time::timeout(self.inner.deadline, sender.send(chunk)) => send.map_err(|_| TransportError::Disconnected)?.map_err(|_| TransportError::Disconnected),
            }
        })
    }

    fn seal(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.sender = None;
            let task = self.upload.as_mut().ok_or(TransportError::Transfer)?;
            tokio::select! {
                biased;
                () = self.inner.wait_detach(&self.selectors, &self.token) => Err(TransportError::Disconnected),
                seal = tokio::time::timeout(self.inner.deadline, task) => seal.map_err(|_| TransportError::Disconnected)?.map_err(|_| TransportError::Disconnected)?,
            }
        })
    }

    fn abandon(&mut self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.start_abandon()
                .await
                .map_err(|_| TransportError::CleanupUnconfirmed)?
        })
    }

    fn finish(&mut self) {
        self.state = TransferState::Finished;
        self.stop_body();
        self.inner.finish(&self.selectors, &self.token);
    }
}

impl Drop for HttpData {
    fn drop(&mut self) {
        match self.state {
            TransferState::ClaimAttaching => {
                // The original claim retains cleanup across failed/cancelled attachment and
                // waits for DELETE. Release just the local slot so that owner can use it.
                self.inner.finish(&self.selectors, &self.token);
            }
            TransferState::Owned => drop(self.start_abandon()),
            TransferState::Abandoning | TransferState::Finished => (),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DelayedConnect {
        address: SocketAddr,
        entered: Arc<Semaphore>,
        release: Arc<Semaphore>,
    }

    impl Resolve for DelayedConnect {
        fn resolve(&self, _: Name) -> Resolving {
            let (address, entered, release) =
                (self.address, self.entered.clone(), self.release.clone());
            Box::pin(async move {
                entered.add_permits(1);
                release.acquire().await?.forget();
                Ok(Box::new([address].into_iter()) as Addrs)
            })
        }
    }

    #[tokio::test]
    async fn pending_http_connection_cannot_commit_after_revocation_or_cancellation() {
        use crate::protocol::{RequestId, Route};
        use tokio::{io::AsyncReadExt, net::TcpListener, time::timeout};

        let limit = Duration::from_secs(2);
        let body = Bytes::from_static(b"exact-native-envelope");
        for cancel in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let entered = Arc::new(Semaphore::new(0));
            let release = Arc::new(Semaphore::new(0));
            let http = Http(Arc::new(HttpInner {
                origin: Url::parse(&format!("http://delayed.invalid:{}", address.port())).unwrap(),
                client: reqwest::Client::builder()
                    .no_proxy()
                    .dns_resolver(Arc::new(DelayedConnect {
                        address,
                        entered: entered.clone(),
                        release: release.clone(),
                    }))
                    .build()
                    .unwrap(),
                auth: HeaderValue::from_static("Bearer fixture"),
                deadline: limit,
                transfers: Mutex::default(),
                detach: Notify::new(),
                delete: Semaphore::new(1),
            }));
            let current = Arc::new(AtomicBool::new(true));
            let sent = Arc::new(AtomicBool::new(false));
            let mut pending = http.control(
                Outbound {
                    method: crate::inventory::method("computer.click").unwrap(),
                    route: Route {
                        id: RequestId::Integer(1),
                        session: Some(SessionId::new("session").unwrap()),
                    },
                    response_limit: 4096,
                    body: body.clone(),
                    expected_device: None,
                    expected_generation: None,
                    required_methods: Vec::new(),
                },
                Dispatch {
                    guard: Some(Box::new({
                        let current = current.clone();
                        let sent = sent.clone();
                        move |send| {
                            if current.load(Ordering::Acquire) {
                                sent.store(send(), Ordering::Release);
                            }
                        }
                    })),
                    ..Dispatch::default()
                },
            );
            tokio::select! {
                result = &mut pending => panic!("request completed during DNS: {result:?}"),
                ready = timeout(limit, entered.acquire()) => ready.unwrap().unwrap().forget(),
            }
            assert!(!sent.load(Ordering::Acquire));
            if cancel {
                drop(pending);
                release.add_permits(1);
                assert!(
                    timeout(Duration::from_millis(50), listener.accept())
                        .await
                        .is_err()
                );
            } else {
                current.store(false, Ordering::Release);
                release.add_permits(1);
                let observe = async {
                    let (mut peer, _) = listener.accept().await.unwrap();
                    let mut wire = Vec::new();
                    let _ = peer.read_to_end(&mut wire).await;
                    assert!(!wire.windows(body.len()).any(|bytes| bytes == body));
                };
                let (result, ()) = timeout(limit, async { tokio::join!(pending, observe) })
                    .await
                    .unwrap();
                assert!(
                    matches!(result, Err(TransportError::NotAdmitted)),
                    "{result:?}"
                );
            }
            assert!(!sent.load(Ordering::Acquire));
        }
    }

    #[tokio::test]
    async fn claimed_reader_failure_has_one_confirmed_abandon() {
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::{TcpListener, TcpStream},
            sync::oneshot,
            time::timeout,
        };

        async fn request(listener: &TcpListener, method: &str) -> TcpStream {
            let (peer, _) = listener.accept().await.unwrap();
            let mut peer = BufReader::new(peer);
            let mut line = String::new();
            peer.read_line(&mut line).await.unwrap();
            assert!(
                line.starts_with(&format!("{method} /eip/transfer")),
                "{line}"
            );
            while line != "\r\n" {
                line.clear();
                assert_ne!(peer.read_line(&mut line).await.unwrap(), 0);
            }
            peer.into_inner()
        }

        let limit = Duration::from_secs(2);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http = Http(Arc::new(HttpInner {
            origin: Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap(),
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            auth: HeaderValue::from_static("Bearer fixture"),
            deadline: limit,
            transfers: Mutex::default(),
            detach: Notify::new(),
            delete: Semaphore::new(1),
        }));
        let (deleting, delete_seen) = oneshot::channel();
        let (confirm, confirmation) = oneshot::channel();
        let peer = tokio::spawn(async move {
            let mut get = request(&listener, "GET").await;
            get.write_all(
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
            drop(get);
            let mut delete = request(&listener, "DELETE").await;
            deleting.send(()).unwrap();
            confirmation.await.unwrap();
            delete
                .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            assert!(
                timeout(Duration::from_millis(50), listener.accept())
                    .await
                    .is_err()
            );
        });
        let options = TransferOptions {
            selectors: Selectors::new("session", "claimed-reader").unwrap(),
            session_active: Arc::new(AtomicBool::new(true)),
            direction: Direction::ServerToClient,
            live: true,
            limit: 1024,
        };
        assert!(matches!(
            http.open(
                TransferOptions {
                    selectors: options.selectors.clone(),
                    session_active: options.session_active.clone(),
                    ..options
                },
                true
            )
            .await,
            Err(TransportError::Rejected)
        ));
        let mut cleanup = http.discard_unclaimed(options);
        tokio::select! {
            result = &mut cleanup => panic!("reader cleanup finished before DELETE acknowledgment: {result:?}"),
            seen = timeout(limit, delete_seen) => seen.unwrap().unwrap(),
        }
        assert!(
            timeout(Duration::from_millis(10), &mut cleanup)
                .await
                .is_err()
        );
        confirm.send(()).unwrap();
        timeout(limit, cleanup).await.unwrap().unwrap();
        peer.await.unwrap();
        assert!(http.0.transfers.lock().unwrap().is_empty());
    }

    #[test]
    fn stale_invalid_response_cannot_retire_the_replacement_transfer() {
        let http = HttpInner {
            origin: Url::parse("http://127.0.0.1").unwrap(),
            client: reqwest::Client::new(),
            auth: HeaderValue::from_static("Bearer test"),
            deadline: Duration::from_secs(1),
            transfers: Mutex::default(),
            detach: Notify::new(),
            delete: Semaphore::new(1),
        };
        let session = SessionId::new("reused").unwrap();
        let old_owner = Arc::new(AtomicBool::new(true));
        let new_owner = Arc::new(AtomicBool::new(true));
        let mut options = TransferOptions {
            selectors: Selectors::new(session.as_str(), "handle").unwrap(),
            session_active: old_owner.clone(),
            direction: Direction::ServerToClient,
            live: true,
            limit: 1024,
        };
        let old = http.reserve(&options, 1).unwrap();
        old_owner.store(false, Ordering::Release);
        http.retire_session(&session, None);
        assert!(!old.load(Ordering::Acquire));
        options.session_active = new_owner.clone();
        let replacement = http.reserve(&options, 1).unwrap();

        // The old control response was already selected before the owner was fenced.
        http.retire_session(&session, Some(&old_owner));
        assert!(http.active(&options.selectors, &replacement));
        assert!(replacement.load(Ordering::Acquire));
        assert!(new_owner.load(Ordering::Acquire));

        http.retire_session(&session, Some(&new_owner));
        assert!(!http.active(&options.selectors, &replacement));
        assert!(!replacement.load(Ordering::Acquire));
        assert!(!new_owner.load(Ordering::Acquire));
    }
}
