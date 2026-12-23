//! Host-dialed HTTP EIP: one fixed origin, independent control/transfer bodies, no replay.

use std::{
    collections::HashMap,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::{Bytes, BytesMut};
use futures_util::{future::BoxFuture, stream};
use reqwest::{
    Body, Method, RequestBuilder, StatusCode, Url,
    header::{self, HeaderValue},
    redirect::Policy,
};
use tokio::{
    sync::{Notify, Semaphore, mpsc},
    task::JoinHandle,
};

use super::{Carrier, Client, Config, Data, Error, TRANSFER_SLOTS, TransferOptions};
use crate::{
    eipd::Selectors,
    inventory::Direction,
    protocol::{Outbound, ProtocolError, Response, RoutedResponse, SessionId},
};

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
) -> Result<Client, Error> {
    let origin = endpoint(origin, allow_private_plaintext)?;
    if bearer.is_empty() || !bearer.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(Error::Configuration);
    }
    let mut auth =
        HeaderValue::from_str(&format!("Bearer {bearer}")).map_err(|_| Error::Configuration)?;
    auth.set_sensitive(true);
    let mut builder = reqwest::Client::builder()
        .use_rustls_tls()
        .redirect(Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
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
    let client = builder.build().map_err(|_| Error::Configuration)?;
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

fn endpoint(source: &str, allow_private: bool) -> Result<Url, Error> {
    let origin = Url::parse(source).map_err(|_| Error::Configuration)?;
    let authority = source
        .split_once("://")
        .map(|(_, rest)| rest.split('/').next().unwrap_or_default())
        .ok_or(Error::Configuration)?;
    if authority.contains('@')
        || !origin.username().is_empty()
        || origin.password().is_some()
        || origin.query().is_some()
        || origin.fragment().is_some()
        || origin.path() != "/"
        || origin.host_str().is_none()
    {
        return Err(Error::Configuration);
    }
    match origin.scheme() {
        "https" => (),
        "http" => {
            let host = origin.host_str().ok_or(Error::Configuration)?;
            if host != "localhost" {
                let addr = host
                    .trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .map_err(|_| Error::Configuration)?;
                if !(addr.is_loopback()
                    || allow_private
                        && match addr {
                            IpAddr::V4(v4) => v4.is_private(),
                            IpAddr::V6(v6) => v6.is_unique_local(),
                        })
                {
                    return Err(Error::Configuration);
                }
            }
        }
        _ => return Err(Error::Configuration),
    }
    Ok(origin)
}

struct HttpInner {
    origin: Url,
    client: reqwest::Client,
    auth: HeaderValue,
    deadline: Duration,
    transfers: Mutex<HashMap<Selectors, Arc<()>>>,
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
    ) -> Result<RequestBuilder, Error> {
        fn sensitive(s: &str) -> Result<HeaderValue, Error> {
            let mut value = HeaderValue::from_str(s).map_err(|_| Error::Configuration)?;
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

    fn active(&self, selectors: &Selectors, token: &Arc<()>) -> bool {
        self.transfers
            .lock()
            .expect("HTTP EIP transfers")
            .get(selectors)
            .is_some_and(|current| Arc::ptr_eq(current, token))
    }

    fn finish(&self, selectors: &Selectors, token: &Arc<()>) {
        let mut transfers = self.transfers.lock().expect("HTTP EIP transfers");
        if transfers
            .get(selectors)
            .is_some_and(|current| Arc::ptr_eq(current, token))
        {
            transfers.remove(selectors);
        }
        self.detach.notify_waiters();
    }

    async fn wait_detach(&self, selectors: &Selectors, token: &Arc<()>) {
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
        token: &Arc<()>,
        direction: Direction,
    ) -> Result<(), Error> {
        let _permit = self
            .delete
            .acquire()
            .await
            .map_err(|_| Error::CleanupUnconfirmed)?;
        if !self.active(selectors, token) {
            return Err(Error::CleanupUnconfirmed);
        }
        let request = self
            .transfer(Method::DELETE, selectors, direction)?
            .body(Bytes::new())
            .timeout(self.deadline);
        let response = request
            .send()
            .await
            .map_err(|_| Error::CleanupUnconfirmed)?;
        check(&response, StatusCode::NO_CONTENT, None).map_err(|_| Error::CleanupUnconfirmed)?;
        self.finish(selectors, token);
        Ok(())
    }
}

struct Http(Arc<HttpInner>);

fn check(
    response: &reqwest::Response,
    status: StatusCode,
    content: Option<&str>,
) -> Result<(), Error> {
    if response.status() != status {
        return Err(match response.status().as_u16() {
            400 | 401 | 404 | 405 | 409 | 413 | 415 | 429 => Error::Rejected,
            _ => Error::Disconnected,
        });
    }
    let headers = response.headers();
    if [header::CONTENT_ENCODING, header::SET_COOKIE, header::COOKIE]
        .iter()
        .any(|key| headers.contains_key(key))
    {
        return Err(Error::Disconnected);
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
            return Err(Error::Disconnected);
        }
    }
    Ok(())
}

impl Carrier for Http {
    fn control(&self, request: Outbound) -> BoxFuture<'static, Result<Response, Error>> {
        let http = self.0.clone();
        Box::pin(async move {
            let mut response = http
                .request(Method::POST, CONTROL)
                .header(header::CONTENT_TYPE, JSON)
                .body(request.body)
                .timeout(http.deadline)
                .send()
                .await
                .map_err(|_| Error::Disconnected)?;
            check(&response, StatusCode::OK, Some(JSON))?;
            let budget = request.response_limit;
            if response.content_length().is_some_and(|n| n > budget as u64) {
                return Err(Error::InvalidResponse(ProtocolError::TooLarge));
            }
            let mut body = BytesMut::new();
            while let Some(chunk) = response.chunk().await.map_err(|_| Error::Disconnected)? {
                if chunk.len() > budget - body.len() {
                    return Err(Error::InvalidResponse(ProtocolError::TooLarge));
                }
                body.extend_from_slice(&chunk);
            }
            let routed = RoutedResponse::route(&body, budget).map_err(Error::InvalidResponse)?;
            if routed.route != request.route {
                return Err(Error::InvalidResponse(ProtocolError::Route));
            }
            routed
                .decode(request.method, budget)
                .map_err(Error::InvalidResponse)
        })
    }

    fn open(&self, options: TransferOptions) -> BoxFuture<'_, Result<Box<dyn Data>, Error>> {
        Box::pin(async move {
            let token = Arc::new(());
            let method = if options.live {
                Method::GET
            } else {
                Method::POST
            };
            let request = self
                .0
                .transfer(method, &options.selectors, options.direction)?;
            {
                let mut transfers = self.0.transfers.lock().expect("HTTP EIP transfers");
                if !options
                    .session_active
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err(Error::Attachment);
                }
                if transfers.len() >= TRANSFER_SLOTS || transfers.contains_key(&options.selectors) {
                    return Err(Error::Busy);
                }
                transfers.insert(options.selectors.clone(), token.clone());
            }
            let mut data = HttpData {
                inner: self.0.clone(),
                selectors: options.selectors,
                direction: options.direction,
                token,
                body: None,
                sender: None,
                upload: None,
                done: false,
                abandoning: false,
                runtime: tokio::runtime::Handle::current(),
            };
            if options.direction == Direction::ServerToClient {
                let response =
                    tokio::time::timeout(self.0.deadline, request.body(Bytes::new()).send())
                        .await
                        .map_err(|_| Error::Disconnected)?
                        .map_err(|_| Error::Disconnected)?;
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
                        .map_err(|_| Error::Disconnected)?;
                    check(&response, StatusCode::NO_CONTENT, None)
                }));
                data.sender = Some(sender);
            }
            Ok(Box::new(data) as Box<dyn Data>)
        })
    }

    fn detach(&self, session: &SessionId) {
        self.0
            .transfers
            .lock()
            .expect("HTTP EIP transfers")
            .retain(|key, _| key.session() != session.as_str());
        self.0.detach.notify_waiters();
    }
}

struct HttpData {
    inner: Arc<HttpInner>,
    selectors: Selectors,
    token: Arc<()>,
    direction: Direction,
    body: Option<reqwest::Response>,
    sender: Option<mpsc::Sender<Bytes>>,
    upload: Option<JoinHandle<Result<(), Error>>>,
    done: bool,
    abandoning: bool,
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

    fn start_abandon(&mut self) -> JoinHandle<Result<(), Error>> {
        self.stop_body();
        self.abandoning = true;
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
    fn active(&self) -> bool {
        self.inner.active(&self.selectors, &self.token)
    }

    fn next(&mut self) -> BoxFuture<'_, Result<Option<Bytes>, Error>> {
        Box::pin(async move {
            let body = self.body.as_mut().ok_or(Error::Transfer)?;
            tokio::select! {
                biased;
                () = self.inner.wait_detach(&self.selectors, &self.token) => Err(Error::Disconnected),
                chunk = tokio::time::timeout(self.inner.deadline, body.chunk()) => chunk.map_err(|_| Error::Disconnected)?.map_err(|_| Error::Disconnected),
            }
        })
    }
    fn consumed(&mut self) -> Result<(), Error> {
        if self.active() {
            Ok(())
        } else {
            Err(Error::Disconnected)
        }
    }

    fn send(&mut self, chunk: Bytes) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            let sender = self.sender.as_ref().ok_or(Error::Transfer)?;
            tokio::select! {
                biased;
                () = self.inner.wait_detach(&self.selectors, &self.token) => Err(Error::Disconnected),
                send = tokio::time::timeout(self.inner.deadline, sender.send(chunk)) => send.map_err(|_| Error::Disconnected)?.map_err(|_| Error::Disconnected),
            }
        })
    }

    fn seal(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.sender = None;
            let task = self.upload.as_mut().ok_or(Error::Transfer)?;
            tokio::select! {
                biased;
                () = self.inner.wait_detach(&self.selectors, &self.token) => Err(Error::Disconnected),
                seal = tokio::time::timeout(self.inner.deadline, task) => seal.map_err(|_| Error::Disconnected)?.map_err(|_| Error::Disconnected)?,
            }
        })
    }

    fn abandon(&mut self) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.start_abandon()
                .await
                .map_err(|_| Error::CleanupUnconfirmed)?
        })
    }

    fn finish(&mut self) {
        self.done = true;
        self.stop_body();
        self.inner.finish(&self.selectors, &self.token);
    }
}

impl Drop for HttpData {
    fn drop(&mut self) {
        if !self.done && !self.abandoning {
            drop(self.start_abandon());
        }
    }
}
