use super::{
    Arc, AsyncMutex, BoxFuture, BrowserError, CdpSendPermit, Dispatch, Shared, Value,
    shared::{Wire, disconnected},
};
use crate::config::{BrowserConfig, BrowserMode};
use futures_util::{
    Sink, SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use owlagent::{
    core::PrivateNetworkAccess,
    envd_client::tunnel::{BrowserSlot, Tunnel},
};
use std::{
    future::poll_fn,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    process::Stdio,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    process::{Child, Command},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{Message, client::IntoClientRequest, protocol::WebSocketConfig},
};
use url::{Host, Url};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(crate) fn config_url(raw: &str) -> Option<Url> {
    let parsed = Url::parse(raw).ok()?;
    let secure = matches!(parsed.scheme(), "https" | "wss");
    let local = loopback(&parsed);
    if !(secure || local && matches!(parsed.scheme(), "http" | "ws"))
        || parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return None;
    }
    Some(parsed)
}

fn loopback(url: &Url) -> bool {
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain("localhost")) => true,
        _ => false,
    }
}

async fn addresses(url: &Url) -> Result<Vec<SocketAddr>, BrowserError> {
    let host = url
        .host_str()
        .ok_or_else(disconnected)?
        .trim_matches(['[', ']']);
    let port = url.port_or_known_default().ok_or_else(disconnected)?;
    let addresses = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| disconnected())?
        .collect::<Vec<_>>();
    if addresses.is_empty()
        || addresses.len() > 32
        || addresses.iter().any(|a| {
            if loopback(url) {
                !a.ip().is_loopback()
            } else {
                PrivateNetworkAccess::Deny.check(a.ip()).is_err()
            }
        })
    {
        return Err(BrowserError::refused("browser_address_denied"));
    }
    Ok(addresses)
}

fn discovery_origin(http: &Url, websocket: &Url) -> bool {
    websocket.scheme()
        == if http.scheme() == "https" {
            "wss"
        } else {
            "ws"
        }
        && http.host() == websocket.host()
        && http.port_or_known_default() == websocket.port_or_known_default()
}

async fn discover(url: Url, auth: Option<&str>) -> Result<Url, BrowserError> {
    if matches!(url.scheme(), "ws" | "wss") {
        return Ok(url);
    }
    let remote = addresses(&url).await?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs(url.host_str().ok_or_else(disconnected)?, &remote)
        .timeout(Duration::from_secs(3))
        .build()
        .map_err(|_| disconnected())?;
    let endpoint = url.join("/json/version").map_err(|_| disconnected())?;
    let mut request = client.get(endpoint);
    if let Some(auth) = auth {
        request = request.bearer_auth(auth);
    }
    let mut response = request.send().await.map_err(|_| disconnected())?;
    if !response.status().is_success() {
        return Err(disconnected());
    }
    let mut content = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| disconnected())? {
        if content.len() + chunk.len() > 65_536 {
            return Err(disconnected());
        }
        content.extend_from_slice(&chunk);
    }
    let data: Value = serde_json::from_slice(&content).map_err(|_| disconnected())?;
    let endpoint = data["webSocketDebuggerUrl"]
        .as_str()
        .and_then(config_url)
        .ok_or_else(disconnected)?;
    if !discovery_origin(&url, &endpoint) {
        return Err(BrowserError::refused("browser_discovery_origin_mismatch"));
    }
    Ok(endpoint)
}

pub(super) async fn source(
    app: &Shared,
    cfg: BrowserConfig,
) -> Result<Arc<dyn Wire>, BrowserError> {
    let (url, child, auth) = match cfg.mode {
        BrowserMode::Disabled => return Err(BrowserError::refused("host_browser_disabled")),
        BrowserMode::ExternalCdp => {
            let url = cfg
                .cdp_url
                .as_deref()
                .and_then(config_url)
                .ok_or_else(disconnected)?;
            let auth = cfg
                .auth
                .as_ref()
                .map(|reference| app.credentials.key(reference))
                .transpose()
                .map_err(|_| BrowserError::refused("browser_credential_unavailable"))?;
            let endpoint = discover(url, auth.as_deref()).await?;
            (endpoint, None, auth)
        }
        BrowserMode::Auto => {
            let (url, child) = launch(&app.root, &cfg).await?;
            (url, Some(child), None)
        }
    };
    timeout(
        Duration::from_secs(10),
        connect(url, auth.as_deref(), child),
    )
    .await
    .map_err(|_| disconnected())?
}

fn browser_executable(configured: Option<&str>) -> PathBuf {
    if let Some(configured) = configured {
        return configured.into();
    }
    #[cfg(target_os = "macos")]
    let paths = [
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
    ];
    #[cfg(windows)]
    let paths = [
        "C:/Program Files/Google/Chrome/Application/chrome.exe",
        "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
    ];
    #[cfg(not(any(target_os = "macos", windows)))]
    let paths = [
        "/usr/bin/chromium",
        "/usr/bin/google-chrome",
        "/usr/bin/chromium-browser",
    ];
    paths
        .into_iter()
        .map(PathBuf::from)
        .find(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from("chromium"))
}

async fn launch(root: &Path, cfg: &BrowserConfig) -> Result<(Url, Child), BrowserError> {
    let profile = root.join("browsers/profile");
    if profile.is_symlink() || profile.parent().is_some_and(Path::is_symlink) {
        return Err(disconnected());
    }
    crate::files::private_dir(&profile).map_err(|_| disconnected())?;
    let selected = profile.join("DevToolsActivePort");
    match tokio::fs::remove_file(&selected).await {
        Ok(()) => (),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Err(_) => return Err(disconnected()),
    }
    let mut command = Command::new(browser_executable(cfg.executable.as_deref()));
    command
        .arg(format!("--user-data-dir={}", profile.display()))
        .args([
            "--remote-debugging-address=127.0.0.1",
            "--remote-debugging-port=0",
            "--no-first-run",
            "--no-default-browser-check",
            "about:blank",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if cfg.headless {
        command.arg("--headless=new");
    }
    if cfg.no_sandbox {
        command.arg("--no-sandbox");
    }
    let mut child = command
        .spawn()
        .map_err(|_| BrowserError::refused("chromium_not_available"))?;
    let endpoint = timeout(Duration::from_secs(12), async {
        loop {
            if child.try_wait().map_err(|_| disconnected())?.is_some() {
                return Err(disconnected());
            }
            if let Ok(metadata) = tokio::fs::symlink_metadata(&selected).await
                && metadata.is_file()
                && metadata.len() <= 256
                && let Ok(data) = tokio::fs::read_to_string(&selected).await
                && let Some((port, path)) = data
                    .lines()
                    .next()
                    .and_then(|port| port.parse::<u16>().ok())
                    .filter(|port| *port > 0)
                    .zip(data.lines().nth(1))
                && path.starts_with("/devtools/browser/")
                && path[18..]
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
            {
                return Url::parse(&format!("ws://127.0.0.1:{port}{path}"))
                    .map_err(|_| disconnected());
            }
            sleep(Duration::from_millis(75)).await;
        }
    })
    .await
    .map_err(|_| disconnected())??;
    Ok((endpoint, child))
}

struct Remote {
    writer: AsyncMutex<SplitSink<Socket, Message>>,
    reader: AsyncMutex<SplitStream<Socket>>,
    child: AsyncMutex<Option<Child>>,
}

async fn connect(
    url: Url,
    auth: Option<&str>,
    child: Option<Child>,
) -> Result<Arc<dyn Wire>, BrowserError> {
    let addresses = addresses(&url).await?;
    let stream = TcpStream::connect(addresses.as_slice())
        .await
        .map_err(|_| disconnected())?;
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|_| disconnected())?;
    if let Some(auth) = auth {
        let mut header = axum::http::HeaderValue::from_str(&format!("Bearer {auth}"))
            .map_err(|_| disconnected())?;
        header.set_sensitive(true);
        request
            .headers_mut()
            .insert(axum::http::header::AUTHORIZATION, header);
    }
    let options = WebSocketConfig::default()
        .max_message_size(Some(16 * 1024 * 1024))
        .max_frame_size(Some(16 * 1024 * 1024));
    let (socket, _) = client_async_tls_with_config(request, stream, Some(options), None)
        .await
        .map_err(|_| disconnected())?;
    let (writer, reader) = socket.split();
    Ok(Arc::new(Remote {
        writer: AsyncMutex::new(writer),
        reader: AsyncMutex::new(reader),
        child: AsyncMutex::new(child),
    }))
}

impl Wire for Remote {
    fn send(
        &self,
        text: String,
        permit: Option<CdpSendPermit>,
    ) -> BoxFuture<'_, Result<(), BrowserError>> {
        Box::pin(async move {
            let mut writer = self.writer.lock().await;
            let mut sink = Pin::new(&mut *writer);
            poll_fn(|cx| sink.as_mut().poll_ready(cx))
                .await
                .map_err(|_| disconnected())?;
            let failure = BrowserError {
                reason: "browser_write_failed",
                dispatch: Dispatch::Unknown,
            };
            let mut message = Some(Message::Text(text.into()));
            let mut send = || {
                sink.as_mut()
                    .start_send(message.take().unwrap())
                    .map_err(|_| failure)
            };
            if let Some(permit) = permit {
                permit.commit(send)?;
            } else {
                send()?;
            }
            writer.flush().await.map_err(|_| failure)
        })
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async move {
            let mut reader = self.reader.lock().await;
            loop {
                match reader.next().await {
                    Some(Ok(Message::Text(text))) => return Ok(Some(text.to_string())),
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
                    _ => return Ok(None),
                }
            }
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = timeout(Duration::from_secs(2), async {
                self.writer.lock().await.close().await
            })
            .await;
            if let Some(mut child) = self.child.lock().await.take() {
                let _ = child.kill().await;
            }
        })
    }
}

pub(super) async fn device(
    app: &Shared,
    id: &str,
    continuity: &str,
) -> Result<Arc<dyn Wire>, BrowserError> {
    let mut slot = None;
    for attempt in 0..6 {
        if let Some(device) = app.envd.browser_device(app, id)
            && let Ok(browser) = device.browser()
        {
            slot = Some(browser);
            break;
        }
        sleep(Duration::from_millis(
            200 * (1 << attempt) + u64::from(rand_byte()),
        ))
        .await;
    }
    let slot = slot.ok_or_else(disconnected)?;
    let tunnel = timeout(Duration::from_secs(125), claim(&slot, continuity))
        .await
        .map_err(|_| disconnected())??;
    Ok(Arc::new(DeviceTunnel(tunnel)))
}

fn rand_byte() -> u8 {
    let mut byte = [0];
    let _ = getrandom::fill(&mut byte);
    byte[0]
}

async fn claim(browser: &BrowserSlot, key: &str) -> Result<Tunnel, BrowserError> {
    let mut state = browser.describe().await.map_err(|_| disconnected())?;
    if !matches!(
        state.descriptor()["phase"].as_str(),
        Some("prepared" | "disconnected" | "preparing" | "awaiting_approval" | "launching")
    ) {
        state = browser
            .prepare(&state, None)
            .await
            .map_err(|_| disconnected())?;
    }
    loop {
        match state.descriptor()["phase"].as_str() {
            Some("prepared" | "disconnected") => {
                return browser
                    .open_resumable(&state, key)
                    .await
                    .map_err(|_| disconnected());
            }
            Some("preparing" | "awaiting_approval" | "launching") => (),
            _ => return Err(disconnected()),
        }
        sleep(Duration::from_secs(1)).await;
        state = browser.describe().await.map_err(|_| disconnected())?;
    }
}

struct DeviceTunnel(Tunnel);
impl Wire for DeviceTunnel {
    fn send(
        &self,
        text: String,
        permit: Option<CdpSendPermit>,
    ) -> BoxFuture<'_, Result<(), BrowserError>> {
        Box::pin(async move {
            self.0
                .send_guarded(text.into(), move |writer| {
                    let mut send = || {
                        writer().map_err(|error| match error {
                            owlagent::envd_client::transport::TransportError::NotAdmitted => {
                                disconnected()
                            }
                            _ => BrowserError {
                                reason: "browser_write_failed",
                                dispatch: Dispatch::Unknown,
                            },
                        })
                    };
                    if let Some(permit) = permit {
                        permit.commit(send)
                    } else {
                        send()
                    }
                })
                .await
                .map_err(|_| disconnected())?
        })
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async {
            self.0
                .receive()
                .await
                .map(|bytes| String::from_utf8(bytes.into()))
                .transpose()
                .map_err(|_| disconnected())
        })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.0.close();
        })
    }
}
