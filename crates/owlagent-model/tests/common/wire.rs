use std::{
    collections::{BTreeMap, VecDeque},
    fmt::Write as _,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use reqwest::header::HeaderName;
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    task::{JoinHandle, JoinSet},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, handshake::derive_accept_key, protocol::Role},
};

pub enum Segment {
    Data(Vec<u8>),
    Pause(oneshot::Receiver<()>),
    Disconnect,
}

impl From<&str> for Segment {
    fn from(value: &str) -> Self {
        Self::Data(value.as_bytes().to_vec())
    }
}

pub enum Action {
    Deferred(oneshot::Receiver<Action>),
    Http {
        status: u16,
        headers: Vec<(String, String)>,
        chunks: Vec<Segment>,
    },
    Upgrade {
        exchanges: Vec<Vec<Segment>>,
        headers: Vec<(String, String)>,
    },
    Disconnect,
}

impl Action {
    pub fn sse(chunks: Vec<Segment>) -> Self {
        Self::Http {
            status: 200,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            chunks,
        }
    }

    pub fn json_error(status: u16, value: &Value) -> Self {
        Self::Http {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            chunks: vec![Segment::Data(value.to_string().into_bytes())],
        }
    }

    pub fn websocket(exchanges: Vec<Vec<Segment>>) -> Self {
        Self::Upgrade {
            exchanges,
            headers: vec![],
        }
    }
}

pub fn sse(frame: &Value) -> Segment {
    Segment::Data(format!("data: {frame}\n\n").into_bytes())
}
pub fn ws(frame: &Value) -> Segment {
    Segment::Data(frame.to_string().into_bytes())
}

#[derive(Clone, Debug)]
pub struct HttpRequest {
    pub line: String,
    pub headers: BTreeMap<String, Vec<String>>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

#[derive(Clone, Debug)]
pub enum Observed {
    Http(HttpRequest),
    Create(Value),
}

#[derive(Default)]
struct Observations {
    accepts: AtomicUsize,
    traffic: Mutex<Vec<Observed>>,
    changed: Notify,
}

impl Observations {
    fn push(&self, entry: Observed) {
        self.traffic.lock().unwrap().push(entry);
        self.changed.notify_one();
    }
}

pub struct Wire {
    address: SocketAddr,
    observations: Arc<Observations>,
    task: JoinHandle<()>,
}

impl Drop for Wire {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Wire {
    pub async fn new(actions: impl IntoIterator<Item = Action>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let observations = Arc::new(Observations::default());
        let server = observations.clone();
        let mut actions: VecDeque<_> = actions.into_iter().collect();
        let task = tokio::spawn(async move {
            let mut handlers = JoinSet::new();
            loop {
                tokio::select! {
                    result = listener.accept() => {
                        let (socket,_) = result.unwrap();
                        server.accepts.fetch_add(1,Ordering::SeqCst);
                        let action = actions.pop_front().unwrap_or(Action::Disconnect);
                        let log = server.clone();
                        handlers.spawn(async move { let _ = handle(socket,action,log).await; });
                    },
                    _ = handlers.join_next(), if !handlers.is_empty() => (),
                }
            }
        });
        Self {
            address,
            observations,
            task,
        }
    }

    pub fn http(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }
    pub fn ws(&self, path: &str) -> String {
        format!("ws://{}{path}", self.address)
    }
    pub const fn port(&self) -> u16 {
        self.address.port()
    }
    pub fn accepts(&self) -> usize {
        self.observations.accepts.load(Ordering::SeqCst)
    }
    pub fn traffic(&self) -> Vec<Observed> {
        self.observations.traffic.lock().unwrap().clone()
    }

    pub async fn wait_for(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let ready = self.observations.changed.notified();
                if self.observations.traffic.lock().unwrap().len() >= count {
                    break;
                }
                ready.await;
            }
        })
        .await
        .unwrap();
    }
}

pub async fn read_request(socket: &mut TcpStream) -> io::Result<HttpRequest> {
    let mut head = Vec::new();
    loop {
        head.push(socket.read_u8().await?);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
        if head.len() >= 64 * 1024 {
            return Err(invalid_request());
        }
    }
    let head = String::from_utf8(head).map_err(|_| invalid_request())?;
    let mut lines = head
        .strip_suffix("\r\n\r\n")
        .ok_or_else(invalid_request)?
        .split("\r\n");
    let line = lines.next().unwrap().to_owned();
    let mut headers = BTreeMap::<String, Vec<String>>::new();
    for line in lines {
        let (name, value) = line.split_once(':').ok_or_else(invalid_request)?;
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid_request())?;
        headers
            .entry(name.as_str().to_owned())
            .or_default()
            .push(value.trim_matches([' ', '\t']).to_owned());
    }
    if headers.contains_key("transfer-encoding") {
        return Err(invalid_request());
    }
    let length: usize = match headers.get("content-length").map(Vec::as_slice) {
        None => 0,
        Some([value]) => value.parse().map_err(|_| invalid_request())?,
        _ => return Err(invalid_request()),
    };
    if length > 2 * 1024 * 1024 {
        return Err(invalid_request());
    }
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await?;
    Ok(HttpRequest {
        line,
        headers,
        body,
    })
}

async fn handle(
    mut socket: TcpStream,
    action: Action,
    observations: Arc<Observations>,
) -> io::Result<()> {
    let request = read_request(&mut socket).await?;
    let action = if let Action::Deferred(rx) = action {
        rx.await.map_err(|_| invalid_request())?
    } else {
        action
    };
    if let Action::Upgrade { exchanges, headers } = action {
        observations.push(Observed::Http(request.clone()));
        let mut ws = upgrade(socket, &request, &headers).await?;
        for reply in exchanges {
            let Some(Ok(Message::Text(create))) = ws.next().await else {
                return Ok(());
            };
            observations.push(Observed::Create(serde_json::from_str(&create).unwrap()));
            for segment in reply {
                match segment {
                    Segment::Data(data) => {
                        if ws
                            .send(Message::Text(String::from_utf8(data).unwrap().into()))
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }
                    }
                    Segment::Pause(release) => {
                        let _ = release.await;
                    }
                    Segment::Disconnect => return Ok(()),
                }
            }
        }
    } else {
        observations.push(Observed::Http(request));
        if let Action::Http {
            status,
            headers,
            chunks,
        } = action
        {
            start_chunked(&mut socket, status, &headers).await?;
            for chunk in chunks {
                match chunk {
                    Segment::Data(bytes) => write_chunk(&mut socket, &bytes).await?,
                    Segment::Pause(release) => {
                        let _ = release.await;
                    }
                    Segment::Disconnect => return Ok(()),
                }
            }
            end_chunked(&mut socket).await?;
        }
    }
    Ok(())
}

fn invalid_request() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid fixture HTTP request")
}

pub async fn upgrade(
    mut socket: TcpStream,
    request: &HttpRequest,
    headers: &[(String, String)],
) -> io::Result<WebSocketStream<TcpStream>> {
    let key = request
        .headers
        .get("sec-websocket-key")
        .and_then(|v| match v.as_slice() {
            [key] => Some(key),
            _ => None,
        })
        .ok_or_else(invalid_request)?;
    let has_token = |name: &str, token: &str| {
        upgrade_tokens(
            request
                .headers
                .get(name)
                .into_iter()
                .flatten()
                .map(|value| Some(value.as_str())),
            token,
        )
    };
    let authority = socket.local_addr()?.to_string();
    if !request.line.starts_with("GET ")
        || !request.body.is_empty()
        || !matches!(request.headers.get("host").map(Vec::as_slice), Some([host]) if host == &authority)
        || !has_token("connection", "upgrade")
        || !has_token("upgrade", "websocket")
        || request
            .headers
            .get("sec-websocket-version")
            .is_none_or(|v| v != &["13"])
        || !STANDARD.decode(key).is_ok_and(|bytes| bytes.len() == 16)
    {
        return Err(invalid_request());
    }
    let accept = derive_accept_key(key.as_bytes());
    write_head(&mut socket, format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: uPgRaDe\r\nUpgrade: WebSocket\r\nSec-WebSocket-Accept: {accept}\r\n"
    ), headers).await?;
    Ok(WebSocketStream::from_raw_socket(socket, Role::Server, None).await)
}

// Validate every list entry, even when an earlier entry already matched.
// An opaque upstream header is represented by None and invalidates the handshake.
pub fn upgrade_tokens<'a>(
    values: impl IntoIterator<Item = Option<&'a str>>,
    expected: &str,
) -> bool {
    let mut found = false;
    for value in values {
        let Some(value) = value else {
            return false;
        };
        for token in value
            .split(',')
            .map(|token| token.trim_matches([' ', '\t']))
        {
            if HeaderName::from_bytes(token.as_bytes()).is_err() {
                return false;
            }
            found |= token.eq_ignore_ascii_case(expected);
        }
    }
    found
}

pub async fn start_chunked(
    socket: &mut TcpStream,
    status: u16,
    headers: &[(String, String)],
) -> io::Result<()> {
    write_head(
        socket,
        format!("HTTP/1.1 {status} fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n"),
        headers,
    )
    .await
}

async fn write_head(
    socket: &mut TcpStream,
    mut head: String,
    headers: &[(String, String)],
) -> io::Result<()> {
    for (name, value) in headers {
        write!(head, "{name}: {value}\r\n").unwrap();
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes()).await
}

pub async fn write_chunk(socket: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    if !bytes.is_empty() {
        socket
            .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
            .await?;
        socket.write_all(bytes).await?;
        socket.write_all(b"\r\n").await?;
    }
    Ok(())
}

pub async fn end_chunked(socket: &mut TcpStream) -> io::Result<()> {
    socket.write_all(b"0\r\n\r\n").await
}
