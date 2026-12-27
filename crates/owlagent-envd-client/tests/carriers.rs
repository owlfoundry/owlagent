use std::{collections::HashMap, num::NonZeroU64, time::Duration};

use bytes::{BufMut as _, Bytes};
use futures_util::{SinkExt as _, StreamExt as _};
use owlagent_core::OperationId;
use owlagent_envd_client::{
    eipd::{Frame, Kind, ResetStatus, Selectors},
    inventory::METHODS,
    protocol::{Effect, Session, SessionId},
    transport::{Client, Config, ReaderKind, TransportError, http, stdio, ws},
};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::{
    io::{
        AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _,
        BufReader,
    },
    net::{TcpListener, TcpStream},
    sync::Notify,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest as _},
};

const AUTH: &str = "test-private-token";
const FRAME_LIMIT: usize = 131_072;
const DEADLINE: Duration = Duration::from_secs(8);

fn config() -> Config {
    Config {
        deadline: DEADLINE,
        ..Config::default()
    }
}

fn initialize() -> Value {
    let golden: Value = serde_json::from_str(include_str!("fixtures/eip-v1/golden.json")).unwrap();
    golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["type"] == "InitializeParams")
        .unwrap()["value"]
        .clone()
}

fn descriptor(session: Option<&str>) -> Value {
    let mut descriptor = json!({
        "device_id":"device-fixture", "generation":7, "path_style":"posix", "directory_discovery": false,
        "available_methods": METHODS.iter().map(|method| method.name).collect::<Vec<_>>(),
        "lifecycle": {"idle_timeout_ms":10000}, "boundary":{"sandbox":{"mode":"disabled"},"egress":"inherit",
            "privilege_gain_blocked":false,"backend":"native", "policy_digest":"0".repeat(64)},
        "limits":{"max_request_bytes":16384,"max_response_bytes":8192,"max_transfer_frame_bytes":131_072,
            "max_concurrent_operations":32,"max_processes":16,"max_operation_duration_ms":30000,
            "max_output_preview_bytes":32768,"max_output_bytes_per_stream":100_000,
            "max_concurrent_file_transfers":16,"max_file_transfer_bytes":10_000_000,"max_file_bytes":10_000_000}
    });
    if let Some(session) = session {
        descriptor["session_id"] = json!(session);
        descriptor["owner_epoch"] = json!(1);
        descriptor["working_directory"] = json!("/test");
        descriptor["system_info"] = json!({"os":"linux"});
        descriptor["execution_features"] = json!({"process_count_limit":false,"memory_bytes_limit":false,
            "cpu_time_limit":false,"signal_interrupt":true,"signal_terminate":true});
    } else {
        descriptor["default_working_directory"] = json!("/test");
    }
    descriptor
}

fn response(request: &Value, result: Value) -> Value {
    let mut response = json!({"jsonrpc":"2.0", "id":request["id"]});
    response["result"] = result;
    if let Some(session) = request.get("eip_session") {
        response["eip_session"] = session.clone();
    }
    response
}

fn file_info(path: &str) -> Value {
    json!({"path":{"path":path},"kind":"file"})
}
fn file_stat(path: &str) -> Value {
    json!({"info":file_info(path)})
}
fn stat_params(path: &str) -> Value {
    json!({"context":{"operation_id":"stat-op"},"path":{"path":path}})
}
fn completion(bytes: &[u8]) -> Value {
    json!({"completion":{"produced_bytes":bytes.len(),"digest":{"algorithm":"sha256","value":hex::encode(Sha256::digest(bytes))}}})
}

fn control_result(request: &Value) -> Value {
    match request["method"].as_str().unwrap() {
        "initialize" => {
            assert!(request.get("eip_session").is_none());
            assert_eq!(request["params"], initialize());
            json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":descriptor(None)})
        }
        "session.open" => {
            assert_eq!(request["eip_max_response_bytes"], 8192);
            assert!(request.get("eip_owner_epoch").is_none());
            assert_eq!(request["params"]["expected_device_id"], "device-fixture");
            let session = request["params"]["configuration"]["working_directory"]
                .as_str()
                .unwrap()
                .trim_start_matches('/');
            json!({"descriptor":descriptor(Some(session))})
        }
        "session.close" => json!({"closed":true}),
        "session.detach" => json!({"detached":true}),
        "session.keepalive" => json!({"alive":true}),
        "operation.cancel" => json!({"status":"cancellation_requested"}),
        "file.stat" => file_stat(request["params"]["path"]["path"].as_str().unwrap()),
        "file.close_reader" | "computer.close_observation" => {
            let handle = request["params"]["reader"].as_str().unwrap();
            assert_eq!(
                request["method"],
                if handle.starts_with("obs-") {
                    "computer.close_observation"
                } else {
                    "file.close_reader"
                }
            );
            let mut result = completion(finite_bytes(handle));
            if handle == "bad-digest" {
                result["completion"]["digest"]["value"] = json!("0".repeat(64));
            }
            if handle == "bad-count" {
                result["completion"]["produced_bytes"] = json!(0);
            }
            result
        }
        "computer.close_screen_stream" => {
            assert_eq!(request["params"]["reader"], "screen");
            json!({"closed":true})
        }
        "file.commit_writer" => {
            assert_eq!(request["params"]["writer"], "commit");
            let bytes = b"written-content";
            assert_eq!(request["params"]["transferred_bytes"], bytes.len());
            assert_eq!(
                request["params"]["transfer_digest"],
                completion(bytes)["completion"]["digest"]
            );
            json!({"info":file_info("/destination"),"transferred_bytes":bytes.len(),
                "transfer_digest":request["params"]["transfer_digest"],"receipt":{"device_id":"device-fixture",
                    "generation":7,"method":"file.commit_writer","operation_id":"commit-op","session_id":"B",
                    "request_digest":"0".repeat(64),"stage":"completed","outcome":"succeeded","observed_at":"2026-08-20T00:00:00Z"}})
        }
        other => panic!("unexpected control method {other}"),
    }
}

async fn boot(client: &Client) -> (Session, Session) {
    let unbound = Session {
        id: SessionId::new("premature").unwrap(),
        owner_epoch: NonZeroU64::MIN,
    };
    assert!(matches!(
        client.open_writer(&unbound, "writer").await,
        Err(TransportError::Attachment)
    ));
    assert!(matches!(
        client.call(None, "device.describe", json!({})).await,
        Err(TransportError::Attachment)
    ));
    client.call(None, "initialize", initialize()).await.unwrap();
    (
        open_session(client, "A").await,
        open_session(client, "B").await,
    )
}

async fn open_session(client: &Client, id: &str) -> Session {
    let result = client.call(None, "session.open", json!({"expected_device_id":"device-fixture","expected_generation":7,
        "configuration":{"working_directory":format!("/{id}")},"required_methods":["file.stat","session.keepalive"]})).await.unwrap();
    assert_eq!(result["descriptor"]["session_id"], id);
    Session {
        id: SessionId::new(id).unwrap(),
        owner_epoch: NonZeroU64::MIN,
    }
}

fn finite_bytes(handle: &str) -> &'static [u8] {
    if handle == "empty" {
        b""
    } else {
        b"fixture-finite-content"
    }
}

fn record(sequence: u64, length: u32) -> Vec<u8> {
    let mut data = b"ESF1".to_vec();
    data.put_u64(sequence);
    data.put_i64(1000);
    data.put_u32(100);
    data.put_u32(150);
    data.put_u32(length);
    data
}

fn screen_pieces(handle: &str) -> Vec<Bytes> {
    match handle {
        "screen" => {
            let mut image = record(1, 384);
            image.resize(416, 7);
            let mut pieces: Vec<_> = image.chunks(11).map(Bytes::copy_from_slice).collect();
            let mut tail = pieces.pop().unwrap().to_vec();
            tail.extend(record(2, 1));
            tail.push(8);
            tail.extend(record(3, 1));
            tail.push(9);
            pieces.push(tail.into());
            pieces
        }
        "screen-oversized" => vec![record(1, 4_194_305).into()],
        "screen-gap" => vec![record(2, 1).into()],
        "screen-tail" => vec![record(1, 3).into(), Bytes::from_static(b"a")],
        _ => panic!("unexpected screen fixture"),
    }
}

async fn verify_readers(client: &Client, session: &Session) {
    for handle in [
        "empty",
        "multi",
        "bad-digest",
        "bad-count",
        "obs-image",
        "obs-size",
    ] {
        let bytes = finite_bytes(handle);
        let kind = match handle {
            "obs-image" => ReaderKind::Observation {
                size_bytes: bytes.len() as u64,
            },
            "obs-size" => ReaderKind::Observation { size_bytes: 1 },
            _ => ReaderKind::File,
        };
        let mut reader = client.open_reader(session, handle, kind).await.unwrap();
        let mut received = Vec::new();
        while let Some(chunk) = reader.next_chunk().await.unwrap() {
            received.extend_from_slice(&chunk);
        }
        assert_eq!(received, bytes);
        let closed = reader.close(&OperationId::new("close-op")).await;
        if matches!(handle, "bad-digest" | "bad-count" | "obs-size") {
            assert!(matches!(closed, Err(TransportError::Integrity)));
        } else {
            closed.unwrap();
        }
    }
    let mut buffered = client
        .open_reader(session, "buffered", ReaderKind::File)
        .await
        .unwrap();
    while buffered.next_chunk().await.unwrap().is_some() {}
    // EOF/END did not accept the bytes or release the candidate.
    buffered.abandon().await.unwrap();
    let kind = ReaderKind::Screen { max_dimension: 200 };
    let mut reader = client.open_reader(session, "screen", kind).await.unwrap();
    for (seq, byte, length) in [(1, 7, 384), (2, 8, 1), (3, 9, 1)] {
        let frame = reader.next_frame().await.unwrap().unwrap();
        assert_eq!((frame.sequence, frame.width, frame.height), (seq, 100, 150));
        assert_eq!(frame.jpeg.as_ref(), vec![byte; length]);
    }
    assert!(reader.next_frame().await.unwrap().is_none());
    reader
        .close(&OperationId::new("close-screen"))
        .await
        .unwrap();
    for handle in ["screen-oversized", "screen-gap", "screen-tail"] {
        let mut reader = client.open_reader(session, handle, kind).await.unwrap();
        assert!(matches!(
            reader.next_frame().await,
            Err(TransportError::Transfer)
        ));
    }
}

async fn verify_commit(client: &Client, session: &Session) {
    let empty = client.open_writer(session, "empty-writer").await.unwrap();
    empty.seal().await.unwrap().abandon().await.unwrap();
    let mut writer = client.open_writer(session, "commit").await.unwrap();
    writer.send(Bytes::from_static(b"written-")).await.unwrap();
    writer.send(Bytes::from_static(b"content")).await.unwrap();
    let sealed = writer.seal().await.unwrap();
    // A successful independent RPC between seal and commit makes the publication order observable.
    client
        .call(Some(session), "file.stat", stat_params("/unpublished"))
        .await
        .unwrap();
    assert_eq!(
        sealed.commit(&OperationId::new("commit-op")).await.unwrap()["receipt"]["outcome"],
        "succeeded"
    );
}

enum Packet {
    Control(Value),
    Binary(Frame),
}

enum Peer {
    Socket(Box<WebSocketStream<TcpStream>>),
    Pipes {
        reader: BufReader<Box<dyn AsyncRead + Send + Unpin>>,
        writer: Box<dyn AsyncWrite + Send + Unpin>,
        fragmented: bool,
        #[cfg(unix)]
        _children: Vec<tokio::process::Child>,
    },
}

impl Peer {
    async fn recv(&mut self) -> Packet {
        timeout(DEADLINE, self.read_packet())
            .await
            .expect("peer packet deadline")
    }

    async fn read_packet(&mut self) -> Packet {
        let (body, binary) = match self {
            Self::Socket(socket) => loop {
                match socket.next().await.unwrap().unwrap() {
                    Message::Text(text) => break (text.into(), false),
                    Message::Binary(body) => break (body, true),
                    Message::Ping(_) | Message::Pong(_) => (),
                    other => panic!("unexpected WS message {other:?}"),
                }
            },
            Self::Pipes { reader, .. } => {
                let mut length = String::new();
                let mut content = String::new();
                let mut end = String::new();
                reader.read_line(&mut length).await.unwrap();
                reader.read_line(&mut content).await.unwrap();
                reader.read_line(&mut end).await.unwrap();
                assert_eq!(end, "\r\n");
                let size: usize = length
                    .strip_prefix("Content-Length: ")
                    .unwrap()
                    .trim()
                    .parse()
                    .unwrap();
                let binary = content == "Content-Type: application/vnd.a13n.eip-data\r\n";
                assert!(binary || content == "Content-Type: application/json; charset=utf-8\r\n");
                let mut body = vec![0; size];
                reader.read_exact(&mut body).await.unwrap();
                (body.into(), binary)
            }
        };
        if binary {
            Packet::Binary(Frame::decode(&body, FRAME_LIMIT).unwrap())
        } else {
            let request = owlagent_envd_client::protocol::decode_request(&body, 1 << 20).unwrap();
            assert!(request.response_limit >= 4096);
            Packet::Control(serde_json::from_slice(&body).unwrap())
        }
    }

    async fn send(&mut self, body: Bytes, binary: bool) {
        match self {
            Self::Socket(socket) => socket
                .send(if binary {
                    Message::Binary(body)
                } else {
                    Message::Text(body.try_into().unwrap())
                })
                .await
                .unwrap(),
            Self::Pipes {
                writer, fragmented, ..
            } => {
                let mut message = format!(
                    "Content-Length: {}\r\nContent-Type: {}\r\n\r\n",
                    body.len(),
                    if binary {
                        "application/vnd.a13n.eip-data"
                    } else {
                        "application/json"
                    }
                )
                .into_bytes();
                message.extend_from_slice(&body);
                if *fragmented {
                    for byte in message {
                        writer.write_u8(byte).await.unwrap();
                        tokio::task::yield_now().await;
                    }
                } else {
                    writer.write_all(&message).await.unwrap();
                }
                writer.flush().await.unwrap();
            }
        }
    }

    async fn control(&mut self) -> Value {
        let Packet::Control(request) = self.recv().await else {
            panic!("expected control packet; data window must be stalled")
        };
        request
    }
    async fn answer(&mut self, request: &Value, value: Value) {
        self.send(response(request, value).to_string().into(), false)
            .await;
    }
    async fn handle_control(&mut self, expected: &str) {
        let request = self.control().await;
        assert_eq!(request["method"], expected);
        self.answer(&request, control_result(&request)).await;
    }
    async fn data(&mut self, expected: Kind) -> Frame {
        let Packet::Binary(frame) = self.recv().await else {
            panic!("expected {expected:?} EIPD frame")
        };
        assert_eq!(frame.kind, expected);
        frame
    }
    async fn frame(
        &mut self,
        selectors: &Selectors,
        kind: Kind,
        offset: u64,
        payload: Bytes,
        reset: Option<ResetStatus>,
    ) {
        let frame = Frame {
            selectors: selectors.clone(),
            kind,
            reset,
            offset,
            payload,
        };
        self.send(frame.encode(FRAME_LIMIT).unwrap(), true).await;
    }
    async fn attach(&mut self, handle: &str) -> Selectors {
        let frame = self.data(Kind::Attach).await;
        assert_eq!(frame.selectors.handle(), handle);
        self.frame(&frame.selectors, Kind::Attached, 0, Bytes::new(), None)
            .await;
        frame.selectors
    }
    async fn read_transfer(&mut self, handle: &str, chunks: Vec<Bytes>, invalid_header: bool) {
        let selectors = self.attach(handle).await;
        let mut total = 0;
        for chunk in chunks {
            let size = chunk.len();
            self.frame(&selectors, Kind::Chunk, total, chunk, None)
                .await;
            total += size as u64;
            let frame = self
                .data(if invalid_header {
                    Kind::Reset
                } else {
                    Kind::Credit
                })
                .await;
            assert_eq!(frame.selectors, selectors);
            if invalid_header {
                self.frame(&selectors, Kind::Reset, total, Bytes::new(), frame.reset)
                    .await;
                return;
            }
            assert_eq!(frame.offset, total);
        }
        self.frame(&selectors, Kind::End, total, Bytes::new(), None)
            .await;
    }
}

async fn reverse_socket() -> (Client, Peer) {
    reverse_socket_with(config()).await
}

async fn reverse_socket_with(settings: Config) -> (Client, Peer) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let host = tokio::spawn(async move {
        let stream = listener.accept().await.unwrap().0;
        ws::accept(stream, settings, DEADLINE, |auth| {
            assert!(auth.is_sensitive());
            auth == format!("Bearer {AUTH}").as_str()
        })
        .await
        .unwrap()
    });
    let mut request = format!("ws://{addr}/eip").into_client_request().unwrap();
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {AUTH}").parse().unwrap());
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "eip.v1".parse().unwrap());
    let (socket, response) = client_async(request, TcpStream::connect(addr).await.unwrap())
        .await
        .unwrap();
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "eip.v1");
    (host.await.unwrap(), Peer::Socket(Box::new(socket)))
}

#[cfg(unix)]
fn process_pipes() -> (Client, Peer) {
    use std::process::Stdio;
    use tokio::process::Command;
    let child = || {
        Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let (mut toward_peer, mut toward_host) = (child(), child());
    let client = stdio::bind(
        toward_host.stdout.take().unwrap(),
        toward_peer.stdin.take().unwrap(),
        config(),
    )
    .unwrap();
    let peer = Peer::Pipes {
        reader: BufReader::new(Box::new(toward_peer.stdout.take().unwrap())),
        writer: Box::new(toward_host.stdin.take().unwrap()),
        fragmented: false,
        _children: vec![toward_peer, toward_host],
    };
    (client, peer)
}

fn fragmented_pipes() -> (Client, Peer) {
    let (host, peer) = tokio::io::duplex(256);
    let (host_read, host_write) = tokio::io::split(host);
    let (read, write) = tokio::io::split(peer);
    (
        stdio::bind(host_read, host_write, config()).unwrap(),
        Peer::Pipes {
            reader: BufReader::new(Box::new(read)),
            writer: Box::new(write),
            fragmented: true,
            #[cfg(unix)]
            _children: Vec::new(),
        },
    )
}

async fn framed_readers(mut peer: Peer) -> Peer {
    for method in ["initialize", "session.open", "session.open"] {
        peer.handle_control(method).await;
    }
    for handle in [
        "empty",
        "multi",
        "bad-digest",
        "bad-count",
        "obs-image",
        "obs-size",
    ] {
        let chunks = finite_bytes(handle)
            .chunks(3)
            .map(Bytes::copy_from_slice)
            .collect();
        peer.read_transfer(handle, chunks, false).await;
        peer.handle_control(if handle.starts_with("obs-") {
            "computer.close_observation"
        } else {
            "file.close_reader"
        })
        .await;
    }
    peer.read_transfer(
        "buffered",
        vec![Bytes::from_static(b"already buffered")],
        false,
    )
    .await;
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(reset.selectors.handle(), "buffered");
    peer.frame(
        &reset.selectors,
        Kind::Reset,
        reset.offset,
        Bytes::new(),
        reset.reset,
    )
    .await;
    peer.read_transfer("screen", screen_pieces("screen"), false)
        .await;
    peer.handle_control("computer.close_screen_stream").await;
    for handle in ["screen-oversized", "screen-gap", "screen-tail"] {
        let trailing = handle == "screen-tail";
        peer.read_transfer(handle, screen_pieces(handle), !trailing)
            .await;
        if trailing {
            let reset = peer.data(Kind::Reset).await;
            peer.frame(
                &reset.selectors,
                Kind::Reset,
                reset.offset,
                Bytes::new(),
                reset.reset,
            )
            .await;
        }
    }
    let empty = peer.attach("empty-writer").await;
    assert_eq!(peer.data(Kind::End).await.offset, 0);
    peer.frame(&empty, Kind::EndAck, 0, Bytes::new(), None)
        .await;
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(reset.selectors, empty);
    peer.frame(&empty, Kind::Reset, 0, Bytes::new(), reset.reset)
        .await;
    let selectors = peer.attach("commit").await;
    let mut sent = Vec::new();
    for _ in 0..2 {
        let data = peer.data(Kind::Chunk).await;
        assert_eq!(data.offset, sent.len() as u64);
        sent.extend_from_slice(&data.payload);
    }
    assert_eq!(sent, b"written-content");
    peer.frame(
        &selectors,
        Kind::Credit,
        sent.len() as u64,
        Bytes::new(),
        None,
    )
    .await;
    assert_eq!(peer.data(Kind::End).await.offset, sent.len() as u64);
    peer.frame(
        &selectors,
        Kind::EndAck,
        sent.len() as u64,
        Bytes::new(),
        None,
    )
    .await;
    peer.handle_control("file.stat").await;
    peer.handle_control("file.commit_writer").await;
    peer
}

async fn framed_conformance(client: Client, peer: Peer) {
    // Keep the actual pipe/socket ownership until both sides complete.
    let server = framed_readers(peer);
    let host = async move {
        let (_, session) = boot(&client).await;
        verify_readers(&client, &session).await;
        verify_commit(&client, &session).await;
    };
    timeout(DEADLINE, async {
        tokio::join!(host, server);
    })
    .await
    .unwrap();
}

async fn stall_writer(client: Client, a: Session) {
    let mut writer = client.open_writer(&a, "stalled").await.unwrap();
    for _ in 0..9 {
        writer.send(Bytes::from_static(b"xx")).await.unwrap();
    }
    let sealed = writer.seal().await.unwrap();
    sealed.abandon().await.unwrap();
}

async fn framed_progress(client: Client, mut peer: Peer) {
    let (a, b) = {
        let mock = async {
            for method in ["initialize", "session.open", "session.open"] {
                peer.handle_control(method).await;
            }
        };
        let (sessions, ()) = tokio::join!(boot(&client), mock);
        sessions
    };
    let late_client = client.clone();
    let session = a.clone();
    let late = tokio::spawn(async move {
        late_client
            .call(Some(&session), "file.stat", stat_params("/late"))
            .await
    });
    let old = peer.control().await;
    late.abort();
    assert!(late.await.unwrap_err().is_cancelled());
    let (live_result, ()) = tokio::join!(
        client.call(Some(&a), "file.stat", stat_params("/new")),
        async {
            let new = peer.control().await;
            assert_ne!(old["id"], new["id"]);
            peer.answer(&old, control_result(&old)).await;
            peer.answer(&new, control_result(&new)).await;
        }
    );
    assert_eq!(live_result.unwrap(), file_stat("/new"));

    let mut stalled = Box::pin(stall_writer(client.clone(), a.clone()));
    let data = async {
        let selectors = peer.attach("stalled").await;
        for offset in (0..16).step_by(2) {
            assert_eq!(peer.data(Kind::Chunk).await.offset, offset);
        }
        selectors
    };
    let selectors = tokio::select! { result = data => result, () = &mut stalled => panic!("stalled writer finished") };
    let progress = async {
        let (result, ()) = tokio::join!(
            client.call(Some(&b), "file.stat", stat_params("/separate")),
            peer.handle_control("file.stat")
        );
        assert_eq!(result.unwrap(), file_stat("/separate"));
        let (result, ()) = tokio::join!(
            client.call(
                Some(&a),
                "operation.cancel",
                json!({"context":{"operation_id":"cancel"},"target_operation_id":"previous"})
            ),
            peer.handle_control("operation.cancel")
        );
        assert_eq!(result.unwrap()["status"], "cancellation_requested");
        let (result, ()) = tokio::join!(
            client.call(Some(&b), "session.keepalive", json!({})),
            peer.handle_control("session.keepalive")
        );
        assert_eq!(result.unwrap()["alive"], true);
        let bad_sender = async {
            let mut bad = client.open_writer(&b, "bad-credit").await.unwrap();
            bad.send(Bytes::from_static(b"abc")).await.unwrap();
            assert!(matches!(bad.seal().await, Err(TransportError::Transfer)));
        };
        let bad_mock = async {
            let bad = peer.attach("bad-credit").await;
            assert_eq!(peer.data(Kind::Chunk).await.selectors, bad);
            peer.frame(&bad, Kind::Credit, 2, Bytes::new(), None).await;
            let reset = peer.data(Kind::Reset).await;
            assert_eq!(reset.selectors, bad);
            assert_eq!(reset.reset, Some(ResetStatus::Protocol));
            peer.frame(&bad, Kind::Reset, 3, Bytes::new(), reset.reset)
                .await;
        };
        tokio::join!(bad_sender, bad_mock);
        peer.frame(&selectors, Kind::Credit, 8, Bytes::new(), None)
            .await;
        assert_eq!(peer.data(Kind::Chunk).await.offset, 16);
        peer.frame(&selectors, Kind::Credit, 18, Bytes::new(), None)
            .await;
        let end = peer.data(Kind::End).await;
        assert_eq!(end.offset, 18);
        peer.frame(&selectors, Kind::EndAck, 18, Bytes::new(), None)
            .await;
        let reset = peer.data(Kind::Reset).await;
        assert_eq!(reset.selectors, selectors);
        assert_eq!(reset.reset, Some(ResetStatus::Cancelled));
        peer.frame(&selectors, Kind::Reset, 18, Bytes::new(), reset.reset)
            .await;
    };
    tokio::join!(&mut stalled, progress);

    framed_error_isolation(&client, &mut peer, &a, &b).await;
}

async fn framed_error_isolation(client: &Client, peer: &mut Peer, a: &Session, b: &Session) {
    let (invalid, ()) = tokio::join!(
        client.call(Some(a), "file.stat", stat_params("/malformed")),
        async {
            let request = peer.control().await;
            let frame = response(&request, file_stat("/malformed"))
                .to_string()
                .replace("\"kind\":\"file\"", "\"kind\":\"file\",\"kind\":\"dir\"");
            peer.send(frame.into(), false).await;
        }
    );
    assert!(matches!(invalid, Err(TransportError::InvalidResponse(_))));
    let (valid, ()) = tokio::join!(
        client.call(Some(b), "file.stat", stat_params("/after-malformed")),
        peer.handle_control("file.stat")
    );
    assert_eq!(valid.unwrap(), file_stat("/after-malformed"));
    let (failure, ()) = tokio::join!(
        client.call(Some(b), "file.stat", stat_params("/unrouteable")),
        async {
            peer.control().await;
            peer.send(Bytes::from_static(b"EIPD"), true).await;
        }
    );
    let error = failure.unwrap_err();
    assert!(matches!(error, TransportError::Disconnected));
    assert_eq!(error.effect(), Effect::UnknownEffect);
}

#[tokio::test]
async fn ws_loopback_file_and_live_screen_conformance() {
    let (client, peer) = reverse_socket().await;
    framed_conformance(client, peer).await;
}

#[tokio::test]
async fn ws_loopback_control_and_transfer_isolation() {
    let (client, peer) = reverse_socket().await;
    timeout(DEADLINE, framed_progress(client, peer))
        .await
        .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn os_process_pipes_file_and_live_screen_conformance() {
    let (client, peer) = process_pipes();
    framed_conformance(client, peer).await;
}

#[cfg(unix)]
#[tokio::test]
async fn os_process_pipes_control_and_transfer_isolation() {
    let (client, peer) = process_pipes();
    timeout(DEADLINE, framed_progress(client, peer))
        .await
        .unwrap();
}

#[tokio::test]
async fn stdio_duplex_accepts_bytewise_fragmentation() {
    let (client, mut peer) = fragmented_pipes();
    timeout(DEADLINE, async {
        let mock = async {
            for method in ["initialize", "session.open", "session.open"] {
                peer.handle_control(method).await;
            }
        };
        tokio::join!(boot(&client), mock);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reverse_ws_rejects_wrong_upgrade_and_redacts_credential() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let host = tokio::spawn(async move {
        ws::accept(
            listener.accept().await.unwrap().0,
            config(),
            DEADLINE,
            |_| false,
        )
        .await
    });
    let mut request = format!("ws://{addr}/eip").into_client_request().unwrap();
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {AUTH}").parse().unwrap());
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "eip.v1, other".parse().unwrap());
    assert!(
        client_async(request, TcpStream::connect(addr).await.unwrap())
            .await
            .is_err()
    );
    let error = host.await.unwrap().unwrap_err();
    assert!(matches!(error, TransportError::Rejected));
    assert!(!format!("{error:?} {error}").contains(AUTH));
}

struct HttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Bytes,
}

async fn http_read(stream: &mut BufReader<TcpStream>) -> HttpRequest {
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    let mut request_line = line.split_whitespace();
    let method = request_line.next().unwrap().to_owned();
    let path = request_line.next().unwrap().to_owned();
    assert_eq!(request_line.next(), Some("HTTP/1.1"));
    let mut headers = HashMap::new();
    loop {
        line.clear();
        stream.read_line(&mut line).await.unwrap();
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.split_once(':').unwrap();
        assert!(
            headers
                .insert(key.to_ascii_lowercase(), value.trim().to_owned())
                .is_none()
        );
    }
    let mut body = Vec::new();
    if headers
        .get("transfer-encoding")
        .is_some_and(|value| value == "chunked")
    {
        loop {
            line.clear();
            stream.read_line(&mut line).await.unwrap();
            let length = usize::from_str_radix(line.trim(), 16).unwrap();
            if length == 0 {
                assert_eq!(stream.read_u16().await.unwrap(), 0x0d0a);
                break;
            }
            let start = body.len();
            body.resize(start + length, 0);
            stream.read_exact(&mut body[start..]).await.unwrap();
            assert_eq!(stream.read_u16().await.unwrap(), 0x0d0a);
        }
    } else if let Some(size) = headers.get("content-length") {
        body.resize(size.parse().unwrap(), 0);
        stream.read_exact(&mut body).await.unwrap();
    }
    HttpRequest {
        method,
        path,
        headers,
        body: body.into(),
    }
}

async fn http_chunks(stream: &mut BufReader<TcpStream>, chunks: Vec<Bytes>) {
    stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
    for data in chunks {
        stream
            .write_all(format!("{:x}\r\n", data.len()).as_bytes())
            .await
            .unwrap();
        stream.write_all(&data).await.unwrap();
        stream.write_all(b"\r\n").await.unwrap();
        tokio::task::yield_now().await;
    }
    stream.write_all(b"0\r\n\r\n").await.unwrap();
}

#[derive(Default)]
struct HttpState {
    slow_closed: Notify,
    orphan_requested: Notify,
    orphan_release: Notify,
    orphan_cleaned: Notify,
    sealed: std::sync::atomic::AtomicBool,
    committed: std::sync::atomic::AtomicBool,
}

async fn http_peer(stream: TcpStream, state: &HttpState) {
    use std::sync::atomic::Ordering::SeqCst;
    let mut stream = BufReader::new(stream);
    let request = http_read(&mut stream).await;
    assert_eq!(request.headers["authorization"], format!("Bearer {AUTH}"));
    assert!(!request.headers.contains_key("cookie"));
    match request.path.as_str() {
        "/eip/control" => {
            assert_eq!(request.method, "POST");
            assert_eq!(request.headers["content-type"], "application/json");
            assert!(!request.headers.contains_key("eip-session"));
            let value: Value = serde_json::from_slice(&request.body).unwrap();
            if value["params"]["path"]["path"] == "/redirect" {
                stream.write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                return;
            }
            if value["method"] == "file.commit_writer" {
                assert!(state.sealed.load(SeqCst));
                state.committed.store(true, SeqCst);
            }
            if value["params"]["path"]["path"] == "/unpublished" {
                assert!(!state.committed.load(SeqCst));
            }
            let result = if value["method"] == "computer.open_screen_stream" {
                state.orphan_requested.notify_one();
                state.orphan_release.notified().await;
                json!({"reader":"http-orphan-screen", "target_id":"display", "display_width":800, "display_height":600,"mime_type":"image/jpeg"})
            } else {
                control_result(&value)
            };
            let body = response(&value, result).to_string();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
        "/eip/transfer" => {
            assert_eq!(request.headers["content-type"], "application/octet-stream");
            assert_eq!(request.headers["eip-session"], "B");
            let handle = request.headers["eip-transfer-handle"].as_str();
            let direction = request.headers["eip-transfer-direction"].as_str();
            if request.method == "DELETE" {
                assert!(request.body.is_empty());
                if handle == "slow" {
                    state.slow_closed.notify_one();
                } else if handle == "http-orphan-screen" {
                    assert_eq!(direction, "read");
                    state.orphan_cleaned.notify_one();
                } else if handle == "buffered" {
                    assert_eq!(direction, "read");
                } else if handle == "empty-writer" {
                    assert_eq!(direction, "write");
                }
                stream
                    .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            } else if direction == "write" {
                assert_eq!(request.method, "POST");
                if handle == "empty-writer" {
                    assert_eq!(request.body, b"".as_slice());
                } else {
                    assert_eq!(handle, "commit");
                    assert_eq!(request.body, b"written-content".as_slice());
                    state.sealed.store(true, SeqCst);
                }
                stream
                    .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
            } else {
                assert_eq!(direction, "read");
                assert!(request.body.is_empty());
                if handle == "slow" {
                    assert_eq!(request.method, "POST");
                    stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await.unwrap();
                    // Hold the stream open until the separate DELETE arrives.
                    state.slow_closed.notified().await;
                } else if handle.starts_with("screen") {
                    assert_eq!(request.method, "GET");
                    http_chunks(&mut stream, screen_pieces(handle)).await;
                } else {
                    assert_eq!(request.method, "POST");
                    http_chunks(
                        &mut stream,
                        finite_bytes(handle)
                            .chunks(3)
                            .map(Bytes::copy_from_slice)
                            .collect(),
                    )
                    .await;
                }
            }
        }
        path => panic!("unexpected HTTP path {path}; redirects must not be followed"),
    }
}

#[tokio::test]
async fn http_loopback_method_body_integrity_and_independent_delete() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = http::connect_with_access(
        &format!("http://{}", listener.local_addr().unwrap()),
        AUTH,
        false,
        config(),
        owlagent_core::PrivateNetworkAccess::AllowLocal,
    )
    .unwrap();
    let state = std::sync::Arc::new(HttpState::default());
    let observed = state.clone();
    let mut peers = tokio::task::JoinSet::new();
    let host = async {
        let (_, b) = boot(&client).await;
        let slow = client
            .open_reader(&b, "slow", ReaderKind::File)
            .await
            .unwrap();
        assert_eq!(
            client
                .call(Some(&b), "file.stat", stat_params("/fast"))
                .await
                .unwrap(),
            file_stat("/fast")
        );
        slow.abandon().await.unwrap();
        assert!(
            client
                .call(Some(&b), "file.stat", stat_params("/redirect"))
                .await
                .is_err()
        );
        let c = client.clone();
        let scope = b.clone();
        let pending = tokio::spawn(async move {
            c.call(
                Some(&scope),
                "computer.open_screen_stream",
                json!({"context":{"operation_id":"cancel-http-open"}}),
            )
            .await
        });
        state.orphan_requested.notified().await;
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        state.orphan_release.notify_one();
        state.orphan_cleaned.notified().await;
        assert_eq!(
            client
                .call(Some(&b), "session.keepalive", json!({}))
                .await
                .unwrap()["alive"],
            true
        );
        verify_readers(&client, &b).await;
        verify_commit(&client, &b).await;
    };
    timeout(DEADLINE, async {
        tokio::pin!(host);
        loop {
            tokio::select! {
                () = &mut host => break,
                accepted = listener.accept() => {
                    let observed = observed.clone();
                    peers.spawn(async move { http_peer(accepted.unwrap().0, &observed).await; });
                }
                completed = peers.join_next(), if !peers.is_empty() => { completed.unwrap().unwrap(); }
            }
        }
    }).await.unwrap();
    // Dropped invalid readers may still be issuing their scoped DELETEs; read any settled server outcomes.
    while let Some(result) = peers.try_join_next() {
        result.unwrap();
    }
    assert!(state.committed.load(std::sync::atomic::Ordering::SeqCst));
}

#[test]
fn http_endpoint_policy_never_formats_credentials_or_urls() {
    for source in [
        "http://198.51.100.1",
        "http://10.0.0.2",
        "https://test-private-token@localhost",
        "https://localhost/?secret=test-private-token",
        "https://localhost/#test-private-token",
    ] {
        let error = http::connect(source, AUTH, false, config()).unwrap_err();
        assert_eq!(error.effect(), Effect::NotDispatched);
        assert!(!format!("{error:?} {error}").contains(AUTH));
    }
    assert!(
        http::connect_with_access(
            "http://10.0.0.2",
            AUTH,
            true,
            config(),
            owlagent_core::PrivateNetworkAccess::AllowLocal
        )
        .is_ok()
    );
    assert!(http::connect("http://198.51.100.1", AUTH, true, config()).is_err());
}

async fn ws_ready(deadline: Duration) -> (Client, Peer, Session, Session) {
    let (client, mut peer) = reverse_socket_with(Config {
        deadline,
        ..config()
    })
    .await;
    let ((a, b), ()) = tokio::join!(boot(&client), async {
        for method in ["initialize", "session.open", "session.open"] {
            peer.handle_control(method).await;
        }
    });
    (client, peer, a, b)
}

async fn keepalive(client: &Client, peer: &mut Peer, scope: &Session) {
    let (alive, ()) = tokio::join!(
        client.call(Some(scope), "session.keepalive", json!({})),
        peer.handle_control("session.keepalive")
    );
    assert_eq!(alive.unwrap()["alive"], true);
}

#[tokio::test]
async fn late_reset_after_screen_close_preserves_both_sessions() {
    let (client, mut peer, a, b) = ws_ready(DEADLINE).await;
    let (reader, selectors) = tokio::join!(
        client.open_reader(&a, "screen", ReaderKind::Screen { max_dimension: 300 }),
        peer.attach("screen")
    );
    let operation = OperationId::new("close-screen");
    let (closed, ()) = tokio::join!(
        reader.unwrap().close(&operation),
        peer.handle_control("computer.close_screen_stream")
    );
    closed.unwrap();
    peer.frame(
        &selectors,
        Kind::Reset,
        0,
        Bytes::new(),
        Some(ResetStatus::Cancelled),
    )
    .await;
    keepalive(&client, &mut peer, &b).await;
    keepalive(&client, &mut peer, &a).await;
}

#[tokio::test]
async fn scoped_bad_route_or_payload_fences_only_that_session() {
    for violation in ["duplicate", "nested-duplicate", "unknown-handle"] {
        let (client, mut peer, a, b) = ws_ready(DEADLINE).await;
        let c = client.clone();
        let a_for_call = a.clone();
        let waiter = tokio::spawn(async move {
            c.call(Some(&a_for_call), "file.stat", stat_params("/pending"))
                .await
        });
        let pending = peer.control().await;
        match violation {
            "duplicate" => {
                let (result, duplicate) = tokio::join!(
                    client.call(Some(&a), "file.stat", stat_params("/completed")),
                    async {
                        let done = peer.control().await;
                        peer.answer(&done, control_result(&done)).await;
                        done
                    }
                );
                result.unwrap();
                peer.answer(&duplicate, control_result(&duplicate)).await;
            }
            "nested-duplicate" => {
                let (result, ()) = tokio::join!(
                    client.call(Some(&a), "file.stat", stat_params("/bad")),
                    async {
                        let bad = peer.control().await;
                        let body = response(&bad, control_result(&bad))
                            .to_string()
                            .replace("\"kind\":\"file\"", "\"kind\":\"file\",\"kind\":\"file\"");
                        peer.send(body.into(), false).await;
                    }
                );
                assert!(matches!(result, Err(TransportError::InvalidResponse(_))));
            }
            _ => {
                let unknown = Selectors::new("A", "not-owned").unwrap();
                peer.frame(
                    &unknown,
                    Kind::Reset,
                    0,
                    Bytes::new(),
                    Some(ResetStatus::Cancelled),
                )
                .await;
            }
        }
        keepalive(&client, &mut peer, &b).await;
        assert!(matches!(
            waiter.await.unwrap(),
            Err(TransportError::Disconnected)
        ));
        assert!(matches!(
            client.call(Some(&a), "session.keepalive", json!({})).await,
            Err(TransportError::Attachment)
        ));
        // A response for the cancelled in-flight sibling stays retired.
        peer.answer(&pending, control_result(&pending)).await;
        keepalive(&client, &mut peer, &b).await;
    }
}

#[tokio::test]
async fn unclaimed_sessions_and_screen_reader_cleanup_the_exact_resource() {
    let (client, mut peer, a, b) = ws_ready(Duration::from_millis(300)).await;
    let c = client.clone();
    let fresh = tokio::spawn(async move {
        c.call(
            None,
            "session.open",
            json!({"expected_device_id":"device-fixture","expected_generation":7,
        "configuration":{"working_directory":"/orphan"}}),
        )
        .await
    });
    let opened = peer.control().await;
    assert!(matches!(
        fresh.await.unwrap(),
        Err(TransportError::Disconnected)
    ));
    peer.answer(&opened, control_result(&opened)).await;
    let cleanup = peer.control().await;
    assert_eq!(cleanup["method"], "session.close");
    assert_eq!(cleanup["eip_session"], "orphan");
    peer.answer(&cleanup, control_result(&cleanup)).await;

    let c = client.clone();
    let mut attach = a.clone();
    attach.owner_epoch = NonZeroU64::new(2).unwrap();
    let takeover =
        tokio::spawn(async move { c.call(Some(&attach), "session.attach", json!({})).await });
    let opened = peer.control().await;
    takeover.abort();
    assert!(takeover.await.unwrap_err().is_cancelled());
    let mut rebound = descriptor(Some("A"));
    rebound["owner_epoch"] = json!(2);
    peer.answer(&opened, json!({"descriptor": rebound})).await;
    let cleanup = peer.control().await;
    assert_eq!(cleanup["method"], "session.detach");
    assert_eq!(cleanup["eip_session"], "A");
    assert_eq!(cleanup["eip_owner_epoch"], 2);
    peer.answer(&cleanup, control_result(&cleanup)).await;

    let c = client.clone();
    let scope = b.clone();
    let abandoned = tokio::spawn(async move {
        c.call(
            Some(&scope),
            "computer.open_screen_stream",
            json!({"context":{"operation_id":"orphan-screen"}}),
        )
        .await
    });
    let opened = peer.control().await;
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());
    peer.answer(&opened, json!({"reader":"orphan-screen", "target_id":"display", "display_width":800, "display_height":600, "mime_type":"image/jpeg"})).await;
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(
        reset.selectors,
        Selectors::new("B", "orphan-screen").unwrap()
    );
    assert_eq!(reset.reset, Some(ResetStatus::Cancelled));
    peer.frame(&reset.selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
        .await;
    keepalive(&client, &mut peer, &b).await;
}

fn writer_open_params() -> Value {
    json!({"context":{"operation_id":"open-writer"},"path":{"path":"/target"},"mode":"create"})
}

fn writer_opened(handle: &str) -> Value {
    json!({"writer":handle,"max_transfer_bytes":1024,"expires_at":"2026-08-20T00:00:00Z"})
}

async fn attach_session(client: &Client, peer: &mut Peer, scope: &Session) {
    let (attached, ()) = tokio::join!(
        client.call(Some(scope), "session.attach", json!({})),
        async {
            let request = peer.control().await;
            assert_eq!(request["method"], "session.attach");
            assert_eq!(request["eip_session"], scope.id.as_str());
            assert_eq!(request["eip_owner_epoch"], scope.owner_epoch.get());
            let mut descriptor = descriptor(Some(scope.id.as_str()));
            descriptor["owner_epoch"] = json!(scope.owner_epoch);
            peer.answer(&request, json!({"descriptor":descriptor}))
                .await;
        }
    );
    attached.unwrap();
}

#[tokio::test]
async fn writer_open_settles_during_a_takeover_that_is_rejected() {
    for cancelled in [false, true] {
        let (client, mut peer, a, b) = ws_ready(DEADLINE).await;
        let owner = client.clone();
        let original = a.clone();
        let open = tokio::spawn(async move {
            owner
                .call(Some(&original), "file.open_writer", writer_open_params())
                .await
        });
        let writer = peer.control().await;
        assert_eq!(writer["method"], "file.open_writer");
        assert_eq!(writer["eip_owner_epoch"], 1);

        let owner = client.clone();
        let next = Session {
            id: a.id.clone(),
            owner_epoch: NonZeroU64::new(2).unwrap(),
        };
        let proposal = next.clone();
        let attach = tokio::spawn(async move {
            owner
                .call(Some(&proposal), "session.attach", json!({}))
                .await
        });
        let takeover = peer.control().await;
        assert_eq!(takeover["method"], "session.attach");
        assert_eq!(takeover["eip_owner_epoch"], 2);

        let open = if cancelled {
            open.abort();
            assert!(open.await.unwrap_err().is_cancelled());
            None
        } else {
            Some(open)
        };
        peer.answer(&writer, writer_opened("writer-during-attach"))
            .await;

        if let Some(open) = open {
            assert_eq!(
                open.await.unwrap().unwrap()["writer"],
                "writer-during-attach"
            );
        } else {
            let reset = peer.data(Kind::Reset).await;
            assert_eq!(
                reset.selectors,
                Selectors::new("A", "writer-during-attach").unwrap()
            );
            assert_eq!(reset.reset, Some(ResetStatus::Cancelled));
            peer.frame(&reset.selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
                .await;
        }
        let rejected = json!({"jsonrpc":"2.0", "id":takeover["id"], "eip_session":"A",
            "error":{"code":-32060,"message":"conflict","data":{"error_type":"conflict",
                "retry_hint":"never","dispatch_stage":"pre_dispatch"}}});
        peer.send(rejected.to_string().into(), false).await;
        let error = attach.await.unwrap().unwrap_err();
        assert!(matches!(error, TransportError::Remote(_)));
        assert_eq!(error.effect(), Effect::NotDispatched);

        if !cancelled {
            let (data, selectors) = tokio::join!(
                client.open_writer(&a, "writer-during-attach"),
                peer.attach("writer-during-attach")
            );
            let (cleanup, ()) = tokio::join!(data.unwrap().abandon(), async {
                let reset = peer.data(Kind::Reset).await;
                assert_eq!(reset.selectors, selectors);
                peer.frame(&selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
                    .await;
            });
            cleanup.unwrap();
        }
        keepalive(&client, &mut peer, &a).await;
        attach_session(&client, &mut peer, &next).await;
        keepalive(&client, &mut peer, &next).await;
        keepalive(&client, &mut peer, &b).await;
    }
}

#[tokio::test]
async fn writer_open_with_no_payload_budget_reports_unknown_effect_and_resets() {
    let (client, mut peer) = reverse_socket().await;
    let selectors = Selectors::new("A", "writer-without-payload-budget").unwrap();
    let ((a, _), ()) = tokio::join!(boot(&client), async {
        peer.handle_control("initialize").await;
        let opened = peer.control().await;
        let mut result = control_result(&opened);
        result["descriptor"]["limits"]["max_transfer_frame_bytes"] = json!(selectors.overhead());
        peer.answer(&opened, result).await;
        peer.handle_control("session.open").await;
    });
    let (result, ()) = tokio::join!(
        client.call(Some(&a), "file.open_writer", writer_open_params()),
        async {
            let request = peer.control().await;
            assert_eq!(request["method"], "file.open_writer");
            peer.answer(&request, writer_opened(selectors.handle()))
                .await;
        }
    );
    let error = result.unwrap_err();
    assert!(matches!(error, TransportError::InvalidResponse(_)));
    assert_eq!(error.effect(), Effect::UnknownEffect);
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(reset.selectors, selectors);
    assert_eq!(reset.reset, Some(ResetStatus::Cancelled));
    peer.frame(&selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
        .await;
    keepalive(&client, &mut peer, &a).await;
}

#[tokio::test]
async fn fenced_sessions_release_slots_without_confirming_remote_cleanup() {
    let (client, mut peer) = reverse_socket().await;
    let (initialized, ()) = tokio::join!(
        client.call(None, "initialize", initialize()),
        peer.handle_control("initialize")
    );
    initialized.unwrap();

    for index in 0..64 {
        let id = format!("fenced-{index}");
        let (session, ()) = tokio::join!(open_session(&client, &id), async {
            let request = peer.control().await;
            assert_eq!(request["method"], "session.open");
            let mut result = control_result(&request);
            result["descriptor"]["limits"]["max_response_bytes"] = json!(7800);
            peer.answer(&request, result).await;
        });
        let (invalid, ()) = tokio::join!(
            client.call(Some(&session), "session.keepalive", json!({})),
            async {
                let request = peer.control().await;
                assert_eq!(request["eip_session"], id);
                assert_eq!(request["method"], "session.keepalive");
                peer.answer(&request, json!({"alive":"invalid"})).await;
            }
        );
        assert!(matches!(invalid, Err(TransportError::InvalidResponse(_))));
        assert!(matches!(
            client
                .call(Some(&session), "session.close", json!({}))
                .await,
            Err(TransportError::Attachment)
        ));
        assert!(matches!(
            client
                .call(Some(&session), "session.attach", json!({}))
                .await,
            Err(TransportError::Attachment)
        ));
    }

    // Any spurious close or detach would be the next packet instead of the healthy open.
    let (healthy, ()) = tokio::join!(
        open_session(&client, "healthy"),
        peer.handle_control("session.open")
    );
    keepalive(&client, &mut peer, &healthy).await;

    // An uncertain takeover of an already pruned selector must still advance its epoch fence.
    let mut next = Session {
        id: SessionId::new("fenced-0").unwrap(),
        owner_epoch: NonZeroU64::new(2).unwrap(),
    };
    let (invalid, ()) = tokio::join!(
        client.call(Some(&next), "session.attach", json!({})),
        async {
            let request = peer.control().await;
            assert_eq!(request["method"], "session.attach");
            assert_eq!(request["eip_session"], "fenced-0");
            assert_eq!(request["eip_owner_epoch"], 2);
            assert_eq!(request["eip_max_response_bytes"], 7800);
            peer.answer(&request, json!({})).await;
        }
    );
    assert_eq!(invalid.unwrap_err().effect(), Effect::UnknownEffect);
    assert!(matches!(
        client.call(Some(&next), "session.attach", json!({})).await,
        Err(TransportError::Attachment)
    ));
    next.owner_epoch = NonZeroU64::new(3).unwrap();
    attach_session(&client, &mut peer, &next).await;
    keepalive(&client, &mut peer, &next).await;
    keepalive(&client, &mut peer, &healthy).await;
}

#[tokio::test]
async fn failed_sealed_writer_and_finite_reader_cannot_publish_or_accept() {
    let (client, mut peer, a, b) = ws_ready(DEADLINE).await;
    let (writer, selectors) = tokio::join!(
        client.open_writer(&a, "failed-writer"),
        peer.attach("failed-writer")
    );
    let (sealed, ()) = tokio::join!(writer.unwrap().seal(), async {
        assert_eq!(peer.data(Kind::End).await.offset, 0);
        peer.frame(&selectors, Kind::EndAck, 0, Bytes::new(), None)
            .await;
    });
    peer.frame(&selectors, Kind::Credit, 1, Bytes::new(), None)
        .await;
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(reset.selectors, selectors);
    assert_eq!(reset.reset, Some(ResetStatus::Protocol));
    peer.frame(&selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
        .await;
    keepalive(&client, &mut peer, &b).await;
    let error = sealed
        .unwrap()
        .commit(&OperationId::new("never-published"))
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::NotAdmitted));
    assert_eq!(error.effect(), Effect::NotDispatched);
    assert!(matches!(client.call(Some(&a), "file.commit_writer", json!({
        "context":{"operation_id":"raw-commit"}, "writer":"failed-writer", "transferred_bytes":0,
        "transfer_digest":{"algorithm":"sha256", "value":"0".repeat(64)}
    })).await, Err(TransportError::NotAdmitted)));
    keepalive(&client, &mut peer, &a).await; // An unexpected commit packet would be consumed instead.

    let (reader, selectors) = tokio::join!(
        client.open_reader(&a, "failed-reader", ReaderKind::File),
        peer.attach("failed-reader")
    );
    peer.frame(&selectors, Kind::End, 0, Bytes::new(), None)
        .await;
    let mut reader = reader.unwrap();
    assert!(reader.next_chunk().await.unwrap().is_none());
    peer.frame(
        &selectors,
        Kind::Reset,
        0,
        Bytes::new(),
        Some(ResetStatus::Source),
    )
    .await;
    keepalive(&client, &mut peer, &b).await;
    assert!(matches!(
        reader.close(&OperationId::new("never-accepted")).await,
        Err(TransportError::NotAdmitted)
    ));
    keepalive(&client, &mut peer, &a).await;
}

#[tokio::test]
async fn commit_integrity_mismatch_keeps_remote_receipt_and_uncertain_effect() {
    for mismatch in ["count", "digest"] {
        let (client, mut peer, _, b) = ws_ready(DEADLINE).await;
        let (writer, selectors) =
            tokio::join!(client.open_writer(&b, "commit"), peer.attach("commit"));
        let writer = async {
            let mut writer = writer.unwrap();
            writer
                .send(Bytes::from_static(b"written-content"))
                .await
                .unwrap();
            writer
                .seal()
                .await
                .unwrap()
                .commit(&OperationId::new("commit-op"))
                .await
                .unwrap_err()
        };
        let mock = async {
            let chunk = peer.data(Kind::Chunk).await;
            let total = chunk.payload.len() as u64;
            peer.frame(&selectors, Kind::Credit, total, Bytes::new(), None)
                .await;
            assert_eq!(peer.data(Kind::End).await.offset, total);
            peer.frame(&selectors, Kind::EndAck, total, Bytes::new(), None)
                .await;
            let commit = peer.control().await;
            let mut reply = control_result(&commit);
            if mismatch == "count" {
                reply["transferred_bytes"] = json!(1);
            } else {
                reply["transfer_digest"]["value"] = json!("0".repeat(64));
            }
            peer.answer(&commit, reply).await;
        };
        let (error, ()) = tokio::join!(writer, mock);
        assert_eq!(error.effect(), Effect::UnknownEffect);
        let TransportError::CommitIntegrity(receipt) = error else {
            panic!("missing remote commit receipt")
        };
        assert_eq!(receipt.operation_id, OperationId::new("commit-op"));
        keepalive(&client, &mut peer, &b).await;
    }
}

#[tokio::test]
async fn closed_scopes_retire_waiters_release_keepalive_lanes_and_absorb_late_replies() {
    let (client, mut peer, a, b) = ws_ready(Duration::from_millis(350)).await;
    let mut old_requests = Vec::new();
    let mut waiters = Vec::new();
    for scope in [&a, &b] {
        let c = client.clone();
        let scope = scope.clone();
        waiters.push(tokio::spawn(async move {
            c.call(Some(&scope), "session.keepalive", json!({})).await
        }));
        old_requests.push(peer.control().await);
    }
    for scope in [&a, &b] {
        let (closed, ()) = tokio::join!(
            client.call(Some(scope), "session.close", json!({})),
            peer.handle_control("session.close")
        );
        assert_eq!(closed.unwrap()["closed"], true);
    }
    for waiter in waiters {
        assert!(matches!(
            waiter.await.unwrap(),
            Err(TransportError::Disconnected)
        ));
    }
    let (c, ()) = tokio::join!(
        open_session(&client, "C"),
        peer.handle_control("session.open")
    );
    for old in old_requests {
        peer.answer(&old, control_result(&old)).await;
    }
    let caller = client.clone();
    let scope = c.clone();
    let silent = tokio::spawn(async move {
        caller
            .call(Some(&scope), "session.keepalive", json!({}))
            .await
    });
    let timed_out = peer.control().await;
    assert!(matches!(
        silent.await.unwrap(),
        Err(TransportError::Disconnected)
    ));
    // The timeout must release the keepalive lane without a reply or a scope close.
    let barrier = async {
        let new = peer.control().await;
        assert_eq!(new["method"], "session.keepalive");
        assert_ne!(timed_out["id"], new["id"]);
        peer.answer(&timed_out, control_result(&timed_out)).await;
        peer.answer(&new, control_result(&new)).await;
    };
    let (fresh, ()) = tokio::join!(
        client.call(Some(&c), "session.keepalive", json!({})),
        barrier
    );
    assert_eq!(fresh.unwrap()["alive"], true);
}

#[tokio::test]
async fn transfer_progress_deadline_is_independent_of_live_screen_silence() {
    let deadline = Duration::from_millis(160);
    let (client, mut peer, a, b) = ws_ready(deadline).await;
    let (writer, selectors) = tokio::join!(
        client.open_writer(&a, "no-credit"),
        peer.attach("no-credit")
    );
    let mut writer = writer.unwrap();
    let completed = async {
        for _ in 0..8 {
            writer.send(Bytes::from_static(b"x")).await.unwrap();
        }
        assert!(matches!(
            writer.send(Bytes::from_static(b"y")).await,
            Err(TransportError::Transfer)
        ));
    };
    let mock = async {
        for _ in 0..8 {
            assert_eq!(peer.data(Kind::Chunk).await.selectors, selectors);
        }
        let reset = peer.data(Kind::Reset).await;
        assert_eq!(reset.selectors, selectors);
        peer.frame(&selectors, Kind::Reset, 8, Bytes::new(), reset.reset)
            .await;
    };
    tokio::join!(completed, mock);
    keepalive(&client, &mut peer, &b).await;

    let (reader, selectors) = tokio::join!(
        client.open_reader(&a, "no-chunks", ReaderKind::File),
        peer.attach("no-chunks")
    );
    let mut reader = reader.unwrap();
    assert!(matches!(
        reader.next_chunk().await,
        Err(TransportError::Transfer)
    ));
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(reset.selectors, selectors);
    peer.frame(&selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
        .await;

    let (reader, _) = tokio::join!(
        client.open_reader(&a, "screen", ReaderKind::Screen { max_dimension: 300 }),
        peer.attach("screen")
    );
    let mut reader = reader.unwrap();
    assert!(timeout(deadline * 2, reader.next_frame()).await.is_err());
    let operation = OperationId::new("close-idle-screen");
    let (closed, ()) = tokio::join!(
        reader.close(&operation),
        peer.handle_control("computer.close_screen_stream")
    );
    closed.unwrap();
    keepalive(&client, &mut peer, &b).await;
}

#[tokio::test]
async fn acquired_result_already_queued_for_nonpolling_waiter_is_still_cleaned() {
    use std::{
        future::{Future as _, poll_fn},
        task::Poll,
    };
    let (client, mut peer, _, b) = ws_ready(DEADLINE).await;
    let mut undelivered = Box::pin(client.call(None, "session.open", json!({
        "expected_device_id":"device-fixture","expected_generation":7,"configuration":{"working_directory":"/queued"}
    })));
    poll_fn(|cx| {
        assert!(undelivered.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    peer.handle_control("session.open").await;

    // The fixture knows the selector; using it as a barrier witnesses local settlement.
    // The original future remains unpolled, even after the sender has queued the reply.
    let queued = Session {
        id: SessionId::new("queued").unwrap(),
        owner_epoch: NonZeroU64::MIN,
    };
    let witness = async {
        loop {
            match client
                .call(Some(&queued), "session.keepalive", json!({}))
                .await
            {
                Err(TransportError::Attachment) => tokio::task::yield_now().await,
                reply => {
                    assert_eq!(reply.unwrap()["alive"], true);
                    break;
                }
            }
        }
    };
    timeout(DEADLINE, async {
        tokio::join!(witness, peer.handle_control("session.keepalive"));
    })
    .await
    .unwrap();
    drop(undelivered);
    let cleanup = peer.control().await;
    assert_eq!(cleanup["method"], "session.close");
    assert_eq!(cleanup["eip_session"], "queued");
    peer.answer(&cleanup, control_result(&cleanup)).await;
    keepalive(&client, &mut peer, &b).await;
}

#[path = "carriers/backpressure.rs"]
mod backpressure;
#[path = "carriers/managed.rs"]
mod managed;
