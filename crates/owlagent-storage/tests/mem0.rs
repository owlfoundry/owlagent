#![cfg(feature = "mem0")]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    thread::JoinHandle,
    time::Duration,
};

use owlagent_storage::{
    StoreError,
    memory::{
        mem0::{Mem0Backend, Mem0RecordStore},
        record::RecordMemoryStore,
    },
};
use serde_json::{Value, json};

struct Loopback {
    url: String,
    finish: mpsc::Sender<()>,
    worker: JoinHandle<()>,
}

struct Request {
    line: String,
    headers: String,
    body: Value,
}

enum Reply {
    Json(u16, Value),
    Disconnect,
    LargeChunked,
}

type Exchange = (&'static str, Option<Value>, Reply);

impl Loopback {
    fn new(backend: Mem0Backend, exchanges: Vec<Exchange>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (finish, finished) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            for (line, body, reply) in exchanges {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(4)))
                    .unwrap();
                let request = receive(&stream);
                assert_eq!(request.line, format!("{line} HTTP/1.1\r\n"));
                let header = if backend == Mem0Backend::Platform {
                    "authorization: Token test-key\r\n"
                } else {
                    "x-api-key: test-key\r\n"
                };
                assert!(request.headers.contains(header));
                if let Some(body) = body {
                    assert_eq!(request.body, body);
                }
                send(&mut stream, reply);
            }
            finished.recv_timeout(Duration::from_secs(10)).unwrap();
            listener.set_nonblocking(true).unwrap();
            assert!(
                matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
                "an extra request reached the wire"
            );
        });
        Self {
            url,
            finish,
            worker,
        }
    }

    fn store(&self, backend: Mem0Backend) -> Mem0RecordStore {
        Mem0RecordStore::new_with_access(
            backend,
            &self.url,
            "alice",
            "test-key",
            owlagent_core::PrivateNetworkAccess::AllowLocal,
        )
        .unwrap()
    }

    fn done(self) {
        self.finish.send(()).unwrap();
        self.worker.join().unwrap();
    }
}

fn receive(stream: &TcpStream) -> Request {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).unwrap();
    let mut headers = String::new();
    let mut length = 0;
    loop {
        let mut header = String::new();
        stream.read_line(&mut header).unwrap();
        if header.is_empty() || header == "\r\n" {
            break;
        }
        if let Some(len) = header.strip_prefix("content-length: ") {
            length = len.trim().parse().unwrap();
        }
        headers.push_str(&header);
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).unwrap();
    Request {
        line,
        headers,
        body: serde_json::from_slice(&body).unwrap_or(Value::Null),
    }
}

fn send(stream: &mut TcpStream, reply: Reply) {
    match reply {
        Reply::Disconnect => (),
        Reply::Json(status, value) => {
            let body = value.to_string();
            write!(
                stream,
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
        Reply::LargeChunked => {
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let _ = stream
                .write_all(b"800001\r\n")
                .and_then(|()| stream.write_all(&vec![b' '; 8 * 1024 * 1024 + 1]))
                .and_then(|()| stream.write_all(b"\r\n0\r\n\r\n"));
        }
    }
}

fn record(id: &str, text: &str) -> Value {
    json!({"id": id, "memory": text, "user_id": "alice"})
}
fn add_body() -> Value {
    json!({"messages": [{"role": "user", "content": "original"}], "user_id": "alice", "infer": false})
}

#[tokio::test]
async fn backend_wire_and_scoped_readback() {
    for backend in [Mem0Backend::Platform, Mem0Backend::Oss] {
        let filters = json!({"user_id": "alice"});
        let fields = json!(["id", "memory", "user_id"]);
        let result = record("m1", "original");
        let receipt = Reply::Json(200, json!({"results": [{"id": "m1", "event": "ADD"}]}));
        let readback = Reply::Json(200, result.clone());
        let exchanges = match backend {
            Mem0Backend::Platform => vec![
                (
                    "POST /v3/memories/search/",
                    Some(json!({"query":"sample", "filters":filters,"top_k":5,"fields":fields})),
                    Reply::Json(200, json!({"results": [result.clone()]})),
                ),
                (
                    "POST /v3/memories/?page=1&page_size=1",
                    Some(json!({"filters":filters,"fields":fields})),
                    Reply::Json(
                        200,
                        json!({"count":2,"next":"?page=2&page_size=1","results":[result]}),
                    ),
                ),
                (
                    "POST /v3/memories/?page=2&page_size=1",
                    None,
                    Reply::Json(
                        200,
                        json!({"count":2,"next":null,"results":[record("m2", "other")]}),
                    ),
                ),
                ("POST /v3/memories/add/", Some(add_body()), receipt),
                ("GET /v1/memories/m1/", None, readback),
            ],
            Mem0Backend::Oss => vec![
                (
                    "POST /search",
                    Some(json!({"query":"sample", "filters":filters,"top_k":5})),
                    Reply::Json(200, json!([result.clone()])),
                ),
                (
                    "GET /memories?user_id=alice&top_k=1000",
                    None,
                    Reply::Json(
                        200,
                        json!({"results":[result.clone(), record("m2", "other")]}),
                    ),
                ),
                (
                    "GET /memories?user_id=alice&top_k=1000",
                    None,
                    Reply::Json(
                        200,
                        json!({"results":[result.clone(), record("m2", "other")]}),
                    ),
                ),
                ("POST /memories", Some(add_body()), receipt),
                (
                    "GET /memories?user_id=alice&top_k=1000",
                    None,
                    Reply::Json(200, json!({"results":[result]})),
                ),
                ("GET /memories/m1", None, readback),
            ],
        };
        let wire = Loopback::new(backend, exchanges);
        let store = wire.store(backend);
        assert_eq!(store.search("sample", 5).await.unwrap()[0].id, "m1");
        let page = store.list(None, 1).await.unwrap();
        assert_eq!(page.records[0].id, "m1");
        let cursor = page.next.unwrap();
        let prefix = cursor.rsplit_once(':').unwrap().0;
        let malformed = format!("{prefix}:invalid/id");
        for cursor in [prefix, malformed.as_str()] {
            assert!(matches!(
                store.list(Some(cursor), 1).await,
                Err(StoreError::InvalidRef)
            ));
        }
        assert_eq!(
            store.list(Some(&cursor), 1).await.unwrap().records[0].id,
            "m2"
        );
        assert_eq!(store.add("original").await.unwrap().text, "original");
        assert!(!store.support().update && !store.support().delete);
        assert!(matches!(
            store.update("m1", "replacement").await,
            Err(StoreError::Denied)
        ));
        assert_eq!(store.delete("m1").await, Err(StoreError::Denied));
        wire.done();
    }
}

#[tokio::test]
async fn oss_partial_list_cannot_confirm_a_write_even_with_the_exact_record() {
    const LIST: &str = "GET /memories?user_id=alice&top_k=1000";
    let backend = Mem0Backend::Oss;
    for envelope in [
        json!({"count": 2, "results": [record("m1", "original")]}),
        json!({"count": 1, "next": "?page=2", "results": [record("m1", "original")]}),
    ] {
        let wire = Loopback::new(
            backend,
            vec![
                (LIST, None, Reply::Json(200, envelope.clone())),
                (
                    "POST /memories",
                    Some(add_body()),
                    Reply::Json(200, json!({"results": [{"id": "m1", "event": "ADD"}]})),
                ),
                (LIST, None, Reply::Json(200, envelope)),
            ],
        );
        let store = wire.store(backend);
        assert!(matches!(
            store.list(None, 1).await,
            Err(StoreError::Integrity)
        ));
        assert!(matches!(
            store.add("original").await,
            Err(StoreError::OutcomeUnknown)
        ));
        wire.done();
    }
}

#[tokio::test]
async fn uncertain_writes_never_resend() {
    let platform = Mem0Backend::Platform;
    for response in [
        Reply::Json(200, json!({"event_id":"evt", "status":"PENDING"})),
        Reply::Json(502, json!({})),
        Reply::Disconnect,
    ] {
        let wire = Loopback::new(
            platform,
            vec![("POST /v3/memories/add/", Some(add_body()), response)],
        );
        assert!(matches!(
            wire.store(platform).add("original").await,
            Err(StoreError::OutcomeUnknown)
        ));
        wire.done();
    }
    let wire = Loopback::new(
        platform,
        vec![
            (
                "POST /v3/memories/add/",
                Some(add_body()),
                Reply::Json(200, json!({"results":[{"id":"m1"}]})),
            ),
            (
                "GET /v1/memories/m1/",
                None,
                Reply::Json(200, record("m1", "not exact")),
            ),
        ],
    );
    assert!(matches!(
        wire.store(platform).add("original").await,
        Err(StoreError::OutcomeUnknown)
    ));
    wire.done();
}

#[tokio::test]
async fn rejects_stream_overflow_and_unsafe_page_links() {
    let platform = Mem0Backend::Platform;
    let wire = Loopback::new(
        platform,
        vec![
            ("POST /v3/memories/search/", None, Reply::LargeChunked),
            (
                "POST /v3/memories/?page=1&page_size=1",
                None,
                Reply::Json(
                    200,
                    json!({"count":2,"next":"https://outside.invalid/v3/memories/?page=2&page_size=1","results":[record("m1", "x")]}),
                ),
            ),
        ],
    );
    let store = wire.store(platform);
    assert!(matches!(
        store.search("x", 4).await,
        Err(StoreError::Integrity)
    ));
    assert!(matches!(
        store.list(None, 1).await,
        Err(StoreError::Integrity)
    ));
    wire.done();
}
