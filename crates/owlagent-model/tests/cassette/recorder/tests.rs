use std::{
    fs,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

use reqwest::header::HeaderValue;
use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use super::{Recipe, Upstream, capture, drive};
use crate::{
    common::wire::{Action, Observed, Segment, Wire, read_request, ws},
    replay::{Replay, WAIT},
    schema::{Cassette, Source},
    scrub::{Protocol, SENTINEL, Scrub},
};

const UPSTREAM_KEY: &str = "fixture-upstream-credential-not-for-disk";
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Temp(PathBuf);

impl Temp {
    fn new() -> Self {
        loop {
            let path = std::env::temp_dir().join(format!(
                "owlagent-cassette-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(error) => panic!(
                    "cannot create cassette self-test directory: {}",
                    error.kind()
                ),
            }
        }
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn endpoint(wire: &Wire) -> Upstream {
    Upstream::Loopback(SocketAddr::from((Ipv4Addr::LOCALHOST, wire.port())))
}

fn chat_sse(content: &str) -> String {
    let event = |choices| json!({"id":"chat_upstream_actual","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":choices});
    format!(
        "data: {}\r\n\r\ndata: {}\r\n\r\ndata: [DONE]\r\n\r\n",
        event(
            json!([{"index":0,"delta":{"role":"assistant","content":content},"finish_reason":null}])
        ),
        event(json!([{"index":0,"delta":{},"finish_reason":"stop"}]))
    )
}

#[tokio::test]
async fn http_record_scrub_replay() {
    let dir = Temp::new();
    let path = dir.0.join("safe.json");
    let raw = chat_sse(&format!("{SENTINEL} — {UPSTREAM_KEY}"));
    let split = raw.find(SENTINEL).unwrap() + 9;
    let split_key = raw.find(UPSTREAM_KEY).unwrap() + 16;
    let raw = raw.as_bytes();
    let upstream = Wire::new([Action::Http {
        status: 200,
        headers: vec![
            ("content-type".into(), "text/event-stream".into()),
            ("set-cookie".into(), format!("ignored={SENTINEL}")),
        ],
        chunks: vec![
            Segment::Data(raw[..split].to_vec()),
            Segment::Data(raw[split..split_key].to_vec()),
            Segment::Data(raw[split_key..].to_vec()),
        ],
    }])
    .await;
    capture(Recipe::Chat, endpoint(&upstream), UPSTREAM_KEY, &path)
        .await
        .unwrap();
    let bytes = fs::read(path).unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        text.contains("fixture output") && text.contains("[DONE]") && text.contains("\\r\\n\\r\\n")
    );
    assert!(
        ![SENTINEL, UPSTREAM_KEY, "set-cookie", "chat_upstream_actual"]
            .iter()
            .any(|needle| text.contains(needle))
    );
    let traffic = upstream.traffic();
    let [Observed::Http(request)] = traffic.as_slice() else {
        panic!("expected one upstream request");
    };
    let authenticated = request.headers["authorization"] == [format!("Bearer {UPSTREAM_KEY}")];
    assert!(authenticated, "fake upstream credential was not injected");
    let cassette = Cassette::parse(&bytes).unwrap();
    assert_eq!(cassette.source, Source::Synthetic);
    let replay = Replay::start(cassette).await;
    drive(Recipe::Chat, replay.addr()).await.unwrap();
    assert_eq!(replay.finish().await.unwrap(), 1);
}

#[tokio::test]
async fn record_failures_do_not_create_output() {
    let dir = Temp::new();
    for (index, raw, secret, error) in [
        (
            429,
            format!(r#"{{"error":{{"message":"{SENTINEL}"}}}}"#),
            UPSTREAM_KEY,
            "upstream returned a recording error status",
        ),
        (
            200,
            "data: {broken}\n\n".to_owned(),
            UPSTREAM_KEY,
            "invalid or duplicate JSON",
        ),
        (
            200,
            chat_sse("OK").replacen("\"object\"", "\"unexpected\":\"hidden\",\"object\"", 1),
            UPSTREAM_KEY,
            "unknown field in upstream recording schema",
        ),
        // Deliberately collide a fake key with an allowed public value: the final scan must still reject.
        (
            200,
            chat_sse("OK"),
            "gpt-4o-mini",
            "residual secret or sentinel in sanitized recording",
        ),
    ] {
        let path = dir.0.join("must-not-exist.json");
        let upstream = Wire::new([Action::Http {
            status: index,
            headers: vec![("content-type".into(), "text/event-stream".into())],
            chunks: vec![Segment::Data(raw.into_bytes())],
        }])
        .await;
        assert_eq!(
            capture(Recipe::Chat, endpoint(&upstream), secret, &path)
                .await
                .unwrap_err(),
            error
        );
        assert!(!path.exists());
    }
}

#[tokio::test]
async fn websocket_record_scrub_replay() {
    let dir = Temp::new();
    let path = dir.0.join("websocket.json");
    let begin = json!({"type":"response.created","response":{"id":"upstream_response","model":"gpt-4o-mini","status":"in_progress","output":[]}});
    let output = |ty, field: &str, text: &str| {
        let mut frame =
            json!({"type":ty,"item_id":"upstream_item","output_index":0,"content_index":0});
        frame[field] = json!(text);
        frame
    };
    let accumulated = format!("O{SENTINEL}");
    let finish = json!({"type":"response.completed","response":{"id":"upstream_response","status":"completed","output":[{"type":"message","id":"upstream_item","role":"assistant","status":"completed","content":[{"type":"output_text","text":accumulated,"annotations":[]}]}]}});
    let item = json!({"type":"response.output_item.added","output_index":0,"item":{"id":"upstream_item","type":"message","role":"assistant","status":"in_progress","content":[]}});
    let frames = || {
        vec![
            ws(&begin),
            ws(&item),
            ws(&output("response.output_text.delta", "delta", "O")),
            ws(&output("response.output_text.delta", "delta", SENTINEL)),
            ws(&output("response.output_text.done", "text", &accumulated)),
            ws(&finish),
        ]
    };
    let mut extra = frames();
    extra.push(ws(&json!({"type":"unknown","payload":SENTINEL})));
    let bad = Wire::new([Action::websocket(vec![extra])]).await;
    assert_eq!(
        capture(Recipe::Responses, endpoint(&bad), UPSTREAM_KEY, &path)
            .await
            .unwrap_err(),
        "unexpected upstream WS traffic after recording terminal"
    );
    assert!(!path.exists());
    let upstream = Wire::new([Action::websocket(vec![frames()])]).await;
    capture(Recipe::Responses, endpoint(&upstream), UPSTREAM_KEY, &path)
        .await
        .unwrap();
    let text = fs::read_to_string(path).unwrap();
    assert!(
        ![
            "upstream_response",
            "upstream_item",
            SENTINEL,
            UPSTREAM_KEY,
            "sec-websocket-key",
            "sec-websocket-accept"
        ]
        .iter()
        .any(|needle| text.contains(needle))
    );
    let replay = Replay::start(Cassette::parse(text.as_bytes()).unwrap()).await;
    drive(Recipe::Responses, replay.addr()).await.unwrap();
    assert_eq!(replay.finish().await.unwrap(), 1);
}

#[test]
fn thought_signatures_keep_one_to_one_references() {
    let original = |values: [&str; 3]| {
        json!({"responseId":"private-provider-id","modelVersion":"gemini-2.5-flash","candidates":[{"index":0,"content":{"role":"model","parts":values.map(|v|json!({"thoughtSignature":v,"text":SENTINEL}))},"finishReason":"STOP"}]}).to_string()
    };
    let safe = Scrub::default()
        .frame(
            &original(["raw1", "raw2", "raw1"]),
            "gemini-2.5-flash",
            Protocol::Google,
        )
        .unwrap();
    let parts = &safe["candidates"][0]["content"]["parts"];
    assert_eq!(parts[0]["thoughtSignature"], parts[2]["thoughtSignature"]);
    assert_ne!(parts[0]["thoughtSignature"], parts[1]["thoughtSignature"]);
    for part in parts.as_array().unwrap() {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        assert!(
            STANDARD
                .decode(part["thoughtSignature"].as_str().unwrap())
                .is_ok()
        );
    }
    assert!(!safe.to_string().contains(SENTINEL));
}

#[tokio::test]
async fn invalid_local_handshake_never_connects_upstream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap();
    let host = format!("Host: {authority}\r\n");
    let upstream = Wire::new([Action::Disconnect]).await;
    let request = format!(
        "GET /v1/responses HTTP/1.1\r\n{host}Accept: */*\r\nAuthorization: Bearer {}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        crate::schema::KEY
    );
    for (name, invalid) in [
        ("missing Host", request.replace(&host, "")),
        (
            "duplicate Host",
            request.replace(&host, &format!("{host}{host}")),
        ),
        (
            "wrong authority",
            request.replace(&host, "Host: localhost\r\n"),
        ),
        (
            "invalid Host",
            request.replace(&host, &format!("Host: {authority}, localhost\r\n")),
        ),
        ("bad version", request.replace("Version: 13", "Version: 12")),
        (
            "invalid Connection token",
            request.replace("Connection: Upgrade", "Connection: Upgrade, invalid token"),
        ),
        (
            "invalid repeated Connection",
            request.replace(
                "Connection: Upgrade",
                "Connection: Upgrade\r\nConnection: close,",
            ),
        ),
        (
            "invalid Upgrade token",
            request.replace("Upgrade: websocket", "Upgrade: invalid token, websocket"),
        ),
        (
            "non-ASCII Connection",
            request.replace("Connection: Upgrade", "Connection: Upgrade\u{a0}"),
        ),
    ] {
        let mut client = TcpStream::connect(authority).await.unwrap();
        client.write_all(invalid.as_bytes()).await.unwrap();
        let error = timeout(
            WAIT,
            super::relay(
                &listener,
                Recipe::Responses,
                endpoint(&upstream),
                HeaderValue::from_static(UPSTREAM_KEY),
            ),
        )
        .await
        .unwrap()
        .err()
        .unwrap();
        assert_eq!(error, "relay downstream upgrade failed", "{name}");
        let mut reply = [0];
        assert_eq!(
            timeout(WAIT, client.read(&mut reply))
                .await
                .unwrap()
                .unwrap(),
            0,
            "{name}: sent a response to a bad upgrade"
        );
        assert_eq!(upstream.accepts(), 0, "{name}: connected upstream");
    }
}

#[tokio::test]
async fn invalid_upstream_handshake_never_opens_websocket() {
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

    let client = reqwest::Client::builder()
        .http1_only()
        .no_proxy()
        .build()
        .unwrap();
    for headers in [
        b"Connection: Upgrade, invalid token\r\nUpgrade: websocket\r\n".as_slice(),
        b"Connection: Upgrade\r\nConnection: \x80\r\nUpgrade: websocket\r\n",
        b"Connection: Upgrade\r\nUpgrade: websocket,\r\n",
        b"Connection: Upgrade\r\nUpgrade: websocket\r\nUpgrade: \x80\r\n",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!("http://{}/v1/responses", listener.local_addr().unwrap());
        let reply = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await.unwrap();
            let accept = derive_accept_key(request.headers["sec-websocket-key"][0].as_bytes());
            let mut head =
                format!("HTTP/1.1 101 Switching Protocols\r\nSec-WebSocket-Accept: {accept}\r\n")
                    .into_bytes();
            head.extend_from_slice(headers);
            head.extend_from_slice(b"\r\n");
            socket.write_all(&head).await.unwrap();
        };
        let (result, ()) = timeout(WAIT, async {
            tokio::join!(
                super::upstream_ws(
                    &client,
                    &target,
                    "authorization",
                    HeaderValue::from_static(UPSTREAM_KEY)
                ),
                reply
            )
        })
        .await
        .unwrap();
        assert_eq!(
            result.err().as_deref(),
            Some("upstream WS upgrade rejected")
        );
    }
}
