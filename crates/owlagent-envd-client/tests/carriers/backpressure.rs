use std::{
    future::pending,
    io,
    pin::Pin,
    sync::mpsc,
    task::{Context, Poll},
};

use tokio::io::ReadBuf;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};

use super::*;

const BATCH: usize = 64 * 1024;

// Tungstenite automatically writes a masked Pong for every received Ping. Suppress
// those frames so the test peer can acknowledge selected Pings at controlled times.
struct PongFilter {
    socket: TcpStream,
    allow_pong: bool,
}

impl AsyncRead for PongFilter {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl AsyncWrite for PongFilter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if !self.allow_pong && bytes.len() >= 14 && bytes.starts_with(&[0x8a, 0x88]) {
            return Poll::Ready(Ok(14)); // 2-byte header, 4-byte mask, 8-byte payload.
        }
        Pin::new(&mut self.socket).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.socket).poll_shutdown(cx)
    }
}

type Socket = WebSocketStream<PongFilter>;

async fn pong(socket: &mut Socket, nonce: Bytes) {
    socket.get_mut().allow_pong = true;
    socket.send(Message::Pong(nonce)).await.unwrap();
    socket.get_mut().allow_pong = false;
}

fn chunk_end(selectors: &Selectors, batches: u64) -> u64 {
    // The outbound Attach occupies header bytes in the first Ping's batch.
    batches * (BATCH - selectors.overhead()) as u64
        - if batches > 0 {
            selectors.overhead() as u64
        } else {
            0
        }
}

async fn batch(socket: &mut Socket, sequence: u64, selectors: &Selectors) -> Bytes {
    let Message::Binary(body) = socket.next().await.unwrap().unwrap() else {
        panic!("expected an outbound EIPD chunk");
    };
    let frame = Frame::decode(&body, FRAME_LIMIT).unwrap();
    assert_eq!(frame.kind, Kind::Chunk);
    assert_eq!(frame.offset, chunk_end(selectors, sequence - 1));
    assert_eq!(
        frame.offset + frame.payload.len() as u64,
        chunk_end(selectors, sequence)
    );
    let Message::Ping(nonce) = socket.next().await.unwrap().unwrap() else {
        panic!("expected a Ping after a complete batch");
    };
    assert_eq!(&nonce[..], &sequence.to_be_bytes());
    nonce
}

async fn credit(socket: &mut Socket, selectors: &Selectors, batches: u64) {
    let frame = Frame {
        selectors: selectors.clone(),
        kind: Kind::Credit,
        reset: None,
        offset: chunk_end(selectors, batches),
        payload: Bytes::new(),
    };
    socket
        .send(Message::Binary(frame.encode(FRAME_LIMIT).unwrap()))
        .await
        .unwrap();
}

async fn control(socket: &mut Socket, method: &str) -> Value {
    let Message::Text(text) = socket.next().await.unwrap().unwrap() else {
        panic!("{method} should pass the stalled binary queue");
    };
    let request: Value = serde_json::from_str(text.as_str()).unwrap();
    assert_eq!(request["method"], method);
    request
}

async fn answer(socket: &mut Socket, method: &str) {
    let request = control(socket, method).await;
    socket
        .send(Message::Text(
            response(&request, control_result(&request))
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
}

async fn keepalive(client: &Client, session: &Session, socket: &mut Socket) {
    let (result, ()) = tokio::join!(
        client.call(Some(session), "session.keepalive", json!({})),
        answer(socket, "session.keepalive"),
    );
    assert_eq!(result.unwrap()["alive"], true);
}

#[tokio::test]
async fn websocket_window_pipelines_and_preserves_control_progress_until_pong_timeout() {
    let (client, mut peer, a, b) = ws_ready(Duration::from_secs(30)).await;
    let (writer, selectors) = tokio::join!(
        client.open_writer(&a, "pipelined"),
        peer.attach("pipelined")
    );
    let mut writer = writer.unwrap();
    let Peer::Socket(socket) = peer else {
        unreachable!()
    };
    // All application reads are settled before taking over the established test socket.
    let mut socket = WebSocketStream::from_raw_socket(
        PongFilter {
            socket: socket.into_inner(),
            allow_pong: false,
        },
        Role::Client,
        Some(WebSocketConfig::default().write_buffer_size(0)),
    )
    .await;

    // Keep Tokio's paused clock stationary during actual network I/O. The same
    // blocking task gives the test a wall-clock deadline if an expected frame never arrives.
    let (done, wait) = mpsc::channel::<()>();
    let watchdog = tokio::task::spawn_blocking(move || wait.recv_timeout(DEADLINE));
    tokio::time::pause();
    let exercise = async {
        let first = batch(&mut socket, 1, &selectors).await;
        let _ = batch(&mut socket, 2, &selectors).await;
        pong(&mut socket, Bytes::from_static(b"unknown!")).await;
        let ping = Bytes::from_static(b"peer-heartbeat");
        socket.send(Message::Ping(ping.clone())).await.unwrap();
        assert!(
            matches!(socket.next().await.unwrap().unwrap(), Message::Pong(payload) if payload == ping)
        );
        let (cancelled, ()) = tokio::join!(
            client.call(
                Some(&a),
                "operation.cancel",
                json!({"context":{"operation_id":"cancel"},"target_operation_id":"work"})
            ),
            answer(&mut socket, "operation.cancel"),
        );
        assert_eq!(cancelled.unwrap()["status"], "cancellation_requested");
        keepalive(&client, &b, &mut socket).await;

        // A solo sample at a full window grows it from two to three: ACKing
        // only the first Ping admits two more batches with the second still outstanding.
        pong(&mut socket, first).await;
        let _ = batch(&mut socket, 3, &selectors).await;
        let fourth = batch(&mut socket, 4, &selectors).await;
        keepalive(&client, &b, &mut socket).await;
        credit(&mut socket, &selectors, 4).await;
        pong(&mut socket, fourth).await;
        // ACKing only the newest Ping cumulatively releases Pings 2–4 and grows
        // the window to four. The following four batches arrive before any other Pong.
        for sequence in 5..8 {
            let _ = batch(&mut socket, sequence, &selectors).await;
        }
        let eighth = batch(&mut socket, 8, &selectors).await;
        credit(&mut socket, &selectors, 8).await;
        keepalive(&client, &b, &mut socket).await;

        tokio::time::advance(Duration::from_millis(36)).await;
        pong(&mut socket, eighth).await;
        let _ = batch(&mut socket, 9, &selectors).await;
        let _ = batch(&mut socket, 10, &selectors).await;
        // The delayed Pong halves the window to two, leaving queued chunk 11 blocked.
        tokio::time::advance(Duration::from_secs(59)).await;
        keepalive(&client, &b, &mut socket).await;
        let (failed, ()) = tokio::join!(
            client.call(Some(&b), "session.keepalive", json!({})),
            async {
                control(&mut socket, "session.keepalive").await;
                tokio::time::advance(Duration::from_secs(2)).await;
                assert!(socket.next().await.is_none_or(|message| message.is_err()));
            },
        );
        assert!(matches!(failed, Err(TransportError::Disconnected)));
    };
    let produce = async {
        let payload = Bytes::from(vec![0x6b; BATCH - selectors.overhead()]);
        writer
            .send(payload.slice(..payload.len() - selectors.overhead()))
            .await
            .unwrap();
        for _ in 1..11 {
            writer.send(payload.clone()).await.unwrap();
        }
        pending::<()>().await;
    };
    tokio::select! {
        () = exercise => (),
        () = produce => unreachable!(),
        _ = watchdog => panic!("WebSocket backpressure test exceeded its wall-clock deadline"),
    }
    drop(done);
}
