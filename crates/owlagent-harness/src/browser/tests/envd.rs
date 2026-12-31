use std::{
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use owlagent_envd_client::{
    inventory::{Capabilities, METHODS},
    session::{Device, DeviceIdentity},
    transport::{Config, ws},
    tunnel::{BrowserMode, BrowserSlot},
};
use owlagent_model::CancellationToken;
use serde_json::{Value, json};
use tokio::{
    io::{DuplexStream, duplex},
    sync::Notify,
    time::{Instant, advance, timeout},
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

use super::super::{
    BrowserError, BrowserRuntime, BrowserSource, CdpSendPermit, Dispatch, EnvdBrowserSource,
    cdp::{CdpClient, Command},
};

const AUTH: &str = "Bearer local-fixture-credential";
const LIMIT: Duration = Duration::from_secs(5);
type Socket = WebSocketStream<DuplexStream>;

async fn request(peer: &mut Socket, method: &str) -> Value {
    let wire = loop {
        match peer.next().await.unwrap().unwrap() {
            Message::Text(text) => break text,
            Message::Ping(bytes) => peer.send(Message::Pong(bytes)).await.unwrap(),
            other => panic!("expected a control frame, got {other:?}"),
        }
    };
    let wire: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(wire["method"], method);
    wire
}

async fn answer(peer: &mut Socket, wire: &Value, result: Value) {
    peer.send(Message::Text(
        json!({"jsonrpc":"2.0","id":wire["id"],"result":result})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
}

fn upgrade(
    path: &str,
    protocol: &str,
) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut request = format!("ws://localhost/{path}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Authorization", AUTH.parse().unwrap());
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", protocol.parse().unwrap());
    request
}

async fn fixture() -> (BrowserSlot, Socket) {
    let (host, peer) = duplex(4096);
    let (client, peer) = tokio::join!(
        ws::accept(host, Config::default(), LIMIT, |auth| auth == AUTH),
        client_async(upgrade("eip", "eip.v1"), peer)
    );
    let (mut peer, _) = peer.unwrap();
    let (device, ()) = tokio::join!(
        Device::initialize(
            client.unwrap(),
            DeviceIdentity {
                id: "fixture-device".into(),
                generation: NonZeroU64::new(7).unwrap()
            },
            Capabilities::all()
        ),
        async {
            let init = request(&mut peer, "initialize").await;
            answer(&mut peer, &init, json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":{
                "device_id":"fixture-device", "generation":7, "path_style":"posix", "directory_discovery": false,
                "available_methods": METHODS.iter().map(|method| method.name).collect::<Vec<_>>(),
                "default_working_directory":"/test", "lifecycle":{"idle_timeout_ms":10000},
                "boundary":{"sandbox":{"mode":"disabled"},"egress":"inherit","privilege_gain_blocked":false,"backend":"native","policy_digest":"0".repeat(64)},
                "limits":{"max_request_bytes":16384,"max_response_bytes":8192,"max_transfer_frame_bytes":131_072,
                    "max_concurrent_operations":32,"max_processes":16,"max_operation_duration_ms":30000,
                    "max_output_preview_bytes":32768,"max_output_bytes_per_stream":100_000,
                    "max_concurrent_file_transfers":16,"max_file_transfer_bytes":10_000_000,"max_file_bytes":10_000_000}
            }})).await;
        }
    );
    (device.unwrap().browser().unwrap(), peer)
}

fn state(phase: &str, slot: &str, retained: Option<&str>) -> Value {
    let mut state = json!({"device_id":"fixture-device","generation":7,"slot":slot,"phase":phase,"policy":"managed","channel":"chromium"});
    if phase != "idle" {
        state["mode"] = json!("managed");
    }
    if let Some(retained) = retained {
        state["retained_slot"] = json!(retained);
    }
    state
}

async fn prepare(peer: &mut Socket, phase: &str) {
    let describe = request(peer, "browser.describe").await;
    answer(peer, &describe, state("idle", "idle-slot", None)).await;
    let prepare = request(peer, "browser.prepare").await;
    assert_eq!(prepare["params"]["expected_slot"], "idle-slot");
    answer(peer, &prepare, state(phase, "first", None)).await;
}

async fn open(
    browser: &BrowserSlot,
    peer: &mut Socket,
    method: &str,
    slot: &str,
    retained: Option<&str>,
) -> (Socket, String) {
    let wire = request(peer, method).await;
    assert_eq!(wire["params"]["expected_slot"], slot);
    let token = wire["params"]["tunnel_token"].as_str().unwrap().to_owned();
    if method == "browser.open_resumable_cdp" {
        assert_eq!(wire["params"]["continuity_key"], "retained-fixture");
    }
    answer(peer, &wire, state("opening", slot, retained)).await;
    let mut upgrade = upgrade("cdp", "a13n.cdp.v1");
    upgrade
        .headers_mut()
        .insert("X-A13n-Tunnel-Token", token.parse().unwrap());
    let (host, remote) = duplex(4096);
    let (host, remote) = tokio::join!(browser.accept(host), client_async(upgrade, remote));
    host.unwrap();
    (remote.unwrap().0, token)
}

async fn command(
    client: &CdpClient,
    payload: String,
    admit: impl FnOnce() -> bool + Send + 'static,
) -> super::super::cdp::ResultValue {
    client
        .command(Command {
            session: None,
            method: "Runtime.evaluate",
            params: json!({"expression": payload}),
            deadline: Instant::now() + LIMIT,
            cancel: &CancellationToken::new(),
            dialog: None,
            lost: None,
            late: None,
            admission: Box::new(move |write| {
                if admit() {
                    write()
                } else {
                    Err(BrowserError::refused("browser_human_control"))
                }
            }),
        })
        .await
}

fn permit() -> CdpSendPermit {
    CdpSendPermit(Box::new(|write| write()))
}

#[tokio::test(start_paused = true)]
async fn source_single_flight_keeps_approval_window_beyond_the_cdp_deadline() {
    let (browser, mut peer) = fixture().await;
    let runtime = BrowserRuntime::new(Arc::new(EnvdBrowserSource::new(
        browser.clone(),
        Some(BrowserMode::Managed),
    )));
    let caller = CancellationToken::new();
    let other = CancellationToken::new();
    let deadline = Instant::now() + Duration::from_secs(145);
    let (first, second, _) = tokio::join!(
        runtime.ready(deadline, &caller),
        runtime.ready(deadline, &other),
        async {
            prepare(&mut peer, "awaiting_approval").await;
            caller.cancel();
            for _ in 0..COMPLETED_APPROVAL_POLLS {
                let poll = request(&mut peer, "browser.describe").await;
                answer(&mut peer, &poll, state("awaiting_approval", "first", None)).await;
            }
            let poll = request(&mut peer, "browser.describe").await;
            answer(&mut peer, &poll, state("prepared", "first", None)).await;
            open(&browser, &mut peer, "browser.open_cdp", "first", None).await
        }
    );
    assert_eq!(first.err().unwrap().reason, "browser_cancelled");
    assert!(second.is_ok());
    assert!(Instant::now() + Duration::from_secs(30) > deadline);
}

const COMPLETED_APPROVAL_POLLS: usize = 117;

#[tokio::test(start_paused = true)]
async fn approval_timeout_is_sticky_and_does_not_open_or_prepare_again() {
    let (browser, mut peer) = fixture().await;
    let runtime = BrowserRuntime::new(Arc::new(EnvdBrowserSource::new(browser, None)));
    let cancel = CancellationToken::new();
    let deadline = Instant::now() + Duration::from_secs(150);
    let (result, ()) = tokio::join!(runtime.ready(deadline, &cancel), async {
        prepare(&mut peer, "awaiting_approval").await;
        let poll = request(&mut peer, "browser.describe").await;
        answer(&mut peer, &poll, state("awaiting_approval", "first", None)).await;
        tokio::task::yield_now().await;
        advance(Duration::from_secs(126)).await;
    });
    assert_eq!(result.err().unwrap().reason, "browser_preparation_timeout");
    assert_eq!(
        runtime.ready(deadline, &cancel).await.err().unwrap().reason,
        "browser_preparation_timeout"
    );
    // A final describe can already be in flight when the preparation timer expires.
    while let Ok(Some(Ok(Message::Text(packet)))) =
        timeout(Duration::from_millis(50), peer.next()).await
    {
        let packet: Value = serde_json::from_str(&packet).unwrap();
        assert_eq!(packet["method"], "browser.describe");
    }
}

#[tokio::test]
async fn revoke_inside_the_write_permit_proves_no_cdp_dispatch() {
    let (browser, mut peer) = fixture().await;
    let source = EnvdBrowserSource::new(browser.clone(), None).resumable("retained-fixture".into());
    let (transport, (mut socket, _)) = tokio::join!(source.ensure_ready(), async {
        prepare(&mut peer, "prepared").await;
        open(
            &browser,
            &mut peer,
            "browser.open_resumable_cdp",
            "first",
            None,
        )
        .await
    });
    let client = CdpClient::new(transport.unwrap(), Arc::new(|_, _, _| {}), || {});
    let error = command(&client, "must not reach CDP".into(), move || {
        browser.revoke();
        true
    })
    .await
    .unwrap_err();
    assert_eq!(error.reason, "browser_disconnected");
    assert_eq!(error.dispatch, Dispatch::NotDispatched);
    if let Some(Ok(frame)) = timeout(LIMIT, socket.next()).await.unwrap() {
        assert!(
            frame.is_close(),
            "no CDP payload may cross the revoked tunnel"
        );
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "observe backpressure, disconnect and successor on one attachment"
)]
async fn backpressure_checks_admission_at_write_and_partial_disconnect_is_not_replayed() {
    let (browser, mut peer) = fixture().await;
    let source = EnvdBrowserSource::new(browser.clone(), None).resumable("retained-fixture".into());
    let (transport, (mut socket, first_token)) = tokio::join!(source.ensure_ready(), async {
        prepare(&mut peer, "prepared").await;
        open(
            &browser,
            &mut peer,
            "browser.open_resumable_cdp",
            "first",
            None,
        )
        .await
    });
    let transport = transport.unwrap();
    let client = CdpClient::new(transport.clone(), Arc::new(|_, _, _| {}), || {});
    let reached = Arc::new(Notify::new());
    let occupying_write = tokio::spawn({
        let transport = transport.clone();
        let reached = reached.clone();
        async move {
            transport
                .send(
                    "b".repeat(32_768),
                    CdpSendPermit(Box::new(move |write| {
                        reached.notify_one();
                        write()
                    })),
                )
                .await
        }
    });
    reached.notified().await;
    let automated = Arc::new(AtomicBool::new(true));
    let mut blocked = Box::pin(command(&client, "blocked".into(), {
        let automated = automated.clone();
        move || automated.load(Ordering::Acquire)
    }));
    assert!(futures_util::poll!(&mut blocked).is_pending());
    automated.store(false, Ordering::Release);
    let packet = socket.next().await.unwrap().unwrap().into_data();
    assert_eq!(packet.len(), 32_769);
    assert_eq!(packet[0], 1);
    occupying_write.await.unwrap().unwrap();
    let outcome = blocked.await.unwrap_err();
    assert_eq!(
        (outcome.reason, outcome.dispatch),
        ("browser_human_control", Dispatch::NotDispatched)
    );
    assert!(
        timeout(Duration::from_millis(25), socket.next())
            .await
            .is_err()
    );

    let (first, ()) = tokio::join!(command(&client, "x".repeat(524_288), || true), async {
        let prefix = socket.next().await.unwrap().unwrap().into_data();
        assert_eq!(prefix[0], 0);
        assert!(prefix.starts_with(b"\x00{\"id\":"));
        drop(socket);
    });
    assert_eq!(first.unwrap_err().dispatch, Dispatch::Unknown);
    assert_eq!(
        command(&client, "must not replay".into(), || true)
            .await
            .unwrap_err()
            .dispatch,
        Dispatch::NotDispatched
    );

    let resume = EnvdBrowserSource::resume(browser.clone(), "retained-fixture".into());
    let (successor, (mut socket, new_token)) = tokio::join!(resume.ensure_ready(), async {
        let describe = request(&mut peer, "browser.describe").await;
        answer(
            &mut peer,
            &describe,
            state("disconnected", "rotated", Some("first")),
        )
        .await;
        open(
            &browser,
            &mut peer,
            "browser.open_resumable_cdp",
            "rotated",
            Some("first"),
        )
        .await
    });
    assert_ne!(first_token, new_token);
    drop(client);
    drop(transport);
    let successor = successor.unwrap();
    let (sent, (), received) = tokio::join!(
        successor.send("{}".into(), permit()),
        async {
            assert_eq!(
                socket.next().await.unwrap().unwrap().into_data(),
                Bytes::from_static(b"\x01{}")
            );
            socket
                .send(Message::Binary(Bytes::from_static(b"\x01[]")))
                .await
                .unwrap();
        },
        successor.recv(),
    );
    assert!(sent.is_ok());
    assert_eq!(received.unwrap().as_deref(), Some("[]"));
}
