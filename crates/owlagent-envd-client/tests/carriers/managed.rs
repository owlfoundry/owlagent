use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use futures_util::future::BoxFuture;
use owlagent_envd_client::{
    EgressDestinations, EgressSecret, EgressSecretStatus, EgressUpdateParams,
    inventory::Capabilities,
    session::{
        Acquire, Acquisition, AcquisitionStore, Cleanup, Device, DeviceIdentity, ReadySession,
        Recovery, SessionError, SessionPolicy,
    },
    tunnel::BrowserSlot,
};

use super::*;

struct Store {
    record: Mutex<Acquisition>,
    reject: AtomicBool,
}

impl Store {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            record: Mutex::new(Acquisition::Vacant),
            reject: AtomicBool::new(false),
        })
    }

    fn recovery(self: &Arc<Self>) -> Recovery {
        Recovery {
            state: self.record.lock().unwrap().clone(),
            close: Cleanup::Detach,
            store: self.clone(),
        }
    }
}

impl AcquisitionStore for Store {
    fn compare_exchange(&self, previous: Acquisition, next: Acquisition) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            let mut record = self.record.lock().unwrap();
            if self.reject.load(Ordering::Relaxed) || *record != previous {
                return false;
            }
            *record = next;
            true
        })
    }
}

fn identity() -> DeviceIdentity {
    DeviceIdentity {
        id: "device-fixture".into(),
        generation: NonZeroU64::new(7).unwrap(),
    }
}

fn policy() -> SessionPolicy {
    SessionPolicy {
        configuration: json!({"working_directory":"/test"}),
        path_style: "posix".into(),
        required_methods: vec!["file.stat".into()],
        check: Arc::new(|_| true),
    }
}

async fn initialize_on(client: Client, peer: &mut Peer) -> Device {
    let (device, ()) = tokio::join!(
        Device::initialize(client, identity(), Capabilities::all()),
        async {
            let request = peer.control().await;
            assert_eq!(request["method"], "initialize");
            assert_eq!(request["params"]["expected_device_id"], "device-fixture");
            assert!(request.get("eip_session").is_none());
            peer.answer(
                &request,
                json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":descriptor(None)}),
            )
            .await;
        }
    );
    device.unwrap()
}

#[tokio::test]
async fn device_metadata_requires_no_session_and_fences_generation() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    for generation in [7, 8] {
        let (description, ()) = tokio::join!(device.describe(), async {
            let wire = request(&mut peer, "device.describe").await;
            assert_eq!(wire["params"], json!({}));
            assert!(wire.get("eip_session").is_none());
            let mut descriptor = descriptor(None);
            descriptor["generation"] = json!(generation);
            peer.answer(&wire, json!({"descriptor":descriptor})).await;
        });
        let (metrics, ()) = tokio::join!(device.metrics(), async {
            let wire = request(&mut peer, "device.metrics").await;
            assert_eq!(
                wire["params"],
                json!({"expected_device_id":"device-fixture","expected_generation":7})
            );
            assert!(wire.get("eip_session").is_none());
            peer.answer(&wire, json!({"device_id":"device-fixture","generation":generation,"sample_interval_ms":1000})).await;
        });
        let (page, ()) = tokio::join!(device.list_directory("/test", 2, 3), async {
            let wire = request(&mut peer, "directory.list").await;
            assert_eq!(
                wire["params"],
                json!({"expected_device_id":"device-fixture","expected_generation":7,"path":"/test","offset":2,"limit":3})
            );
            assert!(wire.get("eip_session").is_none());
            if generation == 7 {
                peer.answer(&wire, json!({"path":"/test","entries":[],"next_offset":5}))
                    .await;
            } else {
                error(&mut peer, &wire, -32003, json!({"error_type":"protocol_incompatible","dispatch_stage":"pre_dispatch","retry_hint":"never"})).await;
            }
        });
        if generation == 7 {
            assert_eq!(description.unwrap()["generation"], 7);
            assert_eq!(metrics.unwrap()["sample_interval_ms"], 1000);
            assert_eq!(page.unwrap()["next_offset"], 5);
        } else {
            assert!(matches!(description, Err(SessionError::Policy)));
            assert!(matches!(metrics, Err(SessionError::Policy)));
            assert!(matches!(
                page,
                Err(SessionError::Transport(TransportError::Remote(_)))
            ));
        }
    }
}

async fn request(peer: &mut Peer, method: &str) -> Value {
    let request = peer.control().await;
    assert_eq!(request["method"], method);
    request
}

fn screen_params() -> Value {
    json!({"context":{"operation_id":"open-screen"},"target_id":"display","max_dimension":256})
}

fn screen_result(handle: &str) -> Value {
    json!({"reader":handle,"target_id":"display","display_width":100,"display_height":150,"mime_type":"image/jpeg"})
}

async fn open_screen(session: &ReadySession, peer: &mut Peer, handle: &str) {
    let (result, ()) = tokio::join!(
        session.call("computer.open_screen_stream", screen_params()),
        async {
            let request = request(peer, "computer.open_screen_stream").await;
            peer.answer(&request, screen_result(handle)).await;
        }
    );
    assert_eq!(result.unwrap()["reader"], handle);
}

async fn reply_ready(peer: &mut Peer, generation: u64) {
    let readiness = request(peer, "environment.readiness").await;
    peer.answer(
        &readiness,
        json!({"ready":true,"device_id":"device-fixture","generation":generation,
        "session_id": readiness["eip_session"]}),
    )
    .await;
}

async fn reply_acquisition(peer: &mut Peer, wire: &Value, id: &str, epoch: u64) {
    let mut value = descriptor(Some(id));
    value["owner_epoch"] = json!(epoch);
    peer.answer(wire, json!({"descriptor": value})).await;
}

async fn open(device: &Device, peer: &mut Peer, store: &Arc<Store>, id: &str) -> ReadySession {
    let policy = policy();
    let (result, ()) = tokio::join!(
        device.acquire(&policy, store.recovery(), Acquire::Ordinary, None),
        async {
            let wire = request(peer, "session.open").await;
            assert_eq!(
                wire["params"]["configuration"]["working_directory"],
                "/test"
            );
            assert_eq!(wire["params"]["expected_generation"], 7);
            assert!(matches!(
                store.recovery().state,
                Acquisition::Opening { .. }
            ));
            reply_acquisition(peer, &wire, id, 1).await;
            reply_ready(peer, 7).await;
        }
    );
    result.unwrap()
}

#[tokio::test]
async fn typed_egress_update_uses_ready_session_and_returns_revision_and_metadata() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let session = open(&device, &mut peer, &Store::new(), "egress").await;
    let params = EgressUpdateParams {
        expected_revision: NonZeroU64::new(3).unwrap(),
        destinations: Some(EgressDestinations::Allowlist { hosts: Vec::new() }),
        upsert_secrets: vec![EgressSecret {
            env: "TEST_KEY".into(),
            value: "test-value".into(),
            inject_hosts: vec!["api.example.com".into()],
        }],
        remove_secrets: vec!["OLD_KEY".into()],
    };
    let invalid = EgressUpdateParams {
        remove_secrets: vec!["X".into(); 65],
        ..params.clone()
    };
    assert!(matches!(
        session.update_egress(&invalid).await,
        Err(TransportError::Local(_))
    ));
    let (updated, ()) = tokio::join!(session.update_egress(&params), async {
        let update = request(&mut peer, "egress.update").await;
        assert_eq!(update["eip_session"], "egress");
        assert_eq!(update["eip_owner_epoch"], 1);
        assert_eq!(update["params"]["expected_revision"], 3);
        assert_eq!(update["params"]["set_secrets"][0]["env"], "TEST_KEY");
        assert_eq!(update["params"]["remove_secrets"], json!(["OLD_KEY"]));
        peer.answer(
            &update,
            json!({"egress":{
                "revision":4,"destinations":{"mode":"allowlist"},"future_field":true,
                "secrets":[{"env":"TEST_KEY","sentinel":"sentinel-test-key"}]
            }}),
        )
        .await;
    });
    let updated = updated.unwrap();
    assert_eq!(updated.revision.get(), 4);
    assert_eq!(
        updated.destinations,
        EgressDestinations::Allowlist { hosts: Vec::new() }
    );
    assert_eq!(
        updated.secrets,
        [EgressSecretStatus {
            env: "TEST_KEY".into(),
            sentinel: "sentinel-test-key".into(),
            inject_hosts: Vec::new(),
        }]
    );
    session.fence();
    assert!(matches!(
        session.update_egress(&params).await,
        Err(TransportError::Attachment)
    ));
}

#[tokio::test]
async fn managed_zoom_uses_its_own_negotiated_source_and_can_discard_without_file_access() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let policy = policy();
    let (session, ()) = tokio::join!(
        device.acquire(&policy, Store::new().recovery(), Acquire::Ordinary, None),
        async {
            let wire = request(&mut peer, "session.open").await;
            let mut native = descriptor(Some("zoom-scope"));
            native["available_methods"]
                .as_array_mut()
                .unwrap()
                .retain(|method| {
                    !matches!(
                        method.as_str(),
                        Some("computer.observe" | "file.open_reader")
                    )
                });
            peer.answer(&wire, json!({"descriptor":native})).await;
            reply_ready(&mut peer, 7).await;
        }
    );
    let session = session.unwrap();
    for (handle, attach) in [("zoom-ok", true), ("zoom-abandon", false)] {
        let (opened, ()) = tokio::join!(
            session.call(
                "computer.zoom",
                json!({
                    "context":{"operation_id":handle}, "observation_id":"observed",
                    "region":{"left":0,"top":0,"right":2,"bottom":1}
                })
            ),
            async {
                let wire = request(&mut peer, "computer.zoom").await;
                peer.answer(&wire, json!({"reader":handle,"size_bytes":3,"expires_at":"2026-08-20T00:01:00Z",
                "image":{"source_observation_id":"observed","target_id":"display",
                    "source_width":2,"source_height":1,"region":{"left":0,"top":0,"right":2,"bottom":1},
                    "image_width":2,"image_height":1,"mime_type":"image/jpeg","captured_at":"2026-08-20T00:00:00Z"}})).await;
            }
        );
        assert_eq!(opened.unwrap()["reader"], handle);
        assert!(
            session
                .reader(handle, ReaderKind::Observation { size_bytes: 3 })
                .await
                .is_err()
        );
        if attach {
            let (closed, ()) = tokio::join!(
                async {
                    let mut reader = session
                        .reader(handle, ReaderKind::Zoom { size_bytes: 3 })
                        .await
                        .unwrap();
                    assert_eq!(
                        reader.next_chunk().await.unwrap().unwrap(),
                        Bytes::from_static(b"img")
                    );
                    assert!(reader.next_chunk().await.unwrap().is_none());
                    reader.close(&OperationId::new("close-zoom")).await
                },
                async {
                    peer.read_transfer(handle, vec![Bytes::from_static(b"img")], false)
                        .await;
                    let wire = request(&mut peer, "computer.close_observation").await;
                    assert_eq!(wire["params"]["reader"], handle);
                    peer.answer(&wire, completion(b"img")).await;
                }
            );
            closed.unwrap();
        } else {
            let (discarded, ()) = tokio::join!(session.discard_reader(handle), async {
                let reset = peer.data(Kind::Reset).await;
                assert_eq!(reset.selectors.handle(), handle);
                peer.frame(
                    &reset.selectors,
                    Kind::Reset,
                    reset.offset,
                    Bytes::new(),
                    reset.reset,
                )
                .await;
            });
            discarded.unwrap();
        }
    }
}

#[tokio::test]
async fn guarded_computer_dispatch_reports_local_refusal_and_reconciles_only_original_id() {
    use owlagent_envd_client::{protocol::request_digest, session::OriginalOperation};
    let (raw, mut peer) = reverse_socket_with(Config {
        deadline: Duration::from_millis(180),
        ..config()
    })
    .await;
    let device = initialize_on(raw, &mut peer).await;
    let session = open(&device, &mut peer, &Store::new(), "effect-scope").await;
    let method = "computer.press_keys";
    let operation = OperationId::new("press-once");
    let params = json!({"context":{"operation_id":operation},"keys":["control","a"]});
    let refused = session
        .call_computer_mutation(method, params.clone(), Box::new(|_| {}))
        .await;
    assert!(matches!(refused, Err(TransportError::NotAdmitted)));
    let digest = request_digest(method, params.clone()).unwrap();
    let (lost, ()) = tokio::join!(
        session.call_computer_mutation(
            method,
            params,
            Box::new(|send| {
                send();
            })
        ),
        async {
            let wire = request(&mut peer, method).await;
            assert_eq!(wire["params"]["context"]["operation_id"], json!(operation));
            assert_eq!(wire["params"]["keys"], json!(["control", "a"]));
            // Carrier loses the typed result; only the original receipt remains recoverable.
        }
    );
    assert!(matches!(lost, Err(TransportError::Disconnected)));
    let original = OriginalOperation {
        id: &operation,
        method,
        digest: Some(&digest),
    };
    let (verified, ()) = tokio::join!(session.receipt(&original), async {
        let wire = request(&mut peer, "receipt.get").await;
        assert_eq!(wire["params"]["operation_id"], json!(operation));
        peer.answer(
            &wire,
            json!({"receipt":receipt(method, &operation, &digest, "completed", Some("succeeded"))}),
        )
        .await;
    });
    assert_eq!(verified.unwrap().operation_id, operation);
}

#[tokio::test]
async fn ordinary_admission_is_closed_until_exact_readiness() {
    for rejection in ["boundary", "budget", "readiness", "none"] {
        let (raw, mut peer) = fragmented_pipes();
        let device = initialize_on(raw.clone(), &mut peer).await;
        assert!(
            Device::initialize(raw.clone(), identity(), Capabilities::all())
                .await
                .is_err()
        );
        let store = Store::new();
        let mut policy = policy();
        if rejection == "boundary" {
            policy.check = Arc::new(|native| native["boundary"]["privilege_gain_blocked"] == true);
        }
        let (result, ()) = tokio::join!(
            device.acquire(&policy, store.recovery(), Acquire::Ordinary, None),
            async {
                let wire = request(&mut peer, "session.open").await;
                let mut native = descriptor(Some("guarded"));
                if rejection == "budget" {
                    native["limits"]["max_response_bytes"] = json!(4095);
                }
                peer.answer(&wire, json!({"descriptor":native})).await;
                let scope = Session {
                    id: SessionId::new("guarded").unwrap(),
                    owner_epoch: NonZeroU64::MIN,
                };
                assert!(matches!(
                    raw.call(Some(&scope), "file.stat", stat_params("/test/file"))
                        .await,
                    Err(TransportError::Attachment)
                ));
                assert!(matches!(
                    raw.open_writer(&scope, "writer").await,
                    Err(TransportError::Attachment)
                ));
                if matches!(rejection, "none" | "readiness") {
                    reply_ready(&mut peer, if rejection == "none" { 7 } else { 8 }).await;
                }
                if matches!(rejection, "boundary" | "readiness") {
                    let close = request(&mut peer, "session.close").await;
                    assert_eq!(close["eip_session"], "guarded");
                    peer.answer(&close, json!({"closed":true})).await;
                }
            }
        );
        if rejection == "none" {
            let ready = result.unwrap();
            let (reply, ()) = tokio::join!(
                ready.call("file.stat", stat_params("/test/file")),
                peer.handle_control("file.stat")
            );
            assert!(reply.is_ok());
        } else if rejection == "budget" {
            assert!(matches!(result, Err(SessionError::Cleanup)));
            assert!(matches!(
                store.recovery().state,
                Acquisition::Opening { .. }
            ));
            assert!(
                timeout(Duration::from_millis(15), peer.control())
                    .await
                    .is_err()
            );
        } else {
            assert!(matches!(
                result,
                Err(SessionError::Policy | SessionError::Transport(_))
            ));
            assert!(matches!(
                store.recovery().state,
                Acquisition::Retired { .. }
            ));
        }
    }
}

#[tokio::test]
async fn unclaimed_open_closes_only_returned_session_without_reopening() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let store = Store::new();
    let sibling = open(&device, &mut peer, &Store::new(), "sibling").await;
    let lost = tokio::spawn({
        let device = device.clone();
        let store = store.clone();
        async move {
            device
                .acquire(&policy(), store.recovery(), Acquire::Ordinary, None)
                .await
        }
    });
    let wire = request(&mut peer, "session.open").await;
    lost.abort();
    assert!(lost.await.is_err());
    assert!(matches!(
        device
            .acquire(&policy(), store.recovery(), Acquire::Ordinary, None)
            .await,
        Err(SessionError::Unresolved)
    ));
    reply_acquisition(&mut peer, &wire, "late", 1).await;
    let close = request(&mut peer, "session.close").await;
    assert_eq!(close["eip_session"], "late");
    peer.answer(&close, json!({"closed":true})).await;
    assert!(matches!(
        store.recovery().state,
        Acquisition::Opening { .. }
    ));
    let (result, ()) = tokio::join!(
        sibling.call("file.stat", stat_params("/test/ok")),
        peer.handle_control("file.stat")
    );
    assert!(result.is_ok());
}

#[tokio::test]
async fn reservation_failure_fences_old_owner_and_lost_attach_keeps_epoch_high_water() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let store = Store::new();
    let old = open(&device, &mut peer, &store, "same").await;
    store.reject.store(true, Ordering::Relaxed);
    assert!(matches!(
        device
            .acquire(&policy(), store.recovery(), Acquire::Exact, Some(&old))
            .await,
        Err(SessionError::Reservation)
    ));
    assert!(matches!(
        old.call("file.stat", stat_params("/test/stale")).await,
        Err(TransportError::Attachment)
    ));
    old.close().await.unwrap();
    assert!(
        timeout(Duration::from_millis(30), peer.control())
            .await
            .is_err()
    );
    store.reject.store(false, Ordering::Relaxed);
    let lost = tokio::spawn({
        let device = device.clone();
        let store = store.clone();
        async move {
            device
                .acquire(&policy(), store.recovery(), Acquire::Exact, None)
                .await
        }
    });
    let epoch_two = request(&mut peer, "session.attach").await;
    assert_eq!(epoch_two["params"], json!({}));
    assert_eq!(epoch_two["eip_session"], "same");
    assert_eq!(epoch_two["eip_owner_epoch"], 2);
    lost.abort();
    assert!(lost.await.is_err());
    reply_acquisition(&mut peer, &epoch_two, "same", 2).await;
    let detach = request(&mut peer, "session.detach").await;
    assert_eq!(detach["eip_owner_epoch"], 2);
    peer.answer(&detach, json!({"detached":true})).await;
    let policy = policy();
    let (result, ()) = tokio::join!(
        device.acquire(&policy, store.recovery(), Acquire::Exact, None),
        async {
            let wire = request(&mut peer, "session.attach").await;
            assert_eq!(wire["eip_session"], "same");
            assert_eq!(wire["eip_owner_epoch"], 3);
            reply_acquisition(&mut peer, &wire, "same", 3).await;
            reply_ready(&mut peer, 7).await;
        }
    );
    assert_eq!(result.unwrap().selector().owner_epoch.get(), 3);
}

async fn error(peer: &mut Peer, wire: &Value, code: i32, data: Value) {
    let mut envelope = response(wire, Value::Null);
    envelope.as_object_mut().unwrap().remove("result");
    envelope["error"] = json!({"code": code, "message":"native detail", "data": data});
    peer.send(envelope.to_string().into(), false).await;
}

#[tokio::test]
async fn fixed_carrier_absence_requires_both_id_fields_or_neither_and_exact_never_opens() {
    for (id, generation, proven) in [
        (Some("device-fixture"), Some(7), true),
        (None, None, true),
        (Some("device-fixture"), None, false),
        (None, Some(7), false),
        (Some("other"), Some(7), false),
        (Some("device-fixture"), Some(8), false),
    ] {
        let (raw, mut peer) = reverse_socket().await;
        let device = initialize_on(raw, &mut peer).await;
        let store = Store::new();
        let old = open(&device, &mut peer, &store, "original").await;
        let policy = policy();
        let (outcome, ()) = tokio::join!(
            device.acquire(&policy, store.recovery(), Acquire::Exact, Some(&old)),
            async {
                let wire = request(&mut peer, "session.attach").await;
                let mut data = json!({"error_type":"session_not_found","dispatch_stage":"pre_dispatch","retry_hint":"never"});
                if let Some(id) = id {
                    data["device_id"] = json!(id);
                }
                if let Some(generation) = generation {
                    data["generation"] = json!(generation);
                }
                error(&mut peer, &wire, -32023, data).await;
            }
        );
        assert_eq!(matches!(outcome, Err(SessionError::Absent)), proven);
        assert_eq!(
            matches!(store.recovery().state, Acquisition::Retired { .. }),
            proven
        );
        assert!(
            timeout(Duration::from_millis(15), peer.control())
                .await
                .is_err()
        );
    }
}

async fn tunnel_socket(
    browser: &BrowserSlot,
    token: &str,
    suffix: &str,
) -> Option<WebSocketStream<TcpStream>> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut request = format!("ws://{addr}/tunnel{suffix}")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {AUTH}").parse().unwrap());
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "a13n.cdp.v1".parse().unwrap());
    request
        .headers_mut()
        .insert("X-A13n-Tunnel-Token", token.parse().unwrap());
    let (host, remote) = tokio::join!(
        async { browser.accept(listener.accept().await.unwrap().0).await },
        async { client_async(request, TcpStream::connect(addr).await.unwrap()).await }
    );
    assert_eq!(host.is_ok(), remote.is_ok());
    remote.ok().map(|(stream, response)| {
        assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "a13n.cdp.v1");
        stream
    })
}

fn browser_state(phase: &str, slot: &str) -> Value {
    json!({"device_id":"device-fixture","generation":7,"phase":phase,"slot":slot,"mode":"managed",
        "policy":"managed","channel":"chromium"})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tunnel_ack_and_socket_can_arrive_in_either_order_but_revoked_or_used_token_cannot_publish()
{
    for order in ["ack", "socket", "revoked", "wrong-slot"] {
        let (raw, mut peer) = reverse_socket().await;
        let device = initialize_on(raw, &mut peer).await;
        let session = open(&device, &mut peer, &Store::new(), "sibling").await;
        let browser = device.browser().unwrap();
        let (state, ()) = tokio::join!(browser.describe(), async {
            let wire = request(&mut peer, "browser.describe").await;
            assert!(wire.get("eip_session").is_none());
            peer.answer(&wire, browser_state("prepared", "original-slot"))
                .await;
        });
        let open = tokio::spawn({
            let browser = browser.clone();
            async move { browser.open(&state.unwrap()).await }
        });
        let wire = request(&mut peer, "browser.open_cdp").await;
        assert_eq!(wire["params"]["expected_slot"], "original-slot");
        let token = wire["params"]["tunnel_token"].as_str().unwrap();
        let ack = browser_state("opening", "original-slot");
        assert!(
            tunnel_socket(&browser, token, "?not-allowed")
                .await
                .is_none()
        );
        assert!(tunnel_socket(&browser, "wrong-token", "").await.is_none());
        if order == "ack" {
            peer.answer(&wire, ack.clone()).await;
        }
        let mut socket = tunnel_socket(&browser, token, "").await.unwrap();
        assert!(tunnel_socket(&browser, token, "").await.is_none());
        let pending_session = tokio::spawn({
            let session = session.clone();
            async move {
                session
                    .call("file.stat", stat_params("/test/in-flight"))
                    .await
            }
        });
        let pending = request(&mut peer, "file.stat").await;
        match order {
            "wrong-slot" => {
                peer.answer(&wire, browser_state("opening", "replaced-slot"))
                    .await;
            }
            "revoked" => browser.revoke(),
            "socket" => peer.answer(&wire, ack).await,
            _ => (),
        }
        let opened = timeout(DEADLINE, open).await.unwrap().unwrap();
        if matches!(order, "revoked" | "wrong-slot") {
            assert!(opened.is_err());
            assert!(tunnel_socket(&browser, token, "").await.is_none());
            assert!(matches!(
                timeout(DEADLINE, socket.next()).await.unwrap(),
                Some(Ok(Message::Close(_)))
            ));
        } else {
            let tunnel = opened.unwrap();
            socket
                .send(Message::Binary(Bytes::from_static(b"\x01{}")))
                .await
                .unwrap();
            assert_eq!(
                timeout(DEADLINE, tunnel.receive()).await.unwrap(),
                Some(Bytes::from_static(b"{}"))
            );
            assert_full_duplex_guarded_write(&tunnel, &mut socket).await;
            let browser = browser.clone();
            // A watchdog on another worker detects a synchronous self-deadlock.
            let send = tokio::spawn(async move {
                tunnel
                    .send_guarded(Bytes::from_static(b"{}"), move |_| {
                        browser.revoke();
                        Err("revoked at admission")
                    })
                    .await
            });
            assert_eq!(
                timeout(DEADLINE, send).await.unwrap().unwrap().unwrap(),
                Err("revoked at admission")
            );
            assert!(matches!(
                timeout(DEADLINE, socket.next()).await.unwrap(),
                Some(Ok(Message::Close(_)))
            ));
        }
        peer.answer(&pending, control_result(&pending)).await;
        assert!(
            timeout(DEADLINE, pending_session)
                .await
                .unwrap()
                .unwrap()
                .is_ok()
        );
        let (result, ()) = tokio::join!(
            session.call("file.stat", stat_params("/test/still-available")),
            peer.handle_control("file.stat")
        );
        assert!(result.is_ok());
    }
}

async fn assert_full_duplex_guarded_write(
    tunnel: &owlagent_envd_client::tunnel::Tunnel,
    socket: &mut WebSocketStream<TcpStream>,
) {
    assert_eq!(
        tunnel
            .send_guarded(Bytes::from_static(b"{}"), |_| Err("not admitted"))
            .await
            .unwrap(),
        Err("not admitted")
    );
    let ((), packet) = tokio::join!(
        async {
            tokio::select! {
                biased;
                message = tunnel.receive() => panic!("unexpected packet: {message:?}"),
                sent = tunnel.send(Bytes::from_static(b"{\"accepted\":true}")) => sent.unwrap(),
            }
        },
        timeout(DEADLINE, socket.next()),
    );
    assert_eq!(
        packet.unwrap().unwrap().unwrap(),
        Message::Binary(Bytes::from_static(b"\x01{\"accepted\":true}"))
    );
}

fn receipt(
    method: &str,
    operation: &OperationId,
    digest: &str,
    stage: &str,
    outcome: Option<&str>,
) -> Value {
    json!({"device_id":"device-fixture","generation":7,"session_id":"effect-scope","method":method,
        "operation_id": operation,"request_digest":digest,"stage":stage,"outcome":outcome,
        "observed_at":"2026-08-20T00:00:00Z"})
}

fn running() -> Value {
    let stream = |reference| {
        json!({"reference":reference,"producer_complete":false,"content_complete":false,
        "produced_bytes":0,"retained_bytes":0})
    };
    json!({"handle":"original-handle","device_id":"device-fixture","session_id":"effect-scope","generation":7,
        "status":{"phase":"running","cleanup":"pending"},"stdin_open":true,
        "output":{"stdout":stream("stdout"), "stderr":stream("stderr")}})
}

async fn reconcile_query(
    peer: &mut Peer,
    name: &str,
    field: &str,
    original: &OperationId,
    seen: &mut std::collections::HashSet<String>,
) -> Value {
    let wire = request(peer, name).await;
    assert_eq!(wire["eip_session"], "effect-scope");
    assert_eq!(wire["params"][field], json!(original));
    let query = wire["params"]["context"]["operation_id"].as_str().unwrap();
    assert!(
        seen.insert(query.to_owned()),
        "query must use a fresh operation ID"
    );
    wire
}

async fn pending_start(
    peer: &mut Peer,
    operation: &OperationId,
    digest: &str,
    seen: &mut std::collections::HashSet<String>,
) {
    let resolve = reconcile_query(
        peer,
        "process.resolve_start",
        "target_operation_id",
        operation,
        seen,
    )
    .await;
    error(peer, &resolve, -32043, json!({"error_type":"operation_in_progress","dispatch_stage":"dispatched","retry_hint":"reconcile_first"})).await;
    let lookup = reconcile_query(peer, "receipt.get", "operation_id", operation, seen).await;
    peer.answer(
        &lookup,
        json!({"receipt":receipt("process.start", operation, digest, "dispatched", None)}),
    )
    .await;
}

#[tokio::test]
async fn lost_start_looks_up_original_effect_and_never_dispatches_a_second_command() {
    use owlagent_envd_client::{
        protocol::{ErrorKind, request_digest},
        session::OriginalOperation,
    };
    for mode in ["success", "pending", "failure", "missing", "conflicting"] {
        let (raw, mut peer) = reverse_socket_with(Config {
            deadline: Duration::from_millis(180),
            ..config()
        })
        .await;
        let device = initialize_on(raw, &mut peer).await;
        let session = open(&device, &mut peer, &Store::new(), "effect-scope").await;
        let operation = OperationId::new("effect-once");
        let params = json!({"context":{"operation_id":operation}, "request":{"command":{"kind":"shell","profile_id":"test","script":"echo ok"}}});
        let digest = request_digest("process.start", params.clone()).unwrap();
        let original = OriginalOperation {
            id: &operation,
            method: "process.start",
            digest: Some(&digest),
        };
        let (unanswered, ()) = tokio::join!(session.call("process.start", params), async {
            let start = request(&mut peer, "process.start").await;
            assert_eq!(start["params"]["context"]["operation_id"], json!(operation));
        });
        assert!(matches!(unanswered, Err(TransportError::Disconnected)));
        let (result, ()) = tokio::join!(session.resolve_start(&original), async {
            let mut seen = std::collections::HashSet::from(["effect-once".into()]);
            if mode == "pending" {
                pending_start(&mut peer, &operation, &digest, &mut seen).await;
            }
            let resolve = reconcile_query(
                &mut peer,
                "process.resolve_start",
                "target_operation_id",
                &operation,
                &mut seen,
            )
            .await;
            let proof = receipt(
                "process.start",
                &operation,
                &digest,
                "completed",
                Some(if mode == "failure" {
                    "failed"
                } else {
                    "succeeded"
                }),
            );
            let missing = json!({"error_type":"unknown_outcome","dispatch_stage":"unknown","retry_hint":"reconcile_first"});
            match mode {
                "failure" => error(&mut peer, &resolve, -32053, json!({"error_type":"command_start_failed","dispatch_stage":"completed","retry_hint":"never","receipt":proof.clone(),"accepted_stdin_bytes":3,"emitted_items":1})).await,
                "missing" => error(&mut peer, &resolve, -32042, missing.clone()).await,
                _ => peer.answer(&resolve, json!({"receipt":proof,"process":running()})).await,
            }
            let lookup = reconcile_query(
                &mut peer,
                "receipt.get",
                "operation_id",
                &operation,
                &mut seen,
            )
            .await;
            match mode {
                "missing" => error(&mut peer, &lookup, -32042, missing).await,
                "conflicting" => peer.answer(&lookup, json!({"receipt": receipt("process.start", &operation, &"f".repeat(64), "completed", Some("succeeded"))})).await,
                _ => peer.answer(&lookup, json!({"receipt":proof})).await,
            }
        });
        match mode {
            "success" | "pending" => {
                assert_eq!(result.unwrap()["process"]["handle"], "original-handle");
            }
            "failure" => {
                let Err(TransportError::Remote(error)) = result else {
                    panic!("expected native failure")
                };
                assert_eq!(error.kind, ErrorKind::CommandStartFailed);
                assert_eq!(error.accepted_stdin_bytes, Some(3));
                assert_eq!(error.emitted_items, Some(1));
            }
            _ => assert_eq!(result.unwrap_err().effect(), Effect::UnknownEffect),
        }
        let (stat, ()) = tokio::join!(
            session.call("file.stat", stat_params("/test/next")),
            peer.handle_control("file.stat")
        );
        assert!(stat.is_ok()); // The next frame would instead be a replay if start were sent twice.
    }
}

#[tokio::test]
async fn lost_commit_has_one_publication_attempt_and_uses_original_receipt() {
    use owlagent_envd_client::session::OriginalOperation;
    let (raw, mut peer) = reverse_socket_with(Config {
        deadline: Duration::from_millis(180),
        ..config()
    })
    .await;
    let device = initialize_on(raw, &mut peer).await;
    let session = open(&device, &mut peer, &Store::new(), "effect-scope").await;
    let (writer, selectors) = tokio::join!(session.writer("candidate"), peer.attach("candidate"));
    let (sealed, ()) = tokio::join!(writer.unwrap().seal(), async {
        assert_eq!(peer.data(Kind::End).await.offset, 0);
        peer.frame(&selectors, Kind::EndAck, 0, Bytes::new(), None)
            .await;
    });
    let sealed = sealed.unwrap();
    let operation = OperationId::new("commit-once");
    let digest = sealed.request_digest(&operation).unwrap();
    let (unanswered, ()) = tokio::join!(sealed.commit(&operation), async {
        let commit = request(&mut peer, "file.commit_writer").await;
        assert_eq!(
            commit["params"]["context"]["operation_id"],
            json!(operation)
        );
    });
    assert!(matches!(unanswered, Err(TransportError::Disconnected)));
    // A RESET can reclaim an unaccepted candidate, not a commit already owned by Envd.
    let reset = peer.data(Kind::Reset).await;
    assert_eq!(reset.selectors, selectors);
    peer.frame(&selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
        .await;
    let original = OriginalOperation {
        id: &operation,
        method: "file.commit_writer",
        digest: Some(&digest),
    };
    let (proof, ()) = tokio::join!(session.receipt(&original), async {
        let lookup = reconcile_query(
            &mut peer,
            "receipt.get",
            "operation_id",
            &operation,
            &mut ["commit-once".into()].into_iter().collect(),
        )
        .await;
        peer.answer(&lookup, json!({"receipt": receipt("file.commit_writer", &operation, &digest, "completed", Some("succeeded"))})).await;
    });
    assert_eq!(proof.unwrap().operation_id, operation);
}

async fn http_request(listener: &TcpListener, method: &str) -> (BufReader<TcpStream>, Value) {
    let mut stream = BufReader::new(listener.accept().await.unwrap().0);
    let incoming = http_read(&mut stream).await;
    assert_eq!(incoming.method, "POST");
    assert_eq!(incoming.path, "/eip/control");
    assert_eq!(incoming.headers["authorization"], format!("Bearer {AUTH}"));
    let wire: Value = serde_json::from_slice(&incoming.body).unwrap();
    assert_eq!(wire["method"], method);
    (stream, wire)
}

async fn http_answer(stream: &mut BufReader<TcpStream>, reply: Value) -> std::io::Result<()> {
    let bytes = reply.to_string();
    stream.write_all(format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{bytes}", bytes.len()).as_bytes()).await
}

async fn http_reply(listener: &TcpListener, method: &str, result: impl FnOnce(&Value) -> Value) {
    let (mut stream, wire) = http_request(listener, method).await;
    http_answer(&mut stream, result(&wire)).await.unwrap();
}

async fn http_device(listener: &TcpListener) -> Device {
    let client = http::connect_with_access(
        &format!("http://{}", listener.local_addr().unwrap()),
        AUTH,
        false,
        config(),
        owlagent_core::PrivateNetworkAccess::AllowLocal,
    )
    .unwrap();
    let (device, ()) = tokio::join!(
        Device::initialize(client, identity(), Capabilities::all()),
        http_reply(listener, "initialize", |wire| {
            response(
                wire,
                json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":descriptor(None)}),
            )
        })
    );
    device.unwrap()
}

#[tokio::test]
async fn lost_close_ack_releases_unpublished_session_routes() {
    for cancel_during_close in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        timeout(DEADLINE, async {
            let device = http_device(&listener).await;
            // Exceed the 64 local Session slots without a single confirmed remote close.
            for index in 0..65 {
                let store = Store::new();
                let mut acquire = tokio::spawn({
                    let device = device.clone();
                    let store = store.clone();
                    async move { device.acquire(&policy(), store.recovery(), Acquire::Ordinary, None).await }
                });
                let (mut opening, wire) = tokio::select! {
                    request = http_request(&listener, "session.open") => request,
                    result = &mut acquire => panic!("Session slot unavailable: {:?}", result.unwrap().err()),
                };
                if !cancel_during_close {
                    acquire.abort();
                    assert!((&mut acquire).await.as_ref().is_err_and(tokio::task::JoinError::is_cancelled));
                }
                let id = format!("unpublished-{index}");
                http_answer(&mut opening, response(&wire, json!({"descriptor":descriptor(Some(&id))}))).await.unwrap();
                if cancel_during_close {
                    http_reply(&listener, "environment.readiness", |wire| {
                        response(wire, json!({"device_id":"device-fixture","generation":7,"ready":false,"session_id":id}))
                    }).await;
                }
                let (closing, close) = http_request(&listener, "session.close").await;
                assert_eq!(close["eip_session"], id);
                assert_eq!(close["eip_owner_epoch"], 1);
                if cancel_during_close {
                    // Drop the caller after the native close was dispatched, before any ACK.
                    // The fallback must fence the route without scheduling another close.
                    acquire.abort();
                    assert!((&mut acquire).await.as_ref().is_err_and(tokio::task::JoinError::is_cancelled));
                    assert!(matches!(store.recovery().state, Acquisition::Bound(_)));
                } else {
                    assert!(matches!(store.recovery().state, Acquisition::Opening { .. }));
                }
                drop(closing);
            }
            assert!(timeout(Duration::from_millis(25), listener.accept()).await.is_err());
        }).await.unwrap();
    }
}

#[tokio::test]
async fn late_bad_http_reply_leaves_reattached_reader_live() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    timeout(DEADLINE, async {
        let device = http_device(&listener).await;
        let store = Store::new();
        let policy = policy();
        let ready = |wire: &Value| response(wire, json!({"device_id":"device-fixture","generation":7,"ready":true,"session_id":"http-shared"}));
        let (old, ()) = tokio::join!(device.acquire(&policy, store.recovery(), Acquire::Ordinary, None), async {
            http_reply(&listener, "session.open", |wire| response(wire, json!({"descriptor":descriptor(Some("http-shared"))}))).await;
            http_reply(&listener, "environment.readiness", ready).await;
        });
        let old = old.unwrap();
        let old_call = tokio::spawn({
            let old = old.clone();
            async move { old.call("file.stat", stat_params("/test/old")).await }
        });
        let (mut late, old_wire) = http_request(&listener, "file.stat").await;
        let (current, ()) = tokio::join!(device.acquire(&policy, store.recovery(), Acquire::Exact, Some(&old)), async {
            http_reply(&listener, "session.attach", |wire| {
                let mut desc = descriptor(Some("http-shared"));
                desc["owner_epoch"] = json!(2);
                response(wire, json!({"descriptor":desc}))
            }).await;
            http_reply(&listener, "environment.readiness", ready).await;
        });
        let current = current.unwrap();
        let (opened, ()) = tokio::join!(current.call("computer.open_screen_stream", screen_params()),
            http_reply(&listener, "computer.open_screen_stream", |wire| response(wire, screen_result("screen-new"))));
        assert_eq!(opened.unwrap()["reader"], "screen-new");
        let kind = ReaderKind::Screen { max_dimension: 200 };
        let (reader, mut stream) = tokio::join!(current.reader("screen-new", kind), async {
            let mut stream = BufReader::new(listener.accept().await.unwrap().0);
            let request = http_read(&mut stream).await;
            assert_eq!(request.path, "/eip/transfer");
            assert_eq!(request.headers["eip-transfer-handle"], "screen-new");
            let length = record(1, 1).len() + 1;
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            stream
        });
        let mut reader = reader.unwrap();
        // An already fenced HTTP waiter can have closed its socket by now.
        let _ = http_answer(&mut late, response(&old_wire, json!({}))).await;
        assert!(old_call.await.unwrap().is_err());
        let mut frame = record(1, 1);
        frame.push(8);
        stream.write_all(&frame).await.unwrap();
        assert_eq!(reader.next_frame().await.unwrap().unwrap().jpeg, Bytes::from_static(&[8]));
    }).await.unwrap();
}

#[tokio::test]
async fn http_absence_without_responder_identity_is_unresolved() {
    for identified in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = http::connect_with_access(
            &format!("http://{}", listener.local_addr().unwrap()),
            AUTH,
            false,
            config(),
            owlagent_core::PrivateNetworkAccess::AllowLocal,
        )
        .unwrap();
        timeout(DEADLINE, async {
            let (device, ()) = tokio::join!(Device::initialize(client, identity(), Capabilities::all()), http_reply(&listener, "initialize", |wire| {
                response(wire, json!({"server":{"name":"a13n-envd","version":"1.0"},"descriptor":descriptor(None)}))
            }));
            let device = device.unwrap();
            assert!(device.browser().is_err());
            let store = Store::new();
            let policy = policy();
            let (session, ()) = tokio::join!(device.acquire(&policy, store.recovery(), Acquire::Ordinary, None), async {
                http_reply(&listener, "session.open", |wire| response(wire, json!({"descriptor":descriptor(Some("http-original"))}))).await;
                http_reply(&listener, "environment.readiness", |wire| response(wire, json!({"device_id":"device-fixture","generation":7,"ready":true,"session_id":"http-original"}))).await;
            });
            let session = session.unwrap();
            let (result, ()) = tokio::join!(device.acquire(&policy, store.recovery(), Acquire::Exact, Some(&session)), http_reply(&listener, "session.attach", |wire| {
                let mut data = json!({"error_type":"session_expired","dispatch_stage":"pre_dispatch","retry_hint":"never"});
                if identified {
                    data["device_id"] = json!("device-fixture");
                    data["generation"] = json!(7);
                }
                json!({"jsonrpc":"2.0","id":wire["id"],"eip_session":wire["eip_session"],"error":{"code":-32022,"message":"expired","data":data}})
            }));
            assert_eq!(matches!(result, Err(SessionError::Absent)), identified);
            assert_eq!(matches!(store.recovery().state, Acquisition::Retired { .. }), identified);
            assert!(timeout(Duration::from_millis(15), listener.accept()).await.is_err());
        }).await.unwrap();
    }
}

#[tokio::test]
async fn new_epoch_never_consumes_old_esf1_tail_or_loses_valid_scope_to_old_malformed_reply() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let store = Store::new();
    let old = open(&device, &mut peer, &store, "shared-scope").await;
    open_screen(&old, &mut peer, "old-screen").await;
    let kind = ReaderKind::Screen { max_dimension: 200 };
    let (reader, selectors) =
        tokio::join!(old.reader("old-screen", kind), peer.attach("old-screen"));
    let mut reader = reader.unwrap();
    let mut frame = record(1, 1);
    frame.push(7);
    frame.extend_from_slice(&record(2, 1)[..5]);
    peer.frame(&selectors, Kind::Chunk, 0, frame.into(), None)
        .await;
    assert_eq!(
        reader.next_frame().await.unwrap().unwrap().jpeg,
        Bytes::from_static(&[7])
    );
    let old_call = tokio::spawn({
        let old = old.clone();
        async move { old.call("file.stat", stat_params("/test/old")).await }
    });
    let old_wire = request(&mut peer, "file.stat").await;
    let policy = policy();
    let (current, ()) = tokio::join!(
        device.acquire(&policy, store.recovery(), Acquire::Exact, Some(&old)),
        async {
            let wire = request(&mut peer, "session.attach").await;
            reply_acquisition(&mut peer, &wire, "shared-scope", 2).await;
            reply_ready(&mut peer, 7).await;
        }
    );
    let current = current.unwrap();
    assert!(matches!(
        reader.next_frame().await,
        Err(TransportError::Disconnected)
    ));
    peer.answer(&old_wire, json!({})).await;
    assert!(matches!(
        old_call.await.unwrap(),
        Err(TransportError::InvalidResponse(_))
    ));
    assert!(matches!(
        current.reader("old-screen", kind).await,
        Err(TransportError::Attachment)
    ));
    open_screen(&current, &mut peer, "screen").await;
    let (fresh, ()) = tokio::join!(
        async {
            let mut reader = current.reader("screen", kind).await.unwrap();
            let first = reader.next_frame().await.unwrap().unwrap();
            assert_eq!(first.sequence, 1);
            assert_eq!(first.jpeg, Bytes::from_static(&[8]));
            assert!(reader.next_frame().await.unwrap().is_none());
            reader.close(&OperationId::new("close-new-screen")).await
        },
        async {
            let mut next = record(1, 1);
            next.push(8);
            peer.read_transfer(
                "screen",
                next.chunks(12).map(Bytes::copy_from_slice).collect(),
                false,
            )
            .await;
            let wire = request(&mut peer, "computer.close_screen_stream").await;
            assert_eq!(wire["eip_owner_epoch"], 2);
            peer.answer(&wire, control_result(&wire)).await;
        }
    );
    fresh.unwrap();
}

#[tokio::test]
async fn writer_borrow_keeps_session_alive_and_sealed_candidate_does_not_publish_after_detach() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let store = Store::new();
    let policy = policy();
    let (session, ()) = tokio::join!(
        device.acquire(&policy, store.recovery(), Acquire::Ordinary, None),
        async {
            let wire = request(&mut peer, "session.open").await;
            let mut desc = descriptor(Some("short-idle"));
            desc["lifecycle"]["idle_timeout_ms"] = json!(600);
            peer.answer(&wire, json!({"descriptor":desc})).await;
            reply_ready(&mut peer, 7).await;
        }
    );
    let session = session.unwrap();
    let (writer, selectors) = tokio::join!(
        session.writer("keepalive-candidate"),
        peer.attach("keepalive-candidate")
    );
    let (sealed, ()) = tokio::join!(writer.unwrap().seal(), async {
        let end = peer.data(Kind::End).await;
        assert_eq!(end.selectors, selectors);
        peer.frame(&selectors, Kind::EndAck, 0, Bytes::new(), None)
            .await;
    });
    let sealed = sealed.unwrap();
    drop(session);
    let keepalive = request(&mut peer, "session.keepalive").await;
    assert_eq!(keepalive["eip_session"], "short-idle");
    peer.answer(&keepalive, json!({"alive":true})).await;
    // The sealed writer was the final borrower. Dropping it only abandons, then detaches.
    let (cleanup, ()) = tokio::join!(sealed.abandon(), async {
        let reset = peer.data(Kind::Reset).await;
        assert_eq!(reset.selectors, selectors);
        peer.frame(&selectors, Kind::Reset, 0, Bytes::new(), reset.reset)
            .await;
    });
    cleanup.unwrap();
    let detach = request(&mut peer, "session.detach").await;
    assert_eq!(detach["eip_session"], "short-idle");
    peer.answer(&detach, json!({"detached":true})).await;
    assert!(
        timeout(Duration::from_millis(15), peer.control())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn lost_browser_ack_can_only_publish_after_same_slot_describe_and_delivers_message_bursts() {
    let (client, mut peer) = reverse_socket_with(Config {
        deadline: Duration::from_millis(220),
        ..config()
    })
    .await;
    let device = initialize_on(client, &mut peer).await;
    let browser = device.browser().unwrap();
    let (prepared, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, browser_state("prepared", "selected"))
            .await;
    });
    let open = tokio::spawn({
        let browser = browser.clone();
        async move { browser.open(&prepared.unwrap()).await }
    });
    let wire = request(&mut peer, "browser.open_cdp").await;
    let token = wire["params"]["tunnel_token"].as_str().unwrap();
    let mut socket = tunnel_socket(&browser, token, "").await.unwrap();
    assert!(!open.is_finished());
    let query = request(&mut peer, "browser.describe").await;
    peer.answer(&query, browser_state("opening", "selected"))
        .await;
    let tunnel = open.await.unwrap().unwrap();
    for message in [Bytes::from_static(b"\x01{}"), Bytes::from_static(b"\x01[]")] {
        socket.send(Message::Binary(message)).await.unwrap();
    }
    assert_eq!(
        timeout(DEADLINE, tunnel.receive()).await.unwrap(),
        Some(Bytes::from_static(b"{}"))
    );
    assert_eq!(
        timeout(DEADLINE, tunnel.receive()).await.unwrap(),
        Some(Bytes::from_static(b"[]"))
    );
    drop(peer);
    assert_eq!(timeout(DEADLINE, tunnel.receive()).await.unwrap(), None);
}

#[tokio::test]
async fn resumable_browser_uses_the_rotated_slot_and_one_fresh_token_per_epoch() {
    let (raw, mut peer) = reverse_socket_with(Config {
        deadline: Duration::from_millis(350),
        ..config()
    })
    .await;
    let device = initialize_on(raw, &mut peer).await;
    let browser = device.browser().unwrap();
    let describe = |phase: &'static str, slot: &'static str, retained: Option<&'static str>| {
        let mut state = browser_state(phase, slot);
        if let Some(retained) = retained {
            state["retained_slot"] = json!(retained);
        }
        state
    };
    let (prepared, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, describe("prepared", "first", None))
            .await;
    });
    let prepared = prepared.unwrap();
    assert!(
        browser
            .open_resumable(&prepared, "contains a space")
            .await
            .is_err()
    );
    let (first, token) = tokio::join!(
        browser.open_resumable(&prepared, "continuity-fixture"),
        async {
            let wire = request(&mut peer, "browser.open_resumable_cdp").await;
            assert_eq!(wire["params"]["expected_slot"], "first");
            assert_eq!(wire["params"]["continuity_key"], "continuity-fixture");
            let token = wire["params"]["tunnel_token"].as_str().unwrap().to_owned();
            let socket = tunnel_socket(&browser, &token, "").await.unwrap();
            // Drop the control ACK; describe may already see the authenticated socket connected.
            let description = request(&mut peer, "browser.describe").await;
            peer.answer(&description, describe("connected", "first", Some("first")))
                .await;
            (token, socket)
        }
    );
    let (token, socket) = token;
    let first = first.unwrap();
    drop(socket);
    assert!(timeout(DEADLINE, first.receive()).await.unwrap().is_none());
    let (unretained, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, describe("disconnected", "second", None))
            .await;
    });
    assert!(
        browser
            .open_resumable(&unretained.unwrap(), "continuity-fixture")
            .await
            .is_err()
    );
    let (retained, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, describe("disconnected", "second", Some("first")))
            .await;
    });
    let retained = retained.unwrap();
    assert_eq!(retained.retained_slot(), Some("first"));
    let (rejected, ()) = tokio::join!(browser.open_resumable(&retained, "wrong-key"), async {
        let wire = request(&mut peer, "browser.open_resumable_cdp").await;
        assert_eq!(wire["params"]["continuity_key"], "wrong-key");
        error(
            &mut peer,
            &wire,
            -32060,
            json!({"error_type":"conflict","dispatch_stage":"pre_dispatch","retry_hint":"never"}),
        )
        .await;
    });
    assert!(matches!(rejected, Err(TransportError::Remote(_))));
    let (second, mut socket) = tokio::join!(
        browser.open_resumable(&retained, "continuity-fixture"),
        async {
            let wire = request(&mut peer, "browser.open_resumable_cdp").await;
            assert_eq!(wire["params"]["expected_slot"], "second");
            assert_eq!(wire["params"]["continuity_key"], "continuity-fixture");
            let fresh = wire["params"]["tunnel_token"].as_str().unwrap();
            assert_ne!(fresh, token);
            assert!(tunnel_socket(&browser, &token, "").await.is_none());
            peer.answer(&wire, describe("opening", "second", Some("first")))
                .await;
            tunnel_socket(&browser, fresh, "").await.unwrap()
        }
    );
    let second = second.unwrap();
    socket
        .send(Message::Binary(Bytes::from_static(b"\x01{}")))
        .await
        .unwrap();
    assert_eq!(second.receive().await.unwrap(), Bytes::from_static(b"{}"));
}

#[tokio::test]
async fn stale_describe_does_not_revoke_a_successor_claim() {
    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let browser = device.browser().unwrap();
    let (old, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, browser_state("prepared", "old")).await;
    });
    let old_browser = browser.clone();
    let opening = tokio::spawn(async move { old_browser.open(&old.unwrap()).await });
    let wire = request(&mut peer, "browser.open_cdp").await;
    let delayed = tokio::spawn({
        let browser = browser.clone();
        async move { browser.describe().await }
    });
    let old_describe = request(&mut peer, "browser.describe").await;
    browser.revoke();
    assert!(opening.await.unwrap().is_err());
    assert!(
        tunnel_socket(
            &browser,
            wire["params"]["tunnel_token"].as_str().unwrap(),
            ""
        )
        .await
        .is_none()
    );
    let (new, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, browser_state("prepared", "new")).await;
    });
    let new = new.unwrap();
    let (outcome, _socket) = tokio::join!(browser.open(&new), async {
        let wire = request(&mut peer, "browser.open_cdp").await;
        peer.answer(&old_describe, browser_state("disconnected", "old"))
            .await;
        assert!(delayed.await.unwrap().is_ok());
        peer.answer(&wire, browser_state("opening", "new")).await;
        tunnel_socket(
            &browser,
            wire["params"]["tunnel_token"].as_str().unwrap(),
            "",
        )
        .await
        .unwrap()
    });
    assert!(outcome.is_ok());
}

#[tokio::test]
async fn detach_waits_for_borrowers_and_lost_close_ack_never_becomes_success() {
    let (raw, mut peer) = reverse_socket_with(Config {
        deadline: Duration::from_millis(120),
        ..config()
    })
    .await;
    let device = initialize_on(raw, &mut peer).await;
    let session = open(&device, &mut peer, &Store::new(), "lease").await;
    let borrowed = session.clone();
    assert!(matches!(session.close().await, Err(SessionError::Cleanup)));
    let (stat, ()) = tokio::join!(
        borrowed.call("file.stat", stat_params("/test/live")),
        peer.handle_control("file.stat")
    );
    assert!(stat.is_ok());
    drop(borrowed);
    let (closed, ()) = tokio::join!(session.close(), async {
        let close = request(&mut peer, "session.detach").await;
        assert_eq!(close["eip_session"], "lease");
    });
    assert!(matches!(closed, Err(SessionError::Cleanup)));
    assert!(matches!(session.close().await, Err(SessionError::Cleanup)));
    assert!(
        timeout(Duration::from_millis(100), peer.read_packet())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn retained_disconnect_is_active_during_prepare_and_pending_reconnect() {
    use owlagent_envd_client::tunnel::BrowserMode;
    use tokio::sync::Notify;

    let (raw, mut peer) = reverse_socket().await;
    let device = initialize_on(raw, &mut peer).await;
    let browser = device.browser().unwrap();
    let state = |phase| {
        let mut state = browser_state(phase, "current");
        state["retained_slot"] = json!("original");
        state
    };
    let (retained, ()) = tokio::join!(browser.describe(), async {
        let wire = request(&mut peer, "browser.describe").await;
        peer.answer(&wire, state("disconnected")).await;
    });
    let retained = retained.unwrap();
    assert!(matches!(
        browser.prepare(&retained, Some(BrowserMode::Attach)).await,
        Err(TransportError::Attachment)
    ));
    let (prepared, ()) = tokio::join!(
        browser.prepare(&retained, Some(BrowserMode::Managed)),
        async {
            let wire = request(&mut peer, "browser.prepare").await;
            assert_eq!(wire["params"]["expected_slot"], "current");
            peer.answer(&wire, state("disconnected")).await;
        }
    );
    let prepared = prepared.unwrap();
    assert_eq!(prepared.descriptor()["slot"], "current");
    assert_eq!(prepared.retained_slot(), Some("original"));
    let opening = Notify::new();
    let observed = Notify::new();
    let (reconnected, mut socket, ()) = tokio::join!(
        browser.open_resumable(&prepared, "continuity-fixture"),
        async {
            let wire = request(&mut peer, "browser.open_resumable_cdp").await;
            opening.notify_one();
            let describe = request(&mut peer, "browser.describe").await;
            // Envd still shows the retained epoch before it admits the new token.
            peer.answer(&describe, state("disconnected")).await;
            observed.notified().await;
            let token = wire["params"]["tunnel_token"].as_str().unwrap();
            peer.answer(&wire, state("opening")).await;
            tunnel_socket(&browser, token, "").await.unwrap()
        },
        async {
            opening.notified().await;
            let current = browser.describe().await.unwrap();
            assert_eq!(current.descriptor()["phase"], "disconnected");
            observed.notify_one();
        }
    );
    let tunnel = reconnected.unwrap();
    socket
        .send(Message::Binary(Bytes::from_static(b"\x01{}")))
        .await
        .unwrap();
    assert_eq!(tunnel.receive().await.unwrap(), Bytes::from_static(b"{}"));
}
