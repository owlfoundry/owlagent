use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use owlagent_core::ObjectRef;
use owlagent_storage::{StoreFuture, object::ObjectInfo};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Notify, mpsc},
    time::Instant,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use super::{
    BrowserBinding, BrowserCatalog, BrowserError, BrowserRun, BrowserRuntime, BrowserScope,
    BrowserSource, BrowserTool, CallPolicy, CdpSendPermit, CdpTransport, ControlState, Dispatch,
    TabAccess, WebSocketBrowserSource, WebSocketTransport,
    catalog::CommandTarget,
    cdp::{CdpClient, Command},
};

struct Carrier {
    sent: mpsc::Sender<String>,
    incoming: tokio::sync::Mutex<mpsc::Receiver<String>>,
    blocked: Option<Arc<Notify>>,
    blocked_method: Option<&'static str>,
    entered: Notify,
}

impl CdpTransport for Carrier {
    fn send(&self, text: String, permit: CdpSendPermit) -> BoxFuture<'_, Result<(), BrowserError>> {
        Box::pin(async move {
            let slot = self
                .sent
                .reserve()
                .await
                .map_err(|_| BrowserError::refused("browser_disconnected"))?;
            if let Some(blocked) = &self.blocked
                && self
                    .blocked_method
                    .is_none_or(|method| decode(&text)["method"] == method)
            {
                self.entered.notify_one();
                blocked.notified().await;
            }
            let mut slot = Some(slot);
            let mut text = Some(text);
            permit.commit(|| {
                slot.take().unwrap().send(text.take().unwrap());
                Ok(())
            })
        })
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(async move { Ok(self.incoming.lock().await.recv().await) })
    }
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn carrier(
    blocked: Option<Arc<Notify>>,
) -> (Arc<Carrier>, mpsc::Receiver<String>, mpsc::Sender<String>) {
    carrier_for(blocked, None)
}

fn carrier_for(
    blocked: Option<Arc<Notify>>,
    blocked_method: Option<&'static str>,
) -> (Arc<Carrier>, mpsc::Receiver<String>, mpsc::Sender<String>) {
    let (sent, commands) = mpsc::channel(8);
    let (replies, incoming) = mpsc::channel(8);
    (
        Arc::new(Carrier {
            sent,
            incoming: tokio::sync::Mutex::new(incoming),
            blocked,
            blocked_method,
            entered: Notify::new(),
        }),
        commands,
        replies,
    )
}

struct Source {
    calls: AtomicUsize,
    enter: Notify,
    ready: Notify,
    transport: Arc<dyn CdpTransport>,
}

impl Source {
    fn new(transport: Arc<dyn CdpTransport>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            enter: Notify::new(),
            ready: Notify::new(),
            transport,
        })
    }
}

impl BrowserSource for Source {
    fn ensure_ready(&self) -> BoxFuture<'_, Result<Arc<dyn CdpTransport>, BrowserError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.enter.notify_one();
            self.ready.notified().await;
            Ok(self.transport.clone())
        })
    }
}

#[tokio::test]
async fn invalid_arguments_leave_the_source_and_approval_inert() {
    let (transport, _commands, _replies) = carrier(None);
    let source = Source::new(transport);
    let scope = BrowserScope::new(
        BrowserRuntime::new(source.clone()),
        TabAccess::Owned,
        vec![],
    );
    let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "fixture".into());
    for (tool, args) in [
        (BrowserTool::Read, json!({"kind":"invalid"})),
        (
            BrowserTool::Act,
            json!({"action":{"kind":"click","target":{"kind":"ref","ref":"e1"},"button":"invalid"}}),
        ),
        (
            BrowserTool::Act,
            json!({"action":{"kind":"click","target":{"kind":"ref","ref":"e1"},"count":3}}),
        ),
        (
            BrowserTool::Act,
            json!({"action":{"kind":"fill","target":{"kind":"visual","screenshot":"s1","x":0.5,"y":0.5},"text":"text"}}),
        ),
        (
            BrowserTool::Act,
            json!({"action":{"kind":"hover","target":{"kind":"visual","screenshot":"s1","x":2,"y":0.5}}}),
        ),
    ] {
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            run.execute(
                tool,
                args,
                CancellationToken::new(),
                None,
                CallPolicy {
                    approve: Some(Arc::new(|_, _, _| {
                        panic!("invalid arguments reached approval")
                    })),
                    ..CallPolicy::default()
                },
            ),
        )
        .await
        .unwrap();
        assert_eq!(result.dispatch, Dispatch::NotDispatched);
        assert_eq!(result.value["reason"], "browser_arguments_invalid");
    }
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn catalog_selection_is_inert_and_aliases_share_one_flight() {
    let (transport, _commands, _replies) = carrier(None);
    let source = Source::new(transport);
    let runtime = BrowserRuntime::new(source.clone());
    let binding = |key| {
        BrowserBinding::new(
            key,
            BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]),
        )
    };
    let empty = BrowserCatalog::new(vec![], None).unwrap();
    assert!(
        empty
            .offered(&BrowserTool::ALL.into_iter().collect())
            .is_empty()
    );
    let catalog = BrowserCatalog::new(vec![binding("a"), binding("b")], None).unwrap();
    assert_eq!(
        catalog.select(None).err().unwrap().reason,
        "browser_selector_required"
    );
    assert_eq!(
        catalog.projection(&BrowserTool::ALL.into_iter().collect())["browsers"][0]["status"],
        "unchecked"
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
    let first = catalog.select(Some("a")).unwrap();
    let second = catalog.select(Some("b")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let cancelled = CancellationToken::new();
    let pending = tokio::spawn({
        let cancelled = cancelled.clone();
        async move { first.scope.runtime.ready(deadline, &cancelled).await }
    });
    source.enter.notified().await;
    cancelled.cancel();
    assert_eq!(
        pending.await.unwrap().err().unwrap().reason,
        "browser_cancelled"
    );
    source.ready.notify_one();
    second
        .scope
        .runtime
        .ready(deadline, &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn websocket_routes_out_of_order_responses_without_crossing_sessions() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (pong, pong_received) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let payload = bytes::Bytes::from_static(b"connectivity");
        ws.send(Message::Ping(payload.clone())).await.unwrap();
        assert_eq!(ws.next().await.unwrap().unwrap(), Message::Pong(payload));
        pong.send(()).unwrap();
        let a = decode(ws.next().await.unwrap().unwrap().to_text().unwrap());
        let b = decode(ws.next().await.unwrap().unwrap().to_text().unwrap());
        for message in [
            json!({"sessionId":"other","id":b["id"],"result":{"bad":true}}),
            json!({"sessionId":b["sessionId"],"id":b["id"],"error":{"code":-32602}}),
            json!({"sessionId":a["sessionId"],"id":a["id"],"result":{"ok":true}}),
        ] {
            ws.send(Message::text(message.to_string())).await.unwrap();
        }
    });
    let carrier = WebSocketTransport::connect_with_access(
        &format!("ws://{address}/devtools/browser/fixture"),
        owlagent_core::PrivateNetworkAccess::AllowLocal,
    )
    .await
    .unwrap();
    let client = CdpClient::new(carrier, Arc::new(|_, _, _| {}), || {});
    // No application writer is active yet; Pong must flush independently.
    tokio::time::timeout(Duration::from_secs(5), pong_received)
        .await
        .unwrap()
        .unwrap();
    let a: Arc<str> = "a".into();
    let b: Arc<str> = "b".into();
    let deadline = Instant::now() + Duration::from_secs(5);
    let cancel = CancellationToken::new();
    let command = |session| Command {
        session: Some(session),
        method: "Page.getLayoutMetrics",
        params: json!({}),
        deadline,
        cancel: &cancel,
        dialog: None,
        lost: None,
        admission: Box::new(|send| send()),
        late: None,
    };
    let (a, b) = tokio::join!(client.command(command(&a)), client.command(command(&b)));
    assert_eq!(a.unwrap(), json!({"ok":true}));
    assert_eq!(
        b.unwrap_err(),
        BrowserError::refused("browser_cdp_command_rejected")
    );
    server.await.unwrap();
}

fn decode(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

#[tokio::test(start_paused = true)]
async fn takeover_closes_send_admission_before_waiting_writer_commits() {
    let queued = Arc::new(Notify::new());
    let (transport, mut commands, _replies) = carrier(Some(queued.clone()));
    let source = Source::new(transport.clone());
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let call = runtime.dispatch_scope(
        scope,
        Instant::now() + Duration::from_secs(5),
        CancellationToken::new(),
    );
    let task = tokio::spawn(async move {
        call.command("Target.getTargets", json!({}), CommandTarget::default())
            .await
    });
    transport.entered.notified().await;
    runtime.takeover().await.unwrap();
    assert_eq!(runtime.control_state(), ControlState::Human);
    queued.notify_one();
    assert_eq!(
        task.await.unwrap().unwrap_err(),
        BrowserError::refused("human_control")
    );
    assert!(commands.try_recv().is_err());
}

#[tokio::test]
async fn handback_notifications_coalesce_on_both_sides_of_reopening() {
    use super::HandbackRegistration::{AlreadyAvailable, Registered, Retired};

    let (transport, _commands, _replies) = carrier(None);
    let runtime = BrowserRuntime::new(Source::new(transport));
    runtime.takeover().await.unwrap();
    let epoch = runtime.control.current().epoch;
    let received = Arc::new(AtomicUsize::new(0));
    let notify: Arc<dyn Fn(super::HandbackNotice) + Send + Sync> = Arc::new({
        let received = received.clone();
        move |_| {
            received.fetch_add(1, Ordering::Relaxed);
        }
    });
    assert_eq!(
        runtime.register_handback_notice("thread", notify.clone()),
        Registered {
            control_epoch: epoch
        }
    );
    runtime.control.register("thread", epoch, &notify);
    runtime.handback().unwrap();
    assert_eq!(
        runtime.register_handback_notice("another", notify.clone()),
        AlreadyAvailable
    );
    runtime.control.register("thread", epoch, &notify);
    runtime.control.register("other", epoch, &notify);
    assert_eq!(received.load(Ordering::Relaxed), 2);
    runtime.takeover().await.unwrap();
    assert!(matches!(
        runtime.register_handback_notice("thread", notify.clone()),
        Registered { .. }
    ));
    runtime.retire();
    assert_eq!(runtime.register_handback_notice("thread", notify), Retired);
    assert_eq!(received.load(Ordering::Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn late_create_is_owned_by_global_caller_and_scope_cleanup_preserves_borrowed_tabs() {
    let (transport, mut commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let cancel = CancellationToken::new();
    let create = tokio::spawn({
        let scope = scope.clone();
        let call = runtime.dispatch_scope(
            scope.clone(),
            Instant::now() + Duration::from_secs(5),
            cancel.clone(),
        );
        async move { scope.create(&call, "about:blank").await }
    });
    let discover = decode(&commands.recv().await.unwrap());
    assert_eq!(discover["method"], "Target.setDiscoverTargets");
    replies
        .send(json!({"id":discover["id"],"result":{}}).to_string())
        .await
        .unwrap();
    let command = decode(&commands.recv().await.unwrap());
    assert_eq!(command["method"], "Target.createTarget");
    cancel.cancel();
    assert_eq!(
        create.await.unwrap().err().unwrap().dispatch,
        Dispatch::Unknown
    );
    let mut control = runtime.control.subscribe();
    let takeover = tokio::spawn({
        let runtime = runtime.clone();
        async move { runtime.takeover().await }
    });
    control.changed().await.unwrap();
    assert_eq!(control.borrow().state, ControlState::Draining);
    assert!(!takeover.is_finished());
    replies.send(json!({"method":"Target.targetCreated","params":{"targetInfo":{"targetId":"user","type":"page"}}}).to_string()).await.unwrap();
    replies.send(json!({"method":"Target.targetCreated","params":{"targetInfo":{"targetId":"popup","type":"page","openerId":"created"}}}).to_string()).await.unwrap();
    replies
        .send(json!({"id":command["id"],"result":{"targetId":"created"}}).to_string())
        .await
        .unwrap();
    takeover.await.unwrap().unwrap();
    assert_eq!(runtime.control_state(), ControlState::Human);
    runtime.handback().unwrap();
    let snapshot = scope.snapshot();
    assert_eq!(snapshot.access, TabAccess::Global);
    assert_eq!(snapshot.selected_target_id, None);
    assert!(snapshot.owned_target_ids.contains("created"));
    assert!(!snapshot.owned_target_ids.contains("user"));
    let close = tokio::spawn({
        let scope = scope.clone();
        async move { scope.close().await }
    });
    for expected in ["created", "popup", "late-popup"] {
        let target = next_command(&mut commands, "Target.closeTarget").await;
        assert_eq!(target["params"]["targetId"], expected);
        if expected == "popup" {
            target_destroyed(&replies, expected).await;
        }
        acknowledge(&replies, &target, json!({"success":true})).await;
        if expected == "created" {
            // The ACK arrived, but the renderer can still create a popup while closing.
            replies.send(json!({"method":"Target.targetCreated","params":{"targetInfo":{"targetId":"late-popup","type":"page","openerId":"created"}}}).to_string()).await.unwrap();
        }
        if expected != "popup" {
            target_destroyed(&replies, expected).await;
        }
    }
    let snapshot = next_command(&mut commands, "Target.getTargets").await;
    acknowledge(&replies, &snapshot, page_targets(&["user"])).await;
    close.await.unwrap().unwrap();
    assert!(commands.try_recv().is_err());
}

async fn target_destroyed(replies: &mpsc::Sender<String>, target: &str) {
    replies
        .send(json!({"method":"Target.targetDestroyed","params":{"targetId":target}}).to_string())
        .await
        .unwrap();
}

async fn next_command(commands: &mut mpsc::Receiver<String>, method: &str) -> Value {
    let command = decode(&commands.recv().await.unwrap());
    assert_eq!(command["method"], method);
    command
}

async fn acknowledge(replies: &mpsc::Sender<String>, command: &Value, result: Value) {
    let mut response = json!({"id":command["id"],"result":result});
    if let Some(session) = command.get("sessionId") {
        response["sessionId"] = session.clone();
    }
    replies.send(response.to_string()).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn owned_initial_claims_are_one_shot_and_do_not_commit_after_close() {
    let (transport, mut commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let owned = BrowserScope::new(
        runtime.clone(),
        TabAccess::Owned,
        vec!["a".into(), "b".into()],
    );
    let racing = BrowserScope::new(runtime.clone(), TabAccess::Owned, vec!["c".into()]);
    let dispatch = |scope: Arc<BrowserScope>| {
        runtime.dispatch_scope(
            scope,
            Instant::now() + Duration::from_secs(5),
            CancellationToken::new(),
        )
    };
    let refresh = |scope: Arc<BrowserScope>| {
        let call = dispatch(scope.clone());
        tokio::spawn(async move { scope.refresh(&call).await })
    };
    let initial = refresh(owned.clone());
    let discover = next_command(&mut commands, "Target.setDiscoverTargets").await;
    acknowledge(&replies, &discover, json!({})).await;
    let get = next_command(&mut commands, "Target.getTargets").await;
    acknowledge(&replies, &get, page_targets(&["a", "b"])).await;
    let pages = initial.await.unwrap().unwrap();
    assert_eq!(pages.len(), 2);
    let a = pages
        .into_iter()
        .find(|page| page.id.as_ref() == "a")
        .unwrap();
    let close_a = || {
        let call = dispatch(owned.clone());
        let (owned, a) = (owned.clone(), a.clone());
        tokio::spawn(async move { owned.close_page(&call, &a, None).await })
    };
    let rejected = close_a();
    let close = next_command(&mut commands, "Target.closeTarget").await;
    acknowledge(&replies, &close, json!({"success":false})).await;
    assert_eq!(
        rejected.await.unwrap().unwrap_err().reason,
        "browser_tab_close_failed"
    );
    assert!(a.live());
    let retry = close_a();
    let close = next_command(&mut commands, "Target.closeTarget").await;
    acknowledge(&replies, &close, json!({"success":true})).await;
    target_destroyed(&replies, "a").await;
    retry.await.unwrap().unwrap();
    let remaining = refresh(owned);
    let get = next_command(&mut commands, "Target.getTargets").await;
    acknowledge(&replies, &get, page_targets(&["b"])).await;
    assert_eq!(remaining.await.unwrap().unwrap()[0].id.as_ref(), "b");

    let in_flight = refresh(racing.clone());
    let get = next_command(&mut commands, "Target.getTargets").await;
    let closing = tokio::spawn({
        let racing = racing.clone();
        async move { racing.close().await }
    });
    racing.closed.cancelled().await;
    assert!(!closing.is_finished());
    acknowledge(&replies, &get, page_targets(&["b", "c"])).await;
    assert_eq!(
        in_flight.await.unwrap().err().unwrap().reason,
        "browser_scope_closed"
    );
    closing.await.unwrap().unwrap();
    assert!(commands.try_recv().is_err());
    let replacement = refresh(BrowserScope::new(
        runtime.clone(),
        TabAccess::Owned,
        vec!["c".into()],
    ));
    let get = next_command(&mut commands, "Target.getTargets").await;
    acknowledge(&replies, &get, page_targets(&["c"])).await;
    assert_eq!(replacement.await.unwrap().unwrap()[0].id.as_ref(), "c");
}

#[tokio::test(start_paused = true)]
async fn waiting_for_shared_discovery_observes_each_scope_deadline_and_cancellation() {
    let (transport, mut commands, wire) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let owner = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let other = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let refresh = |scope: Arc<BrowserScope>, seconds, cancel| {
        let call = runtime.dispatch_scope(
            scope.clone(),
            Instant::now() + Duration::from_secs(seconds),
            cancel,
        );
        tokio::spawn(async move { scope.refresh(&call).await })
    };
    let initialize = refresh(owner, 30, CancellationToken::new());
    let discovery = next_command(&mut commands, "Target.setDiscoverTargets").await;
    let expires = refresh(other.clone(), 1, CancellationToken::new());
    let cancel = CancellationToken::new();
    let cancelled = refresh(other, 10, cancel.clone());
    tokio::task::yield_now().await;
    cancel.cancel();
    assert!(matches!(cancelled.await.unwrap(), Err(error) if error.reason == "browser_cancelled"));
    assert!(matches!(expires.await.unwrap(), Err(error) if error.reason == "browser_deadline"));
    assert!(!initialize.is_finished());
    acknowledge(&wire, &discovery, json!({})).await;
    let get = next_command(&mut commands, "Target.getTargets").await;
    acknowledge(&wire, &get, page_targets(&["target"])).await;
    assert_eq!(initialize.await.unwrap().unwrap()[0].id.as_ref(), "target");
}

#[tokio::test]
async fn tab_creation_reports_disconnection_at_its_own_dispatch_boundary() {
    for stage in [
        "Target.setDiscoverTargets",
        "Target.getTargets",
        "Target.attachToTarget",
    ] {
        let (transport, mut commands, wire) = carrier(None);
        let source = Source::new(transport);
        source.ready.notify_one();
        let runtime = BrowserRuntime::new(source);
        let scope = BrowserScope::new(runtime.clone(), TabAccess::Owned, vec!["target".into()]);
        let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "new".into());
        let invoke = run.execute(
            BrowserTool::Tabs,
            json!({"action":"new"}),
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        );
        let fault = async {
            loop {
                let frame = decode(&commands.recv().await.unwrap());
                let method = frame["method"].as_str().unwrap();
                if method == stage {
                    runtime
                        .ready(
                            Instant::now() + Duration::from_secs(3),
                            &CancellationToken::new(),
                        )
                        .await
                        .unwrap()
                        .retire();
                    break;
                }
                let reply = match method {
                    "Target.getTargets" => page_targets(&["target"]),
                    "Target.createTarget" => json!({"targetId":"created"}),
                    _ => json!({}),
                };
                acknowledge(&wire, &frame, reply).await;
            }
        };
        let (output, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(invoke, fault)
        })
        .await
        .unwrap_or_else(|_| panic!("did not reach {stage}"));
        assert_eq!(
            output.dispatch,
            if stage == "Target.attachToTarget" {
                Dispatch::Unknown
            } else {
                Dispatch::NotDispatched
            },
            "{stage}: {}",
            output.value
        );
        assert_ne!(output.value["dialog_pending"], true);
    }
}

#[tokio::test(start_paused = true)]
async fn tab_listing_preserves_the_dispatch_of_its_enumeration() {
    for (disconnect, dispatch, reason) in [
        (true, Dispatch::Unknown, "browser_disconnected"),
        (false, Dispatch::Dispatched, "browser_cdp_command_failed"),
    ] {
        let (transport, mut commands, wire) = carrier(None);
        let source = Source::new(transport);
        source.ready.notify_one();
        let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
        let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "list".into());
        let list = run.execute(
            BrowserTool::Tabs,
            json!({"action":"list"}),
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        );
        let fault = async {
            let discovery = next_command(&mut commands, "Target.setDiscoverTargets").await;
            acknowledge(&wire, &discovery, json!({})).await;
            let enumerate = next_command(&mut commands, "Target.getTargets").await;
            if disconnect {
                drop(wire);
            } else {
                wire.send(json!({"id":enumerate["id"],"error":{"code":-32603}}).to_string())
                    .await
                    .unwrap();
            }
        };
        let (output, ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(list, fault) })
                .await
                .unwrap();
        assert_eq!(output.dispatch, dispatch, "{}", output.value);
        assert_eq!(output.failure_reason(), Some(reason));
        assert_eq!(output.value["dispatch"], json!(dispatch));
    }
}

fn page_targets(ids: &[&str]) -> Value {
    json!({"targetInfos": ids.iter().map(|id| json!({"type":"page","targetId":id})).collect::<Vec<_>>()})
}

#[tokio::test]
async fn raw_commands_reject_session_overrides_and_every_file_path_variant() {
    let (transport, mut commands, _wire) = carrier(None);
    let source = Source::new(transport);
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "raw".into());
    assert!(
        BrowserTool::Cdp
            .validate(&json!({"method":"Page.getFrameTree","sessionId":"other"}))
            .is_err()
    );
    for args in [
        json!({"method":"DOM.setFileInputFiles","params":{"files":["/tmp/local"]}}),
        json!({"method":"DOM.getFileInfo","params":{"objectId":"a"}}),
        json!({"method":"Target.attachToTarget","params":{"targetId":"other"}}),
        json!({"method":"Page.setDownloadBehavior","params":{"downloadPath":"/tmp/local"}}),
        json!({"method":"Runtime.disable"}),
        json!({"method":"Input.dispatchDragEvent","params":{"type":"drop","x":1,"y":2,"data":{"items":[],"dragOperationsMask":1,"files":["/tmp/local"]}}}),
    ] {
        assert!(BrowserTool::Cdp.validate(&args).is_ok(), "{args}");
        let output = run
            .execute(
                BrowserTool::Cdp,
                args,
                CancellationToken::new(),
                None,
                CallPolicy::default(),
            )
            .await;
        assert_eq!(output.dispatch, Dispatch::NotDispatched);
        assert_eq!(output.value["ok"], false);
        assert!(output.failure_reason().unwrap().ends_with("_denied"));
    }
    assert!(commands.try_recv().is_err());
    assert!(BrowserTool::Cdp.validate(&json!({"method":"Input.dispatchDragEvent","params":{"type":"drop","x":1,"y":2,"data":{"items":[{"mimeType":"text/plain","data":"text"}],"dragOperationsMask":1}}})).is_ok());
}

/// Set `OWLAGENT_CHROMIUM` to an installed Chromium executable and explicitly run
/// ignored Chromium tests. No running user browser or persistent profile is used.
#[tokio::test]
#[ignore = "requires OWLAGENT_CHROMIUM and a runnable Chromium installation"]
#[expect(
    clippy::too_many_lines,
    reason = "one native browser and one reference lifecycle"
)]
async fn chromium_observe_act_and_retire_references() {
    let chromium = std::env::var_os("OWLAGENT_CHROMIUM")
        .expect("set OWLAGENT_CHROMIUM to a Chromium executable");
    let profile = tempfile::tempdir().unwrap();
    let mut process = tokio::process::Command::new(chromium)
        .arg("--headless=new")
        .arg("--disable-dev-shm-usage")
        .arg("--disable-background-networking")
        .arg("--remote-debugging-address=127.0.0.1")
        .arg("--remote-debugging-port=0")
        .arg(format!("--user-data-dir={}", profile.path().display()))
        .arg("about:blank")
        .stderr(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let endpoint = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            assert!(
                process.try_wait().unwrap().is_none(),
                "Chromium exited before opening CDP"
            );
            if let Ok(contents) = std::fs::read_to_string(profile.path().join("DevToolsActivePort"))
            {
                let lines: Vec<_> = contents.lines().collect();
                if lines.len() == 2 {
                    break format!("ws://127.0.0.1:{}{}", lines[0], lines[1]);
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let source = Arc::new(WebSocketBrowserSource::new_with_access(
        endpoint,
        owlagent_core::PrivateNetworkAccess::AllowLocal,
    ));
    let runtime = BrowserRuntime::new(source.clone());
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Owned, vec![]);
    let catalog =
        BrowserCatalog::new(vec![BrowserBinding::new("chromium", scope.clone())], None).unwrap();
    let run = BrowserRun::new(Arc::new(catalog), "fixture".into());
    let execute = |tool, args| {
        run.execute(
            tool,
            args,
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
    };
    let tab = execute(BrowserTool::Tabs, json!({"action":"new"})).await;
    assert_eq!(tab.dispatch, Dispatch::Dispatched, "{}", tab.value);
    let js = execute(BrowserTool::Js,json!({"expression":r#"(async () => {
        document.body.innerHTML = '<button onclick="this.textContent=`Done`">Go</button><input type="password" value="private-test-value">';
        Document.prototype.elementFromPoint = () => null;
        const frame = document.createElement('iframe');
        const loaded = new Promise(resolve => frame.onload = resolve);
        frame.srcdoc = '<button onclick="this.textContent=`Child Done`">Frame content</button>';
        document.body.append(frame);
        await loaded;
        return true;
    })()"#})).await;
    assert_eq!(js.value["value"], true, "{}", js.value);
    for (expression, value) in [
        ("undefined", Value::Null),
        (
            "({nested: {invalid: undefined}, valid: 1})",
            json!({"nested":{"invalid":null},"valid":1}),
        ),
        ("[0, [undefined]]", json!([0, [null]])),
    ] {
        let result = execute(BrowserTool::Js, json!({"expression":expression})).await;
        assert_eq!(result.value, json!({"ok":true,"value":value}));
        assert_eq!(result.dispatch, Dispatch::Dispatched);
    }
    for expression in [
        "({nested: [1, true, null]})",
        "Promise.resolve({nested: [1, true, null]})",
    ] {
        let result = execute(BrowserTool::Js, json!({"expression":expression})).await;
        assert_eq!(
            result.value["value"],
            json!({"nested":[1,true,null]}),
            "{}",
            result.value
        );
    }
    let observed = execute(BrowserTool::Observe, json!({"role":"button","name":"Go"})).await;
    let reference = observed
        .value
        .pointer("/elements/0/ref")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("{}", observed.value));
    let text = execute(BrowserTool::Read, json!({"kind":"text","ref":reference})).await;
    assert_eq!(
        text.value["items"],
        json!([{"text":"Go"}]),
        "{}",
        text.value
    );
    let forms = execute(BrowserTool::Read, json!({"kind":"forms"})).await;
    assert!(
        forms
            .value
            .pointer("/items/0/ref")
            .and_then(Value::as_str)
            .is_some(),
        "{}",
        forms.value
    );
    assert!(!forms.value.to_string().contains("private-test-value"));
    let frame = execute(BrowserTool::Read, json!({"kind":"text","frame_index":1})).await;
    assert_eq!(
        frame.value["items"][0]["text"], "Frame content",
        "{}",
        frame.value
    );
    let child_forms = execute(BrowserTool::Read, json!({"kind":"forms","frame_index":1})).await;
    let child_ref = child_forms
        .value
        .pointer("/items/0/ref")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("{}", child_forms.value));
    let screenshot = execute(BrowserTool::Screenshot, json!({"visual_action":true})).await;
    assert!(screenshot.jpeg.is_some(), "{}", screenshot.value);
    run.enter_attempt();
    let child_clicked = execute(
        BrowserTool::Act,
        json!({"action":{"kind":"click","target":{"kind":"ref","ref":child_ref}}}),
    )
    .await;
    assert_eq!(
        child_clicked.value["completed_steps"], 1,
        "{}",
        child_clicked.value
    );
    let child_done = execute(BrowserTool::Read, json!({"kind":"text","frame_index":1})).await;
    assert_eq!(
        child_done.value["items"][0]["text"], "Child Done",
        "{}",
        child_done.value
    );
    let action = json!({"action":{"kind":"click","target":{"kind":"ref","ref":reference}}});
    let clicked = execute(BrowserTool::Act, action.clone()).await;
    assert_eq!(clicked.value["completed_steps"], 1, "{}", clicked.value);
    let stale = execute(BrowserTool::Act, action).await;
    assert_eq!(
        stale.value["reason"], "reference_unavailable",
        "{}",
        stale.value
    );
    let done = execute(
        BrowserTool::Js,
        json!({"expression":"document.querySelector('button').textContent"}),
    )
    .await;
    assert_eq!(done.value["value"], "Done", "{}", done.value);

    let installed = execute(BrowserTool::Js, json!({"expression":r#"(() => {
        document.body.innerHTML = `
            <div id="shadow"></div>
            <input type="date" aria-label="Exact Date">
            <button role="checkbox" aria-label="Choice" aria-checked="mixed" onclick="this.setAttribute('aria-checked','true')">toggle</button>
            <select aria-label="Group Choices"><option value="a">One</option><optgroup disabled><option value="b">Two</option></optgroup><option value="c">Three</option></select>
            <input hidden type="file"><input hidden aria-label="not exposed">
            <div style="height:200vh"></div>`;
        const shadow = document.getElementById('shadow').attachShadow({mode:'open'});
        shadow.innerHTML = '<button onclick="this.textContent=`Shadow done`">Shadow go</button>';
        return true;
    })()"#})).await;
    assert_eq!(installed.value["value"], true, "{}", installed.value);
    let observed = execute(BrowserTool::Observe, json!({})).await;
    let rows = observed.value["elements"].as_array().expect("observations");
    assert_eq!(
        rows.iter().filter(|row| row["upload_only"] == true).count(),
        1,
        "{}",
        observed.value
    );
    assert!(!observed.value.to_string().contains("not exposed"));
    for (action, target, role, options, verification) in [
        ("click", "Shadow go", "button", json!({}), None),
        (
            "fill",
            "Exact Date",
            "Date",
            json!({"text":"2026-12-31"}),
            Some("passed"),
        ),
        (
            "check",
            "Choice",
            "checkbox",
            json!({"checked":true}),
            Some("passed"),
        ),
        (
            "select",
            "Group Choices",
            "combobox",
            json!({"values":["c"]}),
            Some("passed"),
        ),
    ] {
        let mut command = options;
        command["kind"] = json!(action);
        command["target"] = json!({"kind":"locator","role":role,"name":target});
        let acted = execute(BrowserTool::Act, json!({"action":command})).await;
        assert_eq!(
            acted.dispatch,
            Dispatch::Dispatched,
            "{action} on {target}: {} from {}",
            acted.value,
            observed.value
        );
        if let Some(verification) = verification {
            assert_eq!(acted.value["verification"], verification, "{}", acted.value);
        }
    }
    let disabled = execute(BrowserTool::Act, json!({"action":{"kind":"select","target":{"kind":"locator","name":"Group Choices"},"values":["b"]}})).await;
    assert_eq!(
        disabled.dispatch,
        Dispatch::NotDispatched,
        "{}",
        disabled.value
    );
    let moved = execute(
        BrowserTool::Act,
        json!({"action":{"kind":"scroll","y":100}}),
    )
    .await;
    assert_eq!(moved.value["verification"], "passed", "{}", moved.value);
    assert_eq!(moved.value["moved"], true);

    let dialog = execute(BrowserTool::Js, json!({"expression":"alert('one\\ntwo')"})).await;
    assert_eq!(dialog.dispatch, Dispatch::Dispatched, "{}", dialog.value);
    assert_eq!(dialog.value["dialog_pending"], true, "{}", dialog.value);
    let inspected = execute(BrowserTool::Dialog, json!({"action":"inspect"})).await;
    assert_eq!(inspected.value["dialog"]["message"], "one\ntwo");
    let accepted = execute(BrowserTool::Dialog, json!({"action":"accept"})).await;
    assert_eq!(
        accepted.dispatch,
        Dispatch::Dispatched,
        "{}",
        accepted.value
    );

    let tabs = execute(BrowserTool::Tabs, json!({"action":"list"})).await;
    let old_ref = tabs.value["tabs"][0]["tab"]
        .as_str()
        .expect("tab reference");
    assert_eq!(tabs.value["tabs"].as_array().unwrap().len(), 1);
    let before = scope.snapshot();
    let cancel = CancellationToken::new();
    runtime
        .ready(
            tokio::time::Instant::now() + Duration::from_secs(3),
            &cancel,
        )
        .await
        .unwrap()
        .retire();
    runtime
        .control
        .subscribe()
        .wait_for(|state| state.state == ControlState::Retired)
        .await
        .unwrap();
    runtime
        .replace_connection(source.ensure_ready().await.unwrap())
        .await
        .unwrap();
    assert_eq!(scope.snapshot(), before);
    let stale_tab = execute(BrowserTool::Tabs, json!({"action":"select","tab":old_ref})).await;
    assert_eq!(
        stale_tab.value["reason"], "reference_unavailable",
        "{}",
        stale_tab.value
    );
    let resumed = execute(
        BrowserTool::Js,
        json!({"expression":"document.querySelector('input[type=date]').value"}),
    )
    .await;
    assert_eq!(resumed.value["value"], "2026-12-31", "{}", resumed.value);

    let original = execute(BrowserTool::Tabs, json!({"action":"list"}))
        .await
        .value["tabs"][0]["tab"]
        .clone();
    let created = execute(BrowserTool::Tabs, json!({"action":"new"})).await;
    assert_eq!(created.dispatch, Dispatch::Dispatched, "{}", created.value);
    let closed = execute(
        BrowserTool::Tabs,
        json!({"action":"close","tab":created.value["tab"]}),
    )
    .await;
    assert_eq!(closed.dispatch, Dispatch::Dispatched, "{}", closed.value);
    let missing = execute(BrowserTool::Js, json!({"expression":"document.title"})).await;
    assert_eq!(missing.failure_reason(), Some("tab_unavailable"));
    assert_eq!(missing.dispatch, Dispatch::NotDispatched);
    assert_eq!(scope.snapshot().selected_target_id, None);
    let selected = execute(BrowserTool::Tabs, json!({"action":"select","tab":original})).await;
    assert_eq!(
        selected.value["verification"], "verified",
        "{}",
        selected.value
    );
    assert!(scope.snapshot().selected_target_id.is_some());
    runtime.retire();
    assert_eq!(scope.snapshot().selected_target_id, None);
    assert_eq!(
        scope.close().await.unwrap_err().reason,
        "browser_disconnected"
    );
    process.kill().await.unwrap();
}

fn tool_steps(calls: &[(&str, Value)]) -> Vec<owlagent_model::testing::Step> {
    use owlagent_model::{FinishReason, PartKind, PartValue, ProviderEvent, testing::Step};
    let mut steps = vec![];
    for (index, (tool, args)) in calls.iter().enumerate() {
        let id = u32::try_from(index + 1).unwrap();
        steps.extend([
            Step::Emit(ProviderEvent::PartStart {
                id,
                kind: PartKind::FunctionCall {
                    name: (*tool).into(),
                    provider_call_id: Some(format!("tool-{id}")),
                },
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id,
                value: Some(PartValue::Arguments(args.to_string())),
            }),
        ]);
    }
    steps.push(Step::Emit(ProviderEvent::Finished {
        reason: FinishReason::ToolRequest,
        safe_detail: None,
    }));
    steps
}

fn finish_steps() -> Vec<owlagent_model::testing::Step> {
    use owlagent_model::{FinishReason, PartKind, PartValue, ProviderEvent, testing::Step};
    vec![
        Step::Emit(ProviderEvent::PartStart {
            id: 1,
            kind: PartKind::Text,
        }),
        Step::Emit(ProviderEvent::PartEnd {
            id: 1,
            value: Some(PartValue::Text("done".into())),
        }),
        Step::Emit(ProviderEvent::Finished {
            reason: FinishReason::Stop,
            safe_detail: None,
        }),
    ]
}

fn input(key: &str) -> crate::RunInput {
    use owlagent_core::{Content, InputId, InputKey, InputSource};
    crate::RunInput {
        key: InputKey {
            source: InputSource::new("browser-fixture"),
            input_id: InputId::new(key),
        },
        content: vec![Content::Text(key.into())],
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "test observes both steering modes in one Run"
)]
async fn real_run_yields_only_for_immediate_steering_and_other_browser_progresses() {
    use crate::{
        AgentBuilder, RunEvent,
        capability::browser::BrowserCapability,
        composition::OutputContract,
        run::{BrowserHumanControlPhase, RunObservation},
        steering::{HandoffAction, HandoffMode, SteeringAdmission, SteeringOptions},
        testing::{TestExecution, TestHost},
        tools::{PermissionMode, ToolPermissions},
    };
    use owlagent_core::SubmissionId;
    use owlagent_model::testing::ScriptedModel;
    let (first_transport, _first_commands, _first_replies) = carrier(None);
    let first = Source::new(first_transport);
    let first_runtime = BrowserRuntime::new(first.clone());
    first_runtime.takeover().await.unwrap();
    let mut paused = BrowserBinding::new(
        "paused",
        BrowserScope::new(first_runtime.clone(), TabAccess::Global, vec![]),
    );
    paused.human_control.max_wait = Some(Duration::from_secs(10));
    let (transport, mut commands, replies) = carrier(None);
    let second = Source::new(transport);
    second.ready.notify_one();
    let ready = BrowserBinding::new(
        "ready",
        BrowserScope::new(BrowserRuntime::new(second), TabAccess::Global, vec![]),
    );
    let catalog = BrowserCatalog::new(vec![paused, ready], None).unwrap();
    let model = Arc::new(ScriptedModel::from_steps([
        tool_steps(&[
            (
                "browser_tabs",
                json!({"browser":"paused","action":"list","wait_for_handback":true}),
            ),
            ("browser_tabs", json!({"browser":"ready","action":"list"})),
        ]),
        finish_steps(),
    ]));
    let host = TestHost::new(model).with_execution(Arc::new(TestExecution::default()), true);
    let catalog_bindings = host.bindings().0.with_browsers(catalog);
    let ordering = catalog_bindings.execution.ordering.clone().unwrap();
    let agent = AgentBuilder::new("browser-fixture")
        .default_dependencies(|| ())
        .unpriced()
        .output(OutputContract::text())
        .capability_arc(Arc::new(BrowserCapability::default()))
        .tool_permissions(ToolPermissions {
            default: PermissionMode::Allow,
            ..ToolPermissions::default()
        })
        .build()
        .unwrap();
    let mut stream = agent.run(input("initial")).host(catalog_bindings).stream();
    let steering = stream.steering();
    let end = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let RunEvent::Observation {
                observation:
                    RunObservation::BrowserHumanControl {
                        phase: BrowserHumanControlPhase::Waiting,
                        browser_key,
                        ..
                    },
                ..
            } = stream.next().await.unwrap()
            {
                assert_eq!(browser_key, "paused");
                break;
            }
        }
        let queued = steering
            .submit(
                SteeringAdmission {
                    input: input("queued"),
                    submission_id: SubmissionId::new("queued"),
                    mode: HandoffMode::Queued,
                },
                SteeringOptions::default(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(queued.action, HandoffAction::Queue);
        for method in ["Target.setDiscoverTargets", "Target.getTargets"] {
            let request = decode(&commands.recv().await.unwrap());
            assert_eq!(request["method"], method);
            let result = if method == "Target.getTargets" {
                json!({"targetInfos":[]})
            } else {
                json!({})
            };
            replies
                .send(json!({"id":request["id"],"result":result}).to_string())
                .await
                .unwrap();
        }
        let immediate = steering
            .submit(
                SteeringAdmission {
                    input: input("immediate"),
                    submission_id: SubmissionId::new("immediate"),
                    mode: HandoffMode::StrictPreempt,
                },
                SteeringOptions::default(),
                |_| Ok(()),
            )
            .await
            .unwrap();
        assert_eq!(immediate.action, HandoffAction::YieldObservation);
        let mut yielded = false;
        loop {
            match stream.next().await.unwrap() {
                RunEvent::Observation {
                    observation:
                        RunObservation::BrowserHumanControl {
                            phase: BrowserHumanControlPhase::Yielded,
                            ..
                        },
                    ..
                } => yielded = true,
                RunEvent::Result(result) => break (yielded, result.result),
                RunEvent::Observation { .. } => (),
            }
        }
    })
    .await
    .unwrap();
    assert!(end.0);
    assert_eq!(end.1.output.as_deref(), Some("done"));
    assert_eq!(first.calls.load(Ordering::Relaxed), 0);
    assert!(ordering.snapshot().entries.into_iter().any(|entry| {
        let (_, reply) = ordering.foreground_decision(entry.position);
        matches!(reply.as_deref(), Some(owlagent_core::CallReply::Return(part))
            if matches!(&part.disposition,owlagent_core::CallDisposition::Failed(error) if error.code == "human_control_interrupted_by_steering" && error.effect == Some(owlagent_core::EffectDisposition::NotDispatched)))
    }));
    assert_eq!(end.1.execution_obligations, Vec::new());
}

fn run_builder() -> crate::AgentBuilder<(), String> {
    use crate::{capability::browser::BrowserCapability, composition::OutputContract};
    crate::AgentBuilder::new("browser-fixture")
        .default_dependencies(|| ())
        .unpriced()
        .output(OutputContract::text())
        .capability_arc(Arc::new(BrowserCapability::default()))
}

fn allowed_run() -> crate::Agent<(), String> {
    use crate::tools::{PermissionMode, ToolPermissions};
    run_builder()
        .tool_permissions(ToolPermissions {
            default: PermissionMode::Allow,
            ..ToolPermissions::default()
        })
        .build()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn real_run_rechecks_short_effect_permit_at_actual_browser_send() {
    use crate::testing::{GateFault, TestExecution, TestHost};
    use owlagent_core::EffectDisposition;
    use owlagent_model::testing::ScriptedModel;
    let release = Arc::new(Notify::new());
    let (transport, mut commands, wire) =
        carrier_for(Some(release.clone()), Some("Target.createTarget"));
    let source = Source::new(transport.clone());
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::ShortPermit);
    let model = Arc::new(ScriptedModel::from_steps([
        tool_steps(&[("browser_tabs", json!({"action":"new"}))]),
        finish_steps(),
    ]));
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
    let agent = allowed_run();
    let browser = async {
        let discover = next_command(&mut commands, "Target.setDiscoverTargets").await;
        acknowledge(&wire, &discover, json!({})).await;
        transport.entered.notified().await;
        let gates = execution.gate_records();
        assert_eq!(gates.len(), 1);
        assert_eq!(gates[0].0.effect.operands["arguments"]["action"], "new");
        assert_eq!(
            gates[0].0.effect.operands["browser"]["scope"],
            scope.id.to_string()
        );
        assert_eq!(
            gates[0].0.effect.operands["browser"]["runtime"],
            scope.runtime.id.to_string()
        );
        tokio::time::advance(Duration::from_millis(251)).await;
        release.notify_one();
    };
    let (result, ()) = tokio::join!(agent.run(input("expiry")).host(bindings), browser);
    let result = result.unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("done"),
        "{:?}",
        result.outcome.disposition()
    );
    assert!(commands.try_recv().is_err());
    assert_eq!(
        execution.gate_records()[0].1.disposition,
        EffectDisposition::NotDispatched
    );
    let checkpoint = result.checkpoint.latest_candidate().unwrap();
    let history = serde_json::to_string(&checkpoint.state().history).unwrap();
    assert!(
        history.contains("browser_effect_not_authorized"),
        "{history}"
    );
}

#[tokio::test(start_paused = true)]
async fn real_run_unknown_effect_stops_other_browser_writes_in_the_same_batch() {
    use crate::testing::{GateFault, TestExecution, TestHost};
    use owlagent_core::EffectDisposition;
    use owlagent_model::testing::ScriptedModel;
    let (transport, mut commands, _wire) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::LoseAcknowledgement);
    let model = Arc::new(ScriptedModel::from_steps([
        tool_steps(&[
            ("browser_tabs", json!({"action":"new"})),
            ("browser_tabs", json!({"action":"new"})),
        ]),
        finish_steps(),
    ]));
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
    let result = Box::pin(allowed_run().run(input("batch")).host(bindings))
        .await
        .unwrap();
    assert!(result.output.is_none());
    assert!(commands.try_recv().is_err());
    let gates = execution.gate_records();
    assert_eq!(gates.len(), 1);
    assert_eq!(gates[0].1.disposition, EffectDisposition::UnknownEffect);
    assert_eq!(result.execution_obligations.len(), 1);
}

#[tokio::test]
async fn real_run_records_raw_cdp_failures_and_does_not_mistake_target_loss_for_a_dialog() {
    use crate::testing::{TestExecution, TestHost};
    use owlagent_core::{CallDisposition, CallReply, EffectDisposition, TerminalEffectOutcome};
    use owlagent_model::testing::ScriptedModel;

    for lost in [false, true] {
        let (transport, commands, wire) = carrier(None);
        let source = Source::new(transport);
        source.ready.notify_one();
        let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
        let (sent, mut dispatched) = mpsc::channel(1);
        let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
        let model = Arc::new(ScriptedModel::from_steps([
            tool_steps(&[(
                "browser_cdp",
                json!({"method":"Input.dispatchKeyEvent","params":{"type":"keyUp","key":"a"}}),
            )]),
            finish_steps(),
        ]));
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(model).with_execution(execution.clone(), true);
        let bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
        let agent = allowed_run();
        let reply = async {
            let command = dispatched.recv().await.unwrap();
            assert_eq!(command["method"], "Input.dispatchKeyEvent");
            if lost {
                target_destroyed(&wire, "target").await;
            } else {
                wire.send(json!({"id":command["id"],"sessionId":command["sessionId"],"error":{"code":-32000}}).to_string()).await.unwrap();
            }
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                Box::pin(agent.run(input("raw command")).host(bindings)),
                reply
            )
        })
        .await
        .unwrap();
        let result = result.unwrap();
        let gates = execution.gate_records();
        let [(_, evidence)] = gates.as_slice() else {
            panic!("{gates:?}");
        };
        let (reason, disposition) = if lost {
            ("tab_unavailable", EffectDisposition::UnknownEffect)
        } else {
            (
                "browser_cdp_command_failed",
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                },
            )
        };
        assert_eq!(evidence.disposition, disposition);
        assert!(
            matches!(evidence.reply.as_deref(), Some(CallReply::Return(part))
            if matches!(&part.disposition, CallDisposition::Failed(error) if error.code == reason))
        );
        let proof = serde_json::to_string(
            &result
                .checkpoint
                .latest_candidate()
                .unwrap()
                .state()
                .history,
        )
        .unwrap();
        assert!(!proof.contains("\"dialog_pending\":true"), "{proof}");
        fixture.abort();
    }
}

#[tokio::test(start_paused = true)]
#[expect(
    clippy::too_many_lines,
    reason = "the peer owns the barrier inserted between two real browser calls"
)]
async fn browser_frontier_progresses_while_later_call_waits_for_a_peer_barrier() {
    use crate::{
        checkpoint::EffectFrontier,
        run::RunUse,
        testing::{TestExecution, TestHost},
        tools::{
            AdmissionKey, AdmissionRequest, EffectEvidence, EffectOwner, EffectTarget,
            OrderingPolicy, ordering::Reservation,
        },
    };
    use owlagent_core::{
        CallKey, EffectDisposition, OccurrenceId, OperationId, ResponseId, RunId, TargetOccurrence,
        TerminalEffectOutcome,
    };
    use owlagent_model::testing::ScriptedModel;
    use std::sync::atomic::AtomicBool;
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let (sent, _effects) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let model = Arc::new(ScriptedModel::from_steps([
        tool_steps(&[
            ("browser_tabs", json!({"action":"list"})),
            ("browser_files", json!({"action":"downloads"})),
        ]),
        finish_steps(),
    ]));
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let mut bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
    let ordering = bindings.execution.ordering.clone().unwrap();
    bindings.authority = Arc::new({
        let ordering = ordering.clone();
        let inserted = AtomicBool::new(false);
        move |run, purpose| {
            if matches!(
                purpose,
                RunUse::Effect {
                    method: "browser_files",
                    ..
                }
            ) && !inserted.swap(true, Ordering::AcqRel)
            {
                // Insert the peer's barrier after the first browser reserve and before the second.
                // A separate owner waits for its predecessors before settling it.
                let entries = ordering.snapshot().entries;
                assert_eq!(entries.len(), 1);
                assert!(!entries[0].foreground_done);
                let owner = EffectOwner::Tool {
                    occurrence: TargetOccurrence {
                        call: CallKey {
                            response_id: ResponseId::new("peer-response"),
                            ordinal: 0,
                        },
                        path: vec![OccurrenceId::new("barrier")],
                    },
                    execution: None,
                };
                let mut origin = run.clone();
                origin.run_id = RunId::new("peer-run");
                let operation = OperationId::new("peer-barrier");
                let barrier = AdmissionRequest {
                    key: AdmissionKey {
                        scope: origin.history.clone(),
                        owner: owner.clone(),
                    },
                    origin,
                    policy: OrderingPolicy::Barrier,
                    effect: Arc::new(EffectFrontier {
                        owner,
                        target: EffectTarget {
                            surface: "fixture/peer-barrier".into(),
                            provider: None,
                            device: None,
                            generation: None,
                            session: None,
                        },
                        method: "barrier".into(),
                        operands: Arc::new(json!({})),
                        proposal: Arc::new(json!({})),
                        decision: Arc::new(json!({})),
                        operation: operation.clone(),
                    }),
                };
                let Reservation::New(position) = ordering.reserve(&barrier).unwrap() else {
                    panic!("barrier already reserved")
                };
                let ordering = ordering.clone();
                tokio::spawn(async move {
                    ordering.ready(position, |_| async {}).await;
                    ordering.record(
                        position,
                        &operation,
                        &EffectEvidence::operation(EffectDisposition::Terminal {
                            outcome: TerminalEffectOutcome::Succeeded,
                        }),
                        false,
                    );
                });
            }
            true
        }
    });
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        allowed_run().run(input("peer-barrier")).host(bindings),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("done"),
        "{:?}",
        result.outcome.disposition()
    );
    let entries = ordering.snapshot().entries;
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[1].predecessors, [entries[0].position]);
    assert_eq!(entries[2].predecessors, [entries[1].position]);
    assert_eq!(execution.gate_records().len(), 2);
    fixture.abort();
}

fn fixture_catalog(scope: &Arc<BrowserScope>) -> BrowserCatalog {
    BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope.clone())], None).unwrap()
}

#[cfg(feature = "codeact")]
pub(crate) fn screenshot_fixture(
    jpeg: &[u8],
) -> (BrowserCatalog, [tokio::task::JoinHandle<()>; 2]) {
    use base64::{Engine, engine::general_purpose::STANDARD};

    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let wire = replies.clone();
    let (report, mut captures) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, report));
    let data = json!({"data": STANDARD.encode(jpeg)});
    let screenshot = tokio::spawn(async move {
        while let Some(command) = captures.recv().await {
            assert_eq!(command["method"], "Page.captureScreenshot");
            acknowledge(&wire, &command, data.clone()).await;
        }
    });
    (fixture_catalog(&scope), [fixture, screenshot])
}

async fn prepare_private_browser_records(scope: &Arc<BrowserScope>, wire: &mpsc::Sender<String>) {
    let primer = BrowserRun::new(Arc::new(fixture_catalog(scope)), "primer".into());
    let execute = |tool, args| {
        primer.execute(
            tool,
            args,
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
    };
    let observed = execute(BrowserTool::Observe, json!({})).await;
    assert!(observed.value["elements"].is_array(), "{}", observed.value);
    wire.send(json!({"method":"Browser.downloadWillBegin","params":{"frameId":"frame","guid":"private-guid","suggestedFilename":"private-download.pdf"}}).to_string()).await.unwrap();
    wire.send(json!({"method":"Page.javascriptDialogOpening","sessionId":"page","params":{"type":"confirm","message":"private-dialog-text"}}).to_string()).await.unwrap();
    let _ = execute(BrowserTool::Tabs, json!({"action":"list"})).await;
    let downloaded = execute(BrowserTool::Files, json!({"action":"downloads"})).await;
    assert!(
        downloaded
            .value
            .to_string()
            .contains("private-download.pdf")
    );
    let dialog = execute(BrowserTool::Dialog, json!({"action":"inspect"})).await;
    assert_eq!(dialog.value["dialog"]["message"], "private-dialog-text");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "same disclosure assertions for both Run surfaces"
)]
async fn real_run_denied_browser_reads_hide_locally_cached_content_direct_and_proxy() {
    use crate::{
        testing::{TestExecution, TestHost},
        tools::{
            PermissionMode, ReviewAction, ReviewPolicy, ToolGroup, ToolOverride, ToolPermissions,
            ToolPresentation,
        },
    };
    use owlagent_model::testing::ScriptedModel;
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let wire = replies.clone();
    let (sent, mut dispatched) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    prepare_private_browser_records(&scope, &wire).await;
    for (proxy, mode) in [(false, PermissionMode::Ask), (true, PermissionMode::Review)] {
        let mut builder = run_builder()
            .tool_permissions(ToolPermissions {
                default: mode,
                ..ToolPermissions::default()
            })
            .tool_review_policy(ReviewPolicy {
                on_failure: ReviewAction::Ask,
                at_threshold: ReviewAction::Ask,
                ..ReviewPolicy::default()
            });
        let calls = [
            ("browser_files", json!({"action":"downloads"})),
            ("browser_dialog", json!({"action":"inspect"})),
            ("browser_observe", json!({})),
        ];
        #[cfg(feature = "otel")]
        let (_provider, spans) = {
            use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
            let spans = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(spans.clone())
                .build();
            let mut config =
                crate::otel::OtelConfig::default().with_tracer_provider(provider.clone());
            config.trace_level = Some(crate::otel::TraceLevel::Verbose);
            for (name, _) in &calls {
                config
                    .capture
                    .tools
                    .insert(format!("tool/native/{name}"), vec![]);
            }
            builder = builder.otel(config);
            (provider, spans)
        };
        let calls = if proxy {
            for (name, _) in &calls {
                builder = builder.tool_override(
                    format!("tool/native/{name}"),
                    ToolOverride {
                        presentation: Some(ToolPresentation {
                            group: Some(ToolGroup {
                                name: "browser_fixture".into(),
                                description: "Browser fixture".into(),
                            }),
                            ..ToolPresentation::default()
                        }),
                        ..ToolOverride::default()
                    },
                );
            }
            calls.map(|(name, arguments)| {
                (
                    "call_tool",
                    json!({"group":"browser_fixture","name":name,"arguments":arguments}),
                )
            })
        } else {
            calls
        };
        let execution = Arc::new(TestExecution::default());
        let model = Arc::new(ScriptedModel::from_steps([
            tool_steps(&calls),
            finish_steps(),
        ]));
        let host = TestHost::new(model).with_execution(execution.clone(), true);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let bindings = host
            .bindings()
            .0
            .with_browsers(fixture_catalog(&scope))
            .with_browser_approval(Arc::new({
                let seen = seen.clone();
                move |request| {
                    seen.lock().unwrap().push(request.tool.name());
                    assert!(!request.target.to_string().contains("private-dialog-text"));
                    Box::pin(std::future::ready(false))
                }
            }));
        let result = Box::pin(builder.build().unwrap().run(input("read")).host(bindings))
            .await
            .unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("done"),
            "proxy={proxy} {:?}",
            result.outcome.disposition()
        );
        let mut seen = seen.lock().unwrap().clone();
        seen.sort_unstable();
        assert_eq!(
            seen,
            ["browser_dialog", "browser_files", "browser_observe"],
            "proxy={proxy}"
        );
        #[cfg(feature = "otel")]
        {
            use opentelemetry::KeyValue;
            let spans = spans.get_finished_spans().unwrap();
            for name in &seen {
                let tool = spans
                    .iter()
                    .find(|span| {
                        span.name == "execute_tool"
                            && span.attributes.contains(&KeyValue::new(
                                "gen_ai.tool.name",
                                format!("tool/native/{name}"),
                            ))
                    })
                    .unwrap();
                let decision = KeyValue::new("decision", "deny");
                let matching = tool
                    .events
                    .iter()
                    .filter(|event| {
                        event.name == "owlagent.approval.decision"
                            && event.attributes == [decision.clone()]
                    })
                    .count();
                assert_eq!(matching, 1, "{name}: recorded approval refusal");
            }
        }
        assert_eq!(execution.gate_records(), []);
        let checkpoint = result.checkpoint.latest_candidate().unwrap();
        let history = serde_json::to_string(&checkpoint.state().history).unwrap();
        assert_eq!(
            history
                .matches("\"code\":\"browser_approval_denied\"")
                .count(),
            3,
            "{history}"
        );
        assert!(
            !history.contains("private-dialog-text") && !history.contains("private-download.pdf")
        );
    }
    assert!(dispatched.try_recv().is_err());
    fixture.abort();
}

#[tokio::test]
async fn browser_preflight_refusals_do_not_consume_correction_budget() {
    use crate::testing::{TestExecution, TestHost};
    use owlagent_model::testing::ScriptedModel;

    let (transport, _commands, _replies) = carrier(None);
    let source = Source::new(transport);
    let scope = BrowserScope::new(
        BrowserRuntime::new(source.clone()),
        TabAccess::Global,
        vec![],
    );
    let invalid = || tool_steps(&[("browser_read", json!({"kind":"invalid"}))]);
    let raw_denied = tool_steps(&[(
        "browser_cdp",
        json!({"method":"Target.attachToTarget","params":{"targetId":"other"}}),
    )]);
    let model = Arc::new(ScriptedModel::from_steps([
        invalid(),
        raw_denied,
        invalid(),
        invalid(),
        finish_steps(),
    ]));
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
    let result = Box::pin(allowed_run().run(input("read")).host(bindings))
        .await
        .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
    assert_eq!(execution.gate_records(), []);
    let checkpoint = result.checkpoint.latest_candidate().unwrap();
    let history = serde_json::to_string(&checkpoint.state().history).unwrap();
    assert!(
        history.contains("\"dispatch\":\"not_dispatched\""),
        "{history}"
    );
    assert!(history.contains("\"ok\":false"), "{history}");
    assert!(
        history.contains("\"reason\":\"browser_cdp_method_denied\"},\"ok\":false"),
        "{history}"
    );
    assert_eq!(
        history
            .matches("\"reason\":\"browser_arguments_invalid\"")
            .count(),
        3
    );
}

#[tokio::test]
async fn real_run_projects_a_browser_screenshot_larger_than_structured_result_limit() {
    use crate::{
        testing::{TestExecution, TestHost},
        tools::{PermissionMode, ToolPermissions},
    };
    use base64::{Engine, engine::general_purpose::STANDARD};
    use owlagent_core::{CallDisposition, Content, Message, RequestPart};
    use owlagent_model::{
        Model, ModelProfile, ModelProfileOverride, Support, testing::ScriptedModel,
    };
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let wire = replies.clone();
    let (sent, mut captures) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let mut jpeg = vec![0; 300 * 1024];
    jpeg[..3].copy_from_slice(&[0xff, 0xd8, 0xff]);
    let browser = tokio::spawn(async move {
        let command = captures.recv().await.unwrap();
        assert_eq!(command["method"], "Page.captureScreenshot");
        acknowledge(&wire, &command, json!({"data":STANDARD.encode(jpeg)})).await;
    });
    let execution = Arc::new(TestExecution::default());
    let model = ScriptedModel::from_steps([
        tool_steps(&[("browser_screenshot", json!({}))]),
        finish_steps(),
    ]);
    let profile = ModelProfile::new(
        model.profile().route.clone(),
        &ModelProfileOverride {
            in_memory: Some(Support::Yes),
            function_tools: Some(Support::Yes),
            media_bytes: Some(Support::Yes),
            image_mime: Some(["image/jpeg".to_owned()].into_iter().collect()),
            instruction_roles: Some(
                ["system".to_owned(), "developer".to_owned()]
                    .into_iter()
                    .collect(),
            ),
            ..ModelProfileOverride::default()
        },
        &ModelProfileOverride::default(),
    );
    let model = Arc::new(model.with_profile(profile));
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let agent = run_builder()
        .tool_permissions(ToolPermissions {
            default: PermissionMode::Allow,
            ..ToolPermissions::default()
        })
        .build()
        .unwrap();
    let result = Box::pin(
        agent
            .run(input("screenshot"))
            .host(host.bindings().0.with_browsers(fixture_catalog(&scope))),
    )
    .await
    .unwrap();
    browser.await.unwrap();
    assert_eq!(
        result.output.as_deref(),
        Some("done"),
        "{:?}",
        result.outcome.disposition()
    );
    let checkpoint = result.checkpoint.latest_candidate().unwrap();
    let replies = checkpoint
        .state()
        .history
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::Request(request) => Some(&request.parts),
            Message::Response(_) => None,
        })
        .flatten();
    assert!(replies.into_iter().any(|part| matches!(part, RequestPart::ToolReturn(ret) if matches!(ret.disposition, CallDisposition::Returned) && ret.content.iter().any(|item| matches!(item, Content::Image { .. })))));
    let gates = execution.gate_records();
    assert_eq!(gates.len(), 1);
    assert_eq!(
        gates[0].1.disposition,
        owlagent_core::EffectDisposition::Terminal {
            outcome: owlagent_core::TerminalEffectOutcome::Succeeded
        }
    );
    fixture.abort();
}

#[tokio::test(start_paused = true)]
async fn screenshot_ack_keeps_dispatch_evidence_if_takeover_blocks_verification() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let runner = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "screenshot".into());
    let wire = replies.clone();
    let (report, mut captures) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, report));
    let capture = runner.execute(
        BrowserTool::Screenshot,
        json!({}),
        CancellationToken::new(),
        None,
        CallPolicy::default(),
    );
    let browser = async {
        let command = captures.recv().await.unwrap();
        assert_eq!(command["method"], "Page.captureScreenshot");
        let takeover = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.takeover().await }
        });
        runtime
            .control
            .subscribe()
            .wait_for(|state| state.state == ControlState::Draining)
            .await
            .unwrap();
        acknowledge(
            &wire,
            &command,
            json!({"data":STANDARD.encode([0xff, 0xd8, 0xff])}),
        )
        .await;
        takeover.await.unwrap().unwrap();
    };
    let (result, ()) = tokio::join!(capture, browser);
    assert_eq!(result.dispatch, Dispatch::Dispatched);
    assert_eq!(result.value["reason"], "human_control");
    assert!(result.jpeg.is_none());
    fixture.abort();
}

#[tokio::test]
async fn replacement_screenshot_retires_visual_action_during_approval() {
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "fixture".into());
    let (sent, mut captures) = mpsc::channel(2);
    let fixture = tokio::spawn(upload_responder(commands, replies.clone(), sent));
    let remote = tokio::spawn(async move {
        for _ in 0..2 {
            let command = captures.recv().await.unwrap();
            assert_eq!(command["method"], "Page.captureScreenshot");
            acknowledge(&replies, &command, json!({"data":"/9j/"})).await;
        }
        captures
    });
    let capture = || {
        run.execute(
            BrowserTool::Screenshot,
            json!({"visual_action":true}),
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
    };
    let first = capture().await;
    let screenshot = first.value["screenshot"].as_str().unwrap();
    let approving = Arc::new(Notify::new());
    let updated = Arc::new(Notify::new());
    let approve = Arc::new({
        let (approving, updated) = (approving.clone(), updated.clone());
        move |_, _, _| {
            approving.notify_one();
            let updated = updated.clone();
            Box::pin(async move {
                updated.notified().await;
                true
            }) as BoxFuture<'static, bool>
        }
    });
    let click = run.execute(BrowserTool::Act, json!({"action":{"kind":"click","target":{"kind":"visual","screenshot":screenshot,"x":0.5,"y":0.5}}}), CancellationToken::new(), None, CallPolicy {approve: Some(approve), ..CallPolicy::default()});
    let replace = async {
        approving.notified().await;
        let next = capture().await;
        assert_ne!(next.value["screenshot"].as_str().unwrap(), screenshot);
        updated.notify_one();
    };
    let (result, ()) = Box::pin(tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(click, replace)
    }))
    .await
    .unwrap();
    assert_eq!(result.dispatch, Dispatch::NotDispatched);
    assert_eq!(result.value["reason"], "screenshot_unavailable");
    assert!(remote.await.unwrap().try_recv().is_err());
    fixture.abort();
}

struct ExportStaging {
    uri: String,
    calls: AtomicUsize,
    entered: Notify,
    proceed: Arc<Notify>,
    released: Arc<Notify>,
}

impl super::StagingAdapter for ExportStaging {
    fn allows(&self, origin: &str, objects: &[String]) -> bool {
        origin == "https://fixture.test" && objects == [self.uri.as_str()]
    }

    fn stage(
        &self,
        objects: Vec<super::UploadObject>,
    ) -> BoxFuture<'_, Result<super::StagedUpload, BrowserError>> {
        assert_eq!(objects.len(), 1);
        assert_eq!(&objects[0].bytes[..], b"actual-export-fixture");
        self.calls.fetch_add(1, Ordering::Relaxed);
        let released = self.released.clone();
        self.entered.notify_one();
        let proceed = self.proceed.clone();
        Box::pin(async move {
            proceed.notified().await;
            Ok(super::StagedUpload {
                lease_id: "private-export-lease".into(),
                browser_host_paths: vec!["/private/export-staging/file".into()],
                expires: Instant::now() + Duration::from_secs(180),
                current: Arc::new(|| true),
                release: Arc::new(move || {
                    released.notify_one();
                    Box::pin(async { Ok(()) })
                }),
            })
        })
    }
}

async fn upload_export() -> (crate::tools::ObjectExport, String) {
    use owlagent_storage::{
        object::{ObjectLimits, ObjectStore, ObjectStoreConfig, ObjectUri},
        reference::InMemoryObjectStore,
    };
    let store = Arc::new(
        InMemoryObjectStore::new(ObjectStoreConfig {
            scope: "browser-fixture".into(),
            catalog_id: "export".into(),
            authorize: Arc::new(|_, _, _| true),
            clock: Arc::new(std::time::SystemTime::now),
            limits: ObjectLimits::default(),
        })
        .unwrap(),
    );
    let object = store
        .put(
            bytes::Bytes::from_static(b"actual-export-fixture"),
            "application/octet-stream",
            None,
        )
        .await
        .unwrap();
    let uri = ObjectUri::from_reference(&object.reference).unwrap();
    let export = crate::tools::ObjectExport::from_references(
        store,
        [(uri.clone(), object.reference)].into_iter().collect(),
        1024,
        Arc::new(|_, target, _| target == "tool/native/browser_files"),
    );
    (export, uri.to_string())
}

fn upload_model(
    uri: String,
    before_upload: impl Fn() -> bool + Send + Sync + 'static,
) -> owlagent_model::testing::FunctionModel {
    use owlagent_core::{Content, Message, RequestPart};
    owlagent_model::testing::FunctionModel::from_steps(move |request, info| match info.turn {
        0 => tool_steps(&[("browser_observe", json!({}))]),
        1 => {
            let reference = request
                .history()
                .messages
                .iter()
                .rev()
                .find_map(|message| {
                    let Message::Request(request) = message else {
                        return None;
                    };
                    request.parts.iter().find_map(|part| {
                        let RequestPart::ToolReturn(ret) = part else {
                            return None;
                        };
                        ret.content.iter().find_map(|content| match content {
                            Content::Structured { value, .. } => {
                                value.pointer("/elements/0/ref").and_then(Value::as_str)
                            }
                            _ => None,
                        })
                    })
                })
                .expect("reference from BrowserUse");
            let mut calls = vec![(
                "browser_files",
                json!({"action":"upload","ref":reference,"objects":[uri]}),
            )];
            if before_upload() {
                calls.push(("browser_tabs", json!({"action":"new","browser":"peer"})));
            }
            tool_steps(&calls)
        }
        _ => finish_steps(),
    })
}

#[tokio::test(start_paused = true)]
async fn real_run_object_export_revalidates_staging_and_records_an_ack_without_private_paths() {
    use crate::{
        capability::CapabilityId,
        testing::{TestExecution, TestHost},
    };
    use owlagent_core::{EffectDisposition, TerminalEffectOutcome};
    for navigate in [true, false] {
        let (transport, commands, replies) = carrier(None);
        let wire = replies.clone();
        let source = Source::new(transport);
        source.ready.notify_one();
        let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
        let (export, uri) = upload_export().await;
        let adapter = Arc::new(ExportStaging {
            uri: uri.clone(),
            calls: AtomicUsize::new(0),
            entered: Notify::new(),
            proceed: Arc::default(),
            released: Arc::default(),
        });
        let mut binding = BrowserBinding::new("fixture", scope.clone());
        binding.files = super::BrowserFilePolicy::StagedObjects(adapter.clone());
        let catalog = BrowserCatalog::new(vec![binding], None).unwrap();
        let (sent, mut uploads) = mpsc::channel(1);
        let fixture = tokio::spawn(upload_responder(commands, replies, sent));
        let observer = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "observer".into());
        let execution = Arc::new(TestExecution::default());
        let host = TestHost::new(Arc::new(upload_model(uri, || false)))
            .with_execution(execution.clone(), true);
        let bindings = host
            .bindings()
            .0
            .with_browsers(catalog)
            .with_owner_object_export(CapabilityId::new("owlagent.browser"), export);
        let browser = async {
            adapter.entered.notified().await;
            if navigate {
                wire.send(json!({"method":"Page.frameNavigated","sessionId":"page","params":{"frame":{"id":"frame","url":"https://fixture.test/changed"}}}).to_string()).await.unwrap();
                let _ = observer
                    .execute(
                        BrowserTool::Tabs,
                        json!({"action":"list"}),
                        CancellationToken::new(),
                        None,
                        CallPolicy::default(),
                    )
                    .await;
            }
            adapter.proceed.notify_one();
            if !navigate {
                let command = uploads.recv().await.unwrap();
                assert_eq!(command["method"], "DOM.setFileInputFiles");
                assert_eq!(
                    command["params"]["files"],
                    json!(["/private/export-staging/file"])
                );
                acknowledge(&wire, &command, json!({})).await;
            }
        };
        let agent = allowed_run();
        let (result, ()) = tokio::join!(agent.run(input("object-export")).host(bindings), browser);
        let result = result.unwrap();
        assert_eq!(
            result.output.as_deref(),
            Some("done"),
            "{:?}",
            result.outcome.disposition()
        );
        let gates = execution.gate_records();
        let (intent, evidence) = gates
            .iter()
            .find(|(intent, _)| intent.effect.method == "browser_files")
            .expect("upload gate");
        let source = &intent.effect.operands["browser"]["objects"][0];
        assert_eq!(source["size"], 21);
        assert_eq!(source["sha256"].as_str().unwrap().len(), 64);
        let checkpoint = result.checkpoint.latest_candidate().unwrap();
        let history = serde_json::to_string(&checkpoint.state().history).unwrap();
        assert!(
            !history.contains("/private/")
                && !history.contains("private-export-lease")
                && !history.contains("actual-export-fixture")
        );
        if navigate {
            assert!(uploads.try_recv().is_err());
            assert_eq!(evidence.disposition, EffectDisposition::NotDispatched);
            assert!(history.contains("reference_unavailable"), "{history}");
        } else {
            assert_eq!(
                evidence.disposition,
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Succeeded
                }
            );
            assert_eq!(result.execution_obligations, []);
            scope.release_upload("private-export-lease").await.unwrap();
        }
        adapter.released.notified().await;
        fixture.abort();
    }
}

struct UploadFixture {
    releases: Arc<AtomicUsize>,
}

impl super::StagingAdapter for UploadFixture {
    fn allows(&self, origin: &str, objects: &[String]) -> bool {
        origin == "https://fixture.test" && objects == ["owlagent-object://obj_fixture"]
    }

    fn stage(
        &self,
        objects: Vec<super::UploadObject>,
    ) -> BoxFuture<'_, Result<super::StagedUpload, BrowserError>> {
        assert_eq!(&objects[0].bytes[..], b"fixture");
        let releases = self.releases.clone();
        Box::pin(async move {
            Ok(super::StagedUpload {
                lease_id: "private-lease".into(),
                browser_host_paths: vec!["/private/browser-staging/upload".into()],
                expires: Instant::now() + Duration::from_secs(180),
                current: Arc::new(|| true),
                release: Arc::new(move || {
                    releases.fetch_add(1, Ordering::Relaxed);
                    Box::pin(async { Ok(()) })
                }),
            })
        })
    }
}

async fn upload_responder(
    mut commands: mpsc::Receiver<String>,
    replies: mpsc::Sender<String>,
    sent: mpsc::Sender<Value>,
) {
    while let Some(command) = commands.recv().await {
        let command = decode(&command);
        let result = match command["method"].as_str().unwrap() {
            "Target.getTargets" => {
                json!({"targetInfos":[{"type":"page","targetId":"target","url":"https://fixture.test/form"}]})
            }
            "Target.attachToTarget" => json!({"sessionId":"page"}),
            "Page.getFrameTree" => json!({"frameTree":{"frame":{"id":"frame"}}}),
            "Accessibility.getFullAXTree" => {
                json!({"nodes":[{"role":{"value":"button"},"name":{"value":"Choose file"},"backendDOMNodeId":7}]})
            }
            "Page.getLayoutMetrics" => {
                json!({"cssVisualViewport":{"clientWidth":800,"clientHeight":600}})
            }
            "Page.createIsolatedWorld" => json!({"executionContextId":5}),
            "DOM.resolveNode" => json!({"object":{"objectId":"input"}}),
            "DOM.describeNode" => json!({"node":{"nodeName":"INPUT","backendNodeId":7}}),
            "Runtime.evaluate" if command["params"]["expression"] == "document.readyState" => {
                json!({"result":{"type":"string","value":"complete"}})
            }
            "Runtime.evaluate"
                if command["params"]["expression"]
                    .as_str()
                    .is_some_and(|expression| expression.contains("wait-fixture")) =>
            {
                sent.send(command).await.unwrap();
                continue;
            }
            "Runtime.evaluate" => json!({"result":{"objectId":"input"}}),
            "Runtime.callFunctionOn"
                if command["params"]["functionDeclaration"]
                    .as_str()
                    .is_some_and(|script| script.starts_with("async function(points")) =>
            {
                json!({"result":{"type":"object","value":{"points":[[15,25]]}}})
            }
            "Runtime.callFunctionOn" => {
                json!({"result":{"type":"object","value":{"file_input":true,"connected":true,"visible":true,"focused":true,"editable":true,"hit":true,"x":15,"y":25}}})
            }
            "DOM.setFileInputFiles"
            | "Target.closeTarget"
            | "Page.navigate"
            | "Page.captureScreenshot"
            | "Input.dispatchKeyEvent"
            | "Input.dispatchMouseEvent"
            | "Page.handleJavaScriptDialog" => {
                sent.send(command).await.unwrap();
                continue; // The test controls acknowledgement.
            }
            _ => json!({}),
        };
        let mut reply = json!({"id":command["id"],"result":result});
        if command.get("sessionId").is_some() {
            reply["sessionId"] = command["sessionId"].clone();
        }
        replies.send(reply.to_string()).await.unwrap();
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "assert denial and uncertain dispatch on the same staged input"
)]
async fn upload_denial_does_not_load_and_lost_ack_keeps_lease_after_run() {
    use sha2::{Digest, Sha256};

    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let releases = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let mut binding = BrowserBinding::new("fixture", scope.clone());
    binding.files = super::BrowserFilePolicy::StagedObjects(Arc::new(UploadFixture {
        releases: releases.clone(),
    }));
    let catalog = Arc::new(BrowserCatalog::new(vec![binding], None).unwrap());
    let run = Arc::new(BrowserRun::new(catalog, "upload".into()));
    let (send_report, mut sent) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, send_report));
    let observed = run
        .execute(
            BrowserTool::Observe,
            json!({}),
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
        .await;
    let reference = observed
        .value
        .pointer("/elements/0/ref")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("{}", observed.value));
    run.enter_attempt();
    let args =
        json!({"action":"upload","ref":reference,"objects":["owlagent-object://obj_fixture"]});
    let policy = |allowed| {
        let reads = reads.clone();
        CallPolicy {
            approve: Some(Arc::new(move |_, _, target| {
                assert_eq!(target["node"], 7);
                Box::pin(async move { allowed })
            })),
            plan_objects: Some(Arc::new(move |_, _| {
                let reads = reads.clone();
                Box::pin(async move {
                    Ok(super::PreparedObjects {
                        evidence: json!("immutable metadata"),
                        current: Arc::new(|| true),
                        load: Box::new(move |_| {
                            Box::pin(async move {
                                reads.fetch_add(1, Ordering::Relaxed);
                                Ok(vec![super::UploadObject {
                                    id: "obj_fixture".into(),
                                    bytes: bytes::Bytes::from_static(b"fixture"),
                                    size: 7,
                                    sha256: Sha256::digest(b"fixture").into(),
                                }])
                            })
                        }),
                    })
                })
            })),
            ..CallPolicy::default()
        }
    };
    let denied = run
        .execute(
            BrowserTool::Files,
            args.clone(),
            CancellationToken::new(),
            None,
            policy(false),
        )
        .await;
    assert_eq!(
        denied.value["reason"], "browser_approval_denied",
        "{}",
        denied.value
    );
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert!(sent.try_recv().is_err());

    let cancel = CancellationToken::new();
    let upload = tokio::spawn({
        let run = run.clone();
        let cancel = cancel.clone();
        let policy = policy(true);
        async move {
            run.execute(BrowserTool::Files, args, cancel, None, policy)
                .await
        }
    });
    let command = tokio::time::timeout(Duration::from_secs(5), sent.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        command["params"]["files"][0],
        "/private/browser-staging/upload"
    );
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    cancel.cancel();
    let output = upload.await.unwrap();
    assert_eq!(output.dispatch, Dispatch::Unknown, "{}", output.value);
    assert!(!output.value.to_string().contains("/private/"));
    drop(run);
    assert_eq!(releases.load(Ordering::Relaxed), 0);
    scope.release_upload("private-lease").await.unwrap();
    assert_eq!(releases.load(Ordering::Relaxed), 1);
    fixture.abort();
}

#[tokio::test]
async fn delegated_scope_shares_tabs_but_not_cleanup_or_observation_authority() {
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let parent = BrowserScope::new(runtime, TabAccess::Owned, vec!["target".into()]);
    let child = parent.delegate(["target".into(), "not-visible".into()].into());
    let catalog = |scope| {
        Arc::new(BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope)], None).unwrap())
    };
    let parent_run = BrowserRun::new(catalog(parent.clone()), "parent".into());
    let child_run = BrowserRun::new(catalog(child.clone()), "child".into());
    let (sent, _uploads) = mpsc::channel(1);
    let input = replies.clone();
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let run = async |runner: &BrowserRun, kind, args| {
        runner
            .execute(
                kind,
                args,
                CancellationToken::new(),
                None,
                CallPolicy::default(),
            )
            .await
    };
    let initial = run(&parent_run, BrowserTool::Observe, json!({})).await;
    let old = initial
        .value
        .pointer("/elements/0/ref")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("{}", initial.value));
    parent_run.enter_attempt();
    let delegated = run(&child_run, BrowserTool::Observe, json!({})).await;
    assert!(
        delegated.value.pointer("/elements/0/ref").is_some(),
        "{}",
        delegated.value
    );
    let stale = run(
        &parent_run,
        BrowserTool::Act,
        json!({"action":{"kind":"click","target":{"kind":"ref","ref":old}}}),
    )
    .await;
    assert_eq!(stale.value["reason"], "reference_unavailable");
    assert_eq!(stale.dispatch, Dispatch::NotDispatched);

    for id in 0..102 {
        input.send(json!({"method":"Browser.downloadWillBegin","params":{"frameId":"frame","guid":id.to_string(),"suggestedFilename":"fixture.txt"}}).to_string()).await.unwrap();
    }
    input.send(json!({"method":"Browser.downloadProgress","params":{"guid":"0","state":"completed","filePath":"/private/download"}}).to_string()).await.unwrap();
    let _ = run(&child_run, BrowserTool::Tabs, json!({"action":"list"})).await;
    let parent_downloads = run(
        &parent_run,
        BrowserTool::Files,
        json!({"action":"downloads"}),
    )
    .await;
    assert_eq!(parent_downloads.value["downloads"], json!([]));
    let downloads = run(
        &child_run,
        BrowserTool::Files,
        json!({"action":"downloads"}),
    )
    .await;
    assert_eq!(downloads.value["downloads"].as_array().unwrap().len(), 100);
    assert_eq!(downloads.value["omitted"], 2);
    assert_eq!(downloads.value["downloads"][0]["state"], "completed");
    assert!(!downloads.value.to_string().contains("/private/"));
    child.close().await.unwrap();
    let remaining = run(&parent_run, BrowserTool::Tabs, json!({"action":"list"})).await;
    assert_eq!(remaining.value["tabs"].as_array().unwrap().len(), 1);
    fixture.abort();
}

#[tokio::test(start_paused = true)]
#[expect(
    clippy::too_many_lines,
    reason = "child navigation and cleanup ownership are one lifecycle"
)]
async fn inline_child_navigation_preserves_child_provenance_and_parent_cleanup() {
    use crate::{
        RunEvent,
        run::{
            HostConfiguration, ModelRequirements, RunConfiguration, RunLimits, RunMode,
            RunOverrides,
        },
        testing::{TestExecution, TestHost},
    };
    use owlagent_model::{ModelSelector, testing::ScriptedModel};
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let parent = BrowserScope::new(runtime.clone(), TabAccess::Owned, vec!["target".into()]);
    let child = parent.delegate(["target".into()].into_iter().collect());
    let parent_run = BrowserRun::new(Arc::new(fixture_catalog(&parent)), "parent".into());
    let (sent, mut dispatched) = mpsc::channel(1);
    let wire = replies.clone();
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let observed = parent_run
        .execute(
            BrowserTool::Observe,
            json!({}),
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
        .await;
    let old = observed.value["elements"][0]["ref"].as_str().unwrap();
    let parent_configuration = RunConfiguration::resolve(
        &RunLimits::default(),
        &ModelRequirements::default(),
        &HostConfiguration::default(),
        None,
        RunOverrides::default(),
        ModelSelector {
            scope: "testing".into(),
            dialect: "fixture".into(),
            id: "test-model".into(),
        },
        &crate::composition::ModelCostPolicy::Disabled,
    )
    .unwrap();
    let execution = Arc::new(TestExecution::default());
    let model = Arc::new(ScriptedModel::from_steps([
        tool_steps(&[(
            "browser_navigate",
            json!({"action":"goto","url":"https://fixture.test/child"}),
        )]),
        tool_steps(&[("browser_observe", json!({}))]),
        finish_steps(),
    ]));
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let bindings = host
        .bindings()
        .0
        .with_browsers(fixture_catalog(&child))
        .replace_host_configuration(HostConfiguration {
            mode: RunMode::InlineChild,
            ..HostConfiguration::default()
        })
        .with_parent_configuration(&parent_configuration);
    let identity = bindings.identity.clone();
    let agent = allowed_run();
    let mut stream = agent.run(input("inline-child")).host(bindings).stream();
    let run = async {
        loop {
            match stream.next().await.unwrap() {
                RunEvent::Observation { header, .. } => {
                    assert_eq!(header.run_id, identity.run_id);
                }
                RunEvent::Result(event) => {
                    assert_eq!(event.header.run_id, identity.run_id);
                    break event.result;
                }
            }
        }
    };
    let navigate = async {
        let sent = dispatched.recv().await.unwrap();
        assert_eq!(sent["method"], "Page.navigate");
        assert_eq!(sent["sessionId"], "page");
        wire.send(json!({"method":"Page.frameNavigated","sessionId":"page","params":{"frame":{"id":"frame","url":"https://fixture.test/child"}}}).to_string()).await.unwrap();
        acknowledge(&wire, &sent, json!({"frameId":"frame","loaderId":"child"})).await;
    };
    let (result, ()) = tokio::join!(run, navigate);
    assert_eq!(
        result.output.as_deref(),
        Some("done"),
        "{:?}",
        result.outcome.disposition()
    );
    let checkpoint = result.checkpoint.latest_candidate().unwrap();
    let history = serde_json::to_string(&checkpoint.state().history).unwrap();
    assert!(history.contains("\"load\":\"complete\""), "{history}");
    let gates = execution.gate_records();
    assert_eq!(gates.len(), 2);
    for (intent, _) in gates {
        assert_eq!(intent.run, identity);
        assert_eq!(
            intent.effect.operands["browser"]["scope"],
            child.id.to_string()
        );
        assert_eq!(intent.effect.operands["browser"]["page"], "target");
    }
    let stale = parent_run
        .execute(
            BrowserTool::Act,
            json!({"action":{"kind":"click","target":{"kind":"ref","ref":old}}}),
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
        .await;
    assert_eq!(stale.value["reason"], "reference_unavailable");
    child.close().await.unwrap();
    assert!(dispatched.try_recv().is_err());
    let close = async {
        let sent = dispatched.recv().await.unwrap();
        assert_eq!(sent["method"], "Target.closeTarget");
        assert_eq!(sent["params"]["targetId"], "target");
        acknowledge(&wire, &sent, json!({"success":true})).await;
        target_destroyed(&wire, "target").await;
    };
    let (result, ()) = tokio::join!(parent.close(), close);
    result.unwrap();
    fixture.abort();
}

#[tokio::test]
async fn takeover_drains_a_committed_key_release_even_when_the_caller_cancels() {
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let catalog = BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope)], None).unwrap();
    let run = BrowserRun::new(Arc::new(catalog), "fixture".into());
    let (sent, mut messages) = mpsc::channel(1);
    let wire = replies.clone();
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let cancel = CancellationToken::new();
    let task = tokio::spawn({
        let cancel = cancel.clone();
        async move {
            run.execute(
                BrowserTool::Act,
                json!({"action":{"kind":"press","key":"Enter"}}),
                cancel,
                None,
                CallPolicy::default(),
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        let down = messages.recv().await.unwrap();
        assert_eq!(down["params"]["type"], "keyDown");
        let takeover = tokio::spawn({
            let runtime = runtime.clone();
            async move { runtime.takeover().await }
        });
        let mut control = runtime.control.subscribe();
        control
            .wait_for(|state| state.state == ControlState::Draining)
            .await
            .unwrap();
        cancel.cancel();
        let release = messages.recv().await.unwrap();
        assert_eq!(release["params"]["type"], "keyUp");
        assert_eq!(release["sessionId"], down["sessionId"]);
        assert_eq!(runtime.control_state(), ControlState::Draining);
        wire.send(
            json!({"id":release["id"],"sessionId":release["sessionId"],"result":{}}).to_string(),
        )
        .await
        .unwrap();
        let result = task.await.unwrap();
        assert_eq!(
            result.value["reason"], "browser_cancelled",
            "{}",
            result.value
        );
        assert_eq!(result.dispatch, Dispatch::Unknown);
        assert_eq!(runtime.control_state(), ControlState::Draining);
        wire.send(json!({"id":down["id"],"sessionId":down["sessionId"],"result":{}}).to_string())
            .await
            .unwrap();
        takeover.await.unwrap().unwrap();
        assert_eq!(runtime.control_state(), ControlState::Human);
    })
    .await
    .unwrap();
    fixture.abort();
}

#[tokio::test]
async fn approval_for_one_dialog_does_not_authorize_its_replacement() {
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let catalog = BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope)], None).unwrap();
    let run = Arc::new(BrowserRun::new(Arc::new(catalog), "fixture".into()));
    let (sent, mut dispatched) = mpsc::channel(1);
    let wire = replies.clone();
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let execute = |tool, args| {
        run.execute(
            tool,
            args,
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
    };
    let _ = execute(BrowserTool::Observe, json!({})).await;
    let send_event = async |method, params| {
        wire.send(json!({"method":method,"sessionId":"page","params":params}).to_string())
            .await
            .unwrap();
    };
    send_event(
        "Page.javascriptDialogOpening",
        json!({"type":"confirm","message":"original"}),
    )
    .await;
    let _ = execute(BrowserTool::Tabs, json!({"action":"list"})).await;
    let waiting = Arc::new(Notify::new());
    let approve = Arc::new(Notify::new());
    let (ready, permit) = (waiting.clone(), approve.clone());
    let task = tokio::spawn({
        let run = run.clone();
        async move {
            let policy = CallPolicy {
                approve: Some(Arc::new(move |_, _, target| {
                    assert!(target["dialog"].is_string());
                    ready.notify_one();
                    let permit = permit.clone();
                    Box::pin(async move {
                        permit.notified().await;
                        true
                    })
                })),
                ..CallPolicy::default()
            };
            run.execute(
                BrowserTool::Dialog,
                json!({"action":"accept"}),
                CancellationToken::new(),
                None,
                policy,
            )
            .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        waiting.notified().await;
        send_event("Page.javascriptDialogClosed", json!({})).await;
        send_event(
            "Page.javascriptDialogOpening",
            json!({"type":"confirm","message":"replacement"}),
        )
        .await;
        let _ = execute(BrowserTool::Tabs, json!({"action":"list"})).await;
        approve.notify_one();
        let result = task.await.unwrap();
        assert_eq!(
            result.value["reason"], "browser_dialog_unavailable",
            "{}",
            result.value
        );
        assert_eq!(result.dispatch, Dispatch::NotDispatched);
        assert!(dispatched.try_recv().is_err());
        let inspected = execute(BrowserTool::Dialog, json!({"action":"inspect"})).await;
        assert_eq!(inspected.value["dialog"]["message"], "replacement");
    })
    .await
    .unwrap();
    fixture.abort();
}

#[tokio::test]
async fn tab_select_and_close_reject_approval_after_epoch_or_document_changes() {
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let catalog = Arc::new(fixture_catalog(&scope));
    let run = Arc::new(BrowserRun::new(catalog.clone(), "tabs".into()));
    let observer = BrowserRun::new(catalog, "observer".into());
    let wire = replies.clone();
    let (sent, mut dispatched) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let execute = async |run: &BrowserRun, tool, args| {
        run.execute(
            tool,
            args,
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
        .await
    };
    let _ = execute(&run, BrowserTool::Observe, json!({})).await;
    for action in ["close", "select"] {
        let tabs = execute(&run, BrowserTool::Tabs, json!({"action":"list"})).await;
        let tab = tabs.value["tabs"][0]["tab"].as_str().unwrap().to_owned();
        let entered = Arc::new(Notify::new());
        let finish = Arc::new(Notify::new());
        let task = tokio::spawn({
            let run = run.clone();
            let (entered, finish) = (entered.clone(), finish.clone());
            async move {
                run.execute(
                    BrowserTool::Tabs,
                    json!({"action":action,"tab":tab}),
                    CancellationToken::new(),
                    None,
                    CallPolicy {
                        approve: Some(Arc::new(move |_, _, target| {
                            assert_eq!(target["tab"], "target");
                            assert!(target["document"].is_number());
                            entered.notify_one();
                            let finish = finish.clone();
                            Box::pin(async move {
                                finish.notified().await;
                                true
                            })
                        })),
                        ..CallPolicy::default()
                    },
                )
                .await
            }
        });
        entered.notified().await;
        if action == "select" {
            runtime.takeover().await.unwrap();
            runtime.handback().unwrap();
        } else {
            wire.send(json!({"method":"Page.frameNavigated","sessionId":"page","params":{"frame":{"id":"frame","url":"https://fixture.test/replaced"}}}).to_string()).await.unwrap();
            let _ = execute(&observer, BrowserTool::Tabs, json!({"action":"list"})).await;
        }
        finish.notify_one();
        let result = task.await.unwrap();
        assert_eq!(result.dispatch, Dispatch::NotDispatched, "{}", result.value);
        assert_eq!(
            result.value["reason"], "reference_unavailable",
            "{}",
            result.value
        );
        assert!(dispatched.try_recv().is_err());
    }
    fixture.abort();
}

#[tokio::test]
async fn late_release_acknowledgement_clears_the_input_fence_without_replay() {
    let (transport, commands, wire) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "late-release".into());
    let (sent, mut dispatches) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
    let execute = |tool, args| {
        run.execute(
            tool,
            args,
            CancellationToken::new(),
            None,
            CallPolicy::default(),
        )
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let press = execute(BrowserTool::Act, json!({"action":{"kind":"press","key":"Enter"}}));
        let open_dialog = async {
            let down = dispatches.recv().await.unwrap();
            acknowledge(&wire, &down, json!({})).await;
            let up = dispatches.recv().await.unwrap();
            assert_eq!(up["params"]["type"], "keyUp");
            wire.send(json!({"method":"Page.javascriptDialogOpening","sessionId":"page","params":{"type":"confirm","message":"after up"}}).to_string()).await.unwrap();
            up
        };
        let (interrupted, up) = tokio::join!(press, open_dialog);
        assert_eq!(interrupted.value["dialog_pending"], true, "{}", interrupted.value);

        wire.send(json!({"method":"Page.javascriptDialogClosed","sessionId":"page","params":{}}).to_string()).await.unwrap();
        let call = runtime.dispatch_scope(scope.clone(), Instant::now() + Duration::from_secs(3), CancellationToken::new());
        call.command("Browser.getVersion", json!({}), CommandTarget::default()).await.unwrap();
        let observed = execute(BrowserTool::Observe, json!({})).await;
        assert!(observed.value["elements"].is_array(), "{}", observed.value);
        assert!(dispatches.try_recv().is_err());
        let fenced = execute(BrowserTool::Js, json!({"expression":"true"})).await;
        assert_eq!(fenced.failure_reason(), Some("browser_input_cleanup_required"));

        acknowledge(&wire, &up, json!({})).await;
        call.command("Browser.getVersion", json!({}), CommandTarget::default()).await.unwrap();
        let observed = execute(BrowserTool::Observe, json!({})).await;
        assert!(observed.value["elements"].is_array(), "{}", observed.value);
        let cleared = execute(BrowserTool::Cdp, json!({"method":"Runtime.enable"})).await;
        assert_eq!(cleared.value["ok"], true, "{}", cleared.value);
        assert!(dispatches.try_recv().is_err());
    }).await.unwrap();
    fixture.abort();
}

#[tokio::test(start_paused = true)]
async fn rejected_input_release_is_not_replayed_on_observe() {
    for (action, release, code) in [
        (json!({"kind":"press","key":"Enter"}), "keyUp", -32601),
        (
            json!({"kind":"click","target":{"kind":"locator","role":"button","name":"Choose file"}}),
            "mouseReleased",
            -32602,
        ),
    ] {
        let (transport, commands, wire) = carrier(None);
        let source = Source::new(transport);
        source.ready.notify_one();
        let runtime = BrowserRuntime::new(source);
        let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
        let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "rejected-release".into());
        let (sent, mut input) = mpsc::channel(1);
        let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
        let execute = |tool, args| {
            run.execute(
                tool,
                args,
                CancellationToken::new(),
                None,
                CallPolicy::default(),
            )
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            let fault = async {
                let press = input.recv().await.unwrap();
                acknowledge(&wire, &press, json!({})).await;
                let command = input.recv().await.unwrap();
                assert_eq!(command["params"]["type"], release);
                wire.send(json!({"id":command["id"],"sessionId":command["sessionId"],"error":{"code":code}}).to_string()).await.unwrap();
            };
            let (act, ()) = tokio::join!(execute(BrowserTool::Act, json!({"action":action})), fault);
            assert_eq!(act.failure_reason(), Some("browser_input_cleanup_incomplete"));
            for _ in 0..2 {
                let observed = execute(BrowserTool::Observe, json!({})).await;
                assert!(observed.value["elements"].is_array(), "{}", observed.value);
                assert!(input.try_recv().is_err());
            }
            let fenced = execute(BrowserTool::Cdp, json!({"method":"Runtime.enable"})).await;
            assert_eq!(fenced.failure_reason(), Some("browser_input_cleanup_required"));
            runtime.takeover().await.unwrap();
            runtime.confirm_input_reconciled("target").unwrap();
            runtime.handback().unwrap();
            let allowed = execute(BrowserTool::Cdp, json!({"method":"Runtime.enable"})).await;
            assert_eq!(allowed.value["ok"], true, "{}", allowed.value);
            assert!(input.try_recv().is_err());
        }).await.unwrap();
        fixture.abort();
    }
}

#[tokio::test]
async fn input_evidence_preserves_the_first_click_and_quarantines_a_failed_release() {
    let (transport, commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
    let catalog = BrowserCatalog::new(vec![BrowserBinding::new("fixture", scope)], None).unwrap();
    let run = Arc::new(BrowserRun::new(Arc::new(catalog), "fixture".into()));
    let (sent, mut dispatches) = mpsc::channel(1);
    let wire = replies.clone();
    let fixture = tokio::spawn(upload_responder(commands, replies, sent));
    let action = |args| {
        tokio::spawn({
            let run = run.clone();
            async move {
                run.execute(
                    BrowserTool::Act,
                    args,
                    CancellationToken::new(),
                    None,
                    CallPolicy::default(),
                )
                .await
            }
        })
    };
    let acknowledge = async |request: Value, code: Option<i32>| {
        let mut reply = json!({"id":request["id"],"sessionId":request["sessionId"]});
        if let Some(code) = code {
            reply["error"] = json!({"code":code});
        } else {
            reply["result"] = json!({});
        }
        wire.send(reply.to_string()).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let click = action(json!({"action":{"kind":"click","count":2,"target":{"kind":"locator","role":"button","name":"Choose file"}}}));
        for phase in ["mousePressed", "mouseReleased"] {
            let input = dispatches.recv().await.unwrap();
            assert_eq!(input["params"]["type"], phase);
            acknowledge(input, None).await;
        }
        let second_click = dispatches.recv().await.unwrap();
        assert_eq!(second_click["params"]["clickCount"], 2);
        acknowledge(second_click, Some(-32602)).await;
        let click = click.await.unwrap();
        assert_eq!(click.value["completed_steps"], 1, "{}", click.value);
        assert_eq!(click.value["cleanup_pending"], false);
        assert_eq!(click.dispatch, Dispatch::Dispatched);

        let press = action(json!({"action":{"kind":"press","key":"Control+a"}}));
        let down = dispatches.recv().await.unwrap();
        assert_eq!(down["params"]["modifiers"], 2);
        assert_eq!(down["params"]["code"], "KeyA");
        acknowledge(down, None).await;
        let up = dispatches.recv().await.unwrap();
        assert_eq!(up["params"]["type"], "keyUp");
        acknowledge(up, Some(-32603)).await;
        let output = press.await.unwrap();
        assert_eq!(output.value["reason"], "browser_input_cleanup_incomplete");
        assert_eq!(output.dispatch, Dispatch::Unknown);
        let stopped = action(json!({"action":{"kind":"press","key":"Enter"}})).await.unwrap();
        assert_eq!(stopped.value["reason"], "browser_input_cleanup_required");
        assert!(dispatches.try_recv().is_err());
    }).await.unwrap();
    fixture.abort();
}

struct DetachedWriter {
    wire: mpsc::Sender<String>,
    finished: Arc<Notify>,
}

impl CdpTransport for DetachedWriter {
    fn send(&self, text: String, permit: CdpSendPermit) -> BoxFuture<'_, Result<(), BrowserError>> {
        let wire = self.wire.clone();
        let finished = self.finished.clone();
        let job = tokio::task::spawn_blocking(move || {
            let mut text = Some(text);
            let result = permit.commit(|| {
                wire.try_send(text.take().unwrap()).unwrap();
                Ok(())
            });
            finished.notify_one();
            result
        });
        Box::pin(async move { job.await.unwrap() })
    }

    fn recv(&self) -> BoxFuture<'_, Result<Option<String>, BrowserError>> {
        Box::pin(std::future::pending())
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test(start_paused = true)]
async fn independent_writer_and_interruption_agree_on_the_actual_commit() {
    for (sent, expires) in [(false, false), (false, true), (true, false), (true, true)] {
        let (wire, mut frames) = mpsc::channel(1);
        let finished = Arc::new(Notify::new());
        let client = CdpClient::new(
            Arc::new(DetachedWriter {
                wire,
                finished: finished.clone(),
            }),
            Arc::new(|_, _, _| {}),
            || {},
        );
        let entered = Arc::new(Notify::new());
        let (release, resume) = std::sync::mpsc::channel();
        let cancel = CancellationToken::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut waiter = Box::pin(client.command(Command {
            session: None,
            method: "Target.createTarget",
            params: json!({}),
            deadline,
            cancel: &cancel,
            dialog: None,
            lost: None,
            admission: Box::new({
                let entered = entered.clone();
                move |commit| {
                    let result = sent.then(&mut *commit);
                    entered.notify_one();
                    resume.recv().unwrap();
                    result.unwrap_or_else(commit)
                }
            }),
            late: None,
        }));
        assert!(futures_util::poll!(&mut waiter).is_pending());
        entered.notified().await;
        if expires {
            tokio::time::advance(deadline.saturating_duration_since(Instant::now())).await;
        } else {
            cancel.cancel();
        }
        release.send(()).unwrap();
        let error = waiter.await.unwrap_err();
        finished.notified().await;
        assert_eq!(
            error.reason,
            if expires {
                "browser_deadline"
            } else {
                "browser_cancelled"
            }
        );
        assert_eq!(
            error.dispatch,
            if sent {
                Dispatch::Unknown
            } else {
                Dispatch::NotDispatched
            }
        );
        assert_eq!(frames.try_recv().is_ok(), sent);
    }
}

#[tokio::test(start_paused = true)]
async fn scope_close_requires_destruction_and_does_not_repeat_a_committed_close() {
    let (transport, mut commands, replies) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(
        runtime.clone(),
        TabAccess::Owned,
        vec!["opener".into(), "sibling".into()],
    );
    let call = runtime.dispatch_scope(
        scope.clone(),
        Instant::now() + Duration::from_secs(5),
        CancellationToken::new(),
    );
    let populate = async {
        let discover = next_command(&mut commands, "Target.setDiscoverTargets").await;
        acknowledge(&replies, &discover, json!({})).await;
        let list = next_command(&mut commands, "Target.getTargets").await;
        acknowledge(&replies, &list, page_targets(&["opener", "sibling"])).await;
    };
    let (pages, ()) = tokio::join!(scope.refresh(&call), populate);
    let page = pages.unwrap().remove(0);
    let ack_without_destruction = async {
        let close = next_command(&mut commands, "Target.closeTarget").await;
        assert_eq!(close["params"]["targetId"], "opener");
        acknowledge(&replies, &close, json!({"success":true})).await;
        let sibling = next_command(&mut commands, "Target.closeTarget").await;
        assert_eq!(sibling["params"]["targetId"], "sibling");
        acknowledge(&replies, &sibling, json!({"success":true})).await;
        target_destroyed(&replies, "sibling").await;
    };
    let (closed, ()) = tokio::join!(scope.close(), ack_without_destruction);
    assert_eq!(
        closed.unwrap_err(),
        BrowserError::unknown("browser_scope_close_incomplete")
    );
    assert!(page.live());
    let destroy_and_reconcile = async {
        target_destroyed(&replies, "opener").await;
        let scan = next_command(&mut commands, "Target.getTargets").await;
        acknowledge(
            &replies,
            &scan,
            json!({"targetInfos":[{"targetId":"leaf","type":"page","openerId":"late"},{"targetId":"late","type":"page","openerId":"opener"}]}),
        )
        .await;
        for id in ["late", "leaf"] {
            let close = next_command(&mut commands, "Target.closeTarget").await;
            assert_eq!(close["params"]["targetId"], id);
            acknowledge(&replies, &close, json!({"success":true})).await;
            target_destroyed(&replies, id).await;
        }
        let scan = next_command(&mut commands, "Target.getTargets").await;
        acknowledge(&replies, &scan, page_targets(&[])).await;
    };
    let (closed, ()) = tokio::join!(scope.close(), destroy_and_reconcile);
    closed.unwrap();
    assert!(commands.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn list_only_tabs_bind_documents_before_select_and_close_approval() {
    for action in ["select", "close"] {
        for new_url in ["https://fixture.test/form", "https://other.test/form"] {
            let (transport, commands, wire) = carrier(None);
            let source = Source::new(transport);
            source.ready.notify_one();
            let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
            let run = BrowserRun::new(Arc::new(fixture_catalog(&scope)), "tabs".into());
            let (sent, mut dispatches) = mpsc::channel(1);
            let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
            let list = || {
                run.execute(
                    BrowserTool::Tabs,
                    json!({"action":"list"}),
                    CancellationToken::new(),
                    None,
                    CallPolicy::default(),
                )
            };
            let listed = list().await;
            let tab = &listed.value["tabs"][0]["tab"];
            let entered = Arc::new(Notify::new());
            let finish = Arc::new(Notify::new());
            let policy = CallPolicy {
                approve: Some(Arc::new({
                    let (entered, finish) = (entered.clone(), finish.clone());
                    move |_, _, target| {
                        assert_eq!(target["page_session"], "page");
                        assert_eq!(target["origin"], "https://fixture.test");
                        assert!(target["document"].is_number());
                        entered.notify_one();
                        let finish = finish.clone();
                        Box::pin(async move {
                            finish.notified().await;
                            true
                        })
                    }
                })),
                ..CallPolicy::default()
            };
            let edit = run.execute(
                BrowserTool::Tabs,
                json!({"action":action,"tab":tab}),
                CancellationToken::new(),
                None,
                policy,
            );
            let navigate = async {
                entered.notified().await;
                wire.send(json!({"method":"Page.frameNavigated","sessionId":"page","params":{"frame":{"id":"frame","url":new_url}}}).to_string()).await.unwrap();
                assert_eq!(list().await.value["tabs"][0]["selected"], false);
                finish.notify_one();
            };
            let (result, ()) = tokio::join!(edit, navigate);
            assert_eq!(result.dispatch, Dispatch::NotDispatched);
            assert_eq!(
                result.value["reason"],
                if action == "select" {
                    "tab_unavailable"
                } else {
                    "reference_unavailable"
                }
            );
            assert!(dispatches.try_recv().is_err());
            assert_eq!(list().await.value["tabs"][0]["selected"], false);
            fixture.abort();
        }
    }
}

fn blocked_peer() -> (
    BrowserBinding,
    Arc<Source>,
    mpsc::Receiver<String>,
    mpsc::Sender<String>,
) {
    let (transport, commands, wire) = carrier(None);
    let source = Source::new(transport);
    let scope = BrowserScope::new(
        BrowserRuntime::new(source.clone()),
        TabAccess::Global,
        vec![],
    );
    (BrowserBinding::new("peer", scope), source, commands, wire)
}

async fn settle_unknown_peer(
    execution: &crate::testing::TestExecution,
    ordering: &crate::tools::ThreadOrdering,
    peer: &Source,
) {
    use owlagent_core::EffectDisposition;
    execution.fault_gate(crate::testing::GateFault::LoseAcknowledgement);
    peer.ready.notify_one();
    // The paused clock advances only after the runnable Run driver has drained
    // the peer completion. A recorded unknown is the barrier, not wall time.
    tokio::time::timeout(Duration::from_secs(1), async {
        while !ordering.snapshot().entries.iter().any(|entry| {
            entry.foreground_done
                && entry
                    .operations
                    .iter()
                    .any(|op| op.disposition == Some(EffectDisposition::UnknownEffect))
        }) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

fn ready_global_scope(transport: Arc<Carrier>) -> Arc<BrowserScope> {
    let source = Source::new(transport);
    source.ready.notify_one();
    BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![])
}

fn browser_execution_host(
    calls: &[(&str, Value)],
    execution: &Arc<crate::testing::TestExecution>,
) -> crate::testing::TestHost {
    use owlagent_model::testing::ScriptedModel;
    crate::testing::TestHost::new(Arc::new(ScriptedModel::from_steps([
        tool_steps(calls),
        finish_steps(),
    ])))
    .with_execution(execution.clone(), true)
}

fn wait_args(timeout: f64) -> Value {
    json!({"condition":{"kind":"text","text":"wait-fixture"},"timeout":timeout})
}

#[tokio::test(start_paused = true)]
async fn real_run_wait_binds_before_polling_and_stops_at_navigation_unknown_or_timeout() {
    use crate::testing::TestExecution;
    use owlagent_core::{EffectDisposition, TerminalEffectOutcome};
    for reason in [
        "reference_unavailable",
        "browser_effect_not_authorized",
        "browser_deadline",
    ] {
        let (transport, commands, wire) = carrier(None);
        let scope = ready_global_scope(transport);
        let (sent, mut reads) = mpsc::channel(4);
        let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
        let (peer_binding, peer, mut peer_commands, _peer_wire) = blocked_peer();
        let mut bindings = vec![BrowserBinding::new("fixture", scope)];
        let budget = if reason == "browser_deadline" {
            0.075
        } else {
            2.
        };
        let mut calls = vec![("browser_wait", wait_args(budget))];
        if reason == "browser_effect_not_authorized" {
            bindings.push(peer_binding);
            calls.push(("browser_tabs", json!({"browser":"peer","action":"new"})));
        }
        let catalog = BrowserCatalog::new(bindings, Some("fixture".into())).unwrap();
        let execution = Arc::new(TestExecution::default());
        let host = browser_execution_host(&calls, &execution);
        let bindings = host.bindings().0.with_browsers(catalog);
        let ordering = bindings.execution.ordering.clone().unwrap();
        let browser = async {
            let query = reads.recv().await.unwrap();
            assert_eq!(query["method"], "Runtime.evaluate");
            assert_eq!(execution.gate_records()[0].0.effect.method, "browser_wait");
            assert_eq!(
                execution.gate_records()[0].0.effect.operands["browser"]["page_session"],
                "page"
            );
            match reason {
                "reference_unavailable" => wire.send(json!({"method":"Page.frameNavigated","sessionId":"page","params":{"frame":{"id":"frame","url":"https://changed.test"}}}).to_string()).await.unwrap(),
                "browser_effect_not_authorized" => settle_unknown_peer(&execution, &ordering, &peer).await,
                _ => (),
            }
            acknowledge(
                &wire,
                &query,
                json!({"result":{"type":"boolean","value":false}}),
            )
            .await;
        };
        let agent = allowed_run();
        let (result, ()) = tokio::join!(agent.run(input(reason)).host(bindings), browser);
        let result = result.unwrap();
        let gates = execution.gate_records();
        let (_, evidence) = gates
            .iter()
            .find(|(intent, _)| intent.effect.method == "browser_wait")
            .unwrap();
        assert_eq!(
            evidence.disposition,
            EffectDisposition::Terminal {
                outcome: TerminalEffectOutcome::Failed
            }
        );
        assert!(
            serde_json::to_string(evidence.reply.as_ref().unwrap())
                .unwrap()
                .contains(reason)
        );
        assert!(
            reads.try_recv().is_err(),
            "read past the original wait fence"
        );
        assert!(peer_commands.try_recv().is_err());
        assert_eq!(
            result.execution_obligations.len(),
            usize::from(reason == "browser_effect_not_authorized")
        );
        fixture.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn wait_approval_interrupted_by_first_takeover_reenters_handback() {
    Box::pin(wait_approval_handback(false)).await;
    Box::pin(wait_approval_handback(true)).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "same Run setup proves successful reapproval and rejection of a replacement document"
)]
async fn wait_approval_handback(replaced: bool) {
    use crate::{
        RunEvent,
        run::{BrowserHumanControlPhase, RunObservation},
        testing::{TestExecution, TestHost},
        tools::{PermissionMode, ToolPermissions},
    };
    use owlagent_model::testing::ScriptedModel;
    let (transport, commands, wire) = carrier(None);
    let source = Source::new(transport);
    source.ready.notify_one();
    let runtime = BrowserRuntime::new(source);
    let scope = BrowserScope::new(runtime.clone(), TabAccess::Global, vec![]);
    let mut binding = BrowserBinding::new("fixture", scope.clone());
    binding.human_control.max_wait = Some(Duration::from_secs(5));
    let (sent, mut reads) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
    let execution = Arc::new(TestExecution::default());
    let mut args = wait_args(4.);
    args["wait_for_handback"] = json!(true);
    let model = Arc::new(ScriptedModel::from_steps([
        tool_steps(&[("browser_wait", args)]),
        finish_steps(),
    ]));
    let host = TestHost::new(model).with_execution(execution.clone(), true);
    let (approving, mut approvals) = mpsc::channel(2);
    let calls = Arc::new(AtomicUsize::new(0));
    let bindings = host
        .bindings()
        .0
        .with_browsers(BrowserCatalog::new(vec![binding], None).unwrap())
        .with_browser_approval(Arc::new({
            let calls = calls.clone();
            move |request| {
                approving
                    .try_send(request.target["control_epoch"].clone())
                    .unwrap();
                if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                    Box::pin(std::future::pending())
                } else {
                    Box::pin(std::future::ready(true))
                }
            }
        }));
    let agent = run_builder()
        .tool_permissions(ToolPermissions {
            default: PermissionMode::Ask,
            ..ToolPermissions::default()
        })
        .build()
        .unwrap();
    let mut stream = agent.run(input("wait-approval")).host(bindings).stream();
    let waiting = Notify::new();
    let resumed = Notify::new();
    let run = async {
        loop {
            match stream.next().await.unwrap() {
                RunEvent::Observation {
                    observation:
                        RunObservation::BrowserHumanControl {
                            phase: BrowserHumanControlPhase::Waiting,
                            ..
                        },
                    ..
                } => waiting.notify_one(),
                RunEvent::Observation {
                    observation:
                        RunObservation::BrowserHumanControl {
                            phase: BrowserHumanControlPhase::Resumed,
                            ..
                        },
                    ..
                } => resumed.notify_one(),
                RunEvent::Observation { .. } => (),
                RunEvent::Result(event) => break event.result,
            }
        }
    };
    let handoff = async {
        let first_epoch = approvals.recv().await.unwrap();
        let probe = || {
            runtime.dispatch_scope(
                scope.clone(),
                Instant::now() + Duration::from_secs(1),
                CancellationToken::new(),
            )
        };
        let page = scope.refresh(&probe()).await.unwrap().remove(0);
        let page_lane = page.lane.lock().await;
        runtime.takeover().await.unwrap();
        waiting.notified().await;
        assert!(reads.try_recv().is_err());
        assert_eq!(execution.gate_records(), []);
        runtime.handback().unwrap();
        resumed.notified().await;
        if replaced {
            wire.send(json!({"method":"Page.frameNavigated","sessionId":"page","params":{"frame":{"id":"frame","url":"https://fixture.test/replaced"}}}).to_string()).await.unwrap();
            probe()
                .command("Browser.getVersion", json!({}), CommandTarget::default())
                .await
                .unwrap();
            drop(page_lane);
            return;
        }
        drop(page_lane);
        assert_ne!(approvals.recv().await.unwrap(), first_epoch);
        let query = reads.recv().await.unwrap();
        acknowledge(
            &wire,
            &query,
            json!({"result":{"type":"boolean","value":true}}),
        )
        .await;
    };
    let (result, ()) =
        tokio::time::timeout(Duration::from_secs(6), async { tokio::join!(run, handoff) })
            .await
            .unwrap();
    assert_eq!(result.output.as_deref(), Some("done"));
    if replaced {
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(execution.gate_records(), []);
        assert!(reads.try_recv().is_err());
        let checkpoint = result.checkpoint.latest_candidate().unwrap();
        let history = serde_json::to_string(&checkpoint.state().history).unwrap();
        assert!(history.contains("reference_unavailable"));
    } else {
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(execution.gate_records().len(), 1);
        assert_eq!(
            execution.gate_records()[0].0.effect.decision["inline_approval"],
            "accepted"
        );
    }
    fixture.abort();
}

struct ReadPausedStore {
    inner: Arc<dyn owlagent_storage::object::ObjectStore>,
    entered: Notify,
    release: Notify,
}

impl owlagent_storage::object::ObjectStore for ReadPausedStore {
    fn put<'a>(
        &'a self,
        bytes: bytes::Bytes,
        media_type: &'a str,
        name: Option<&'a str>,
    ) -> StoreFuture<'a, ObjectInfo> {
        self.inner.put(bytes, media_type, name)
    }

    fn read<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, bytes::Bytes> {
        Box::pin(async move {
            let bytes = self.inner.read(reference).await?;
            self.entered.notify_one();
            self.release.notified().await;
            Ok(bytes)
        })
    }

    fn info<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        self.inner.info(reference)
    }

    fn store<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ObjectInfo> {
        self.inner.store(reference)
    }

    fn list(&self, offset: usize, limit: Option<usize>) -> StoreFuture<'_, Vec<ObjectInfo>> {
        self.inner.list(offset, limit)
    }

    fn delete<'a>(&'a self, reference: &'a ObjectRef) -> StoreFuture<'a, ()> {
        self.inner.delete(reference)
    }
}

#[tokio::test(start_paused = true)]
async fn real_run_rechecks_upload_disclosure_after_the_last_object_read() {
    use crate::{
        capability::CapabilityId,
        testing::{GateFault, TestExecution, TestHost},
    };
    use owlagent_core::EffectDisposition;
    use std::sync::atomic::AtomicBool;
    for fault in ["revoke", "expire", "unknown-peer"] {
        let (transport, commands, wire) = carrier(None);
        let source = Source::new(transport);
        source.ready.notify_one();
        let scope = BrowserScope::new(BrowserRuntime::new(source), TabAccess::Global, vec![]);
        let (mut export, uri) = upload_export().await;
        let store = Arc::new(ReadPausedStore {
            inner: export.store,
            entered: Notify::new(),
            release: Notify::new(),
        });
        export.store = store.clone();
        let granted = Arc::new(AtomicBool::new(true));
        export.authorize = Arc::new({
            let original = export.authorize;
            let granted = granted.clone();
            move |reference, target, operation| {
                granted.load(Ordering::Acquire) && original(reference, target, operation)
            }
        });
        let adapter = Arc::new(ExportStaging {
            uri: uri.clone(),
            calls: AtomicUsize::new(0),
            entered: Notify::new(),
            proceed: Arc::default(),
            released: Arc::default(),
        });
        adapter.proceed.notify_one();
        let mut binding = BrowserBinding::new("fixture", scope);
        binding.files = super::BrowserFilePolicy::StagedObjects(adapter.clone());
        let (peer_binding, peer, mut peer_commands, _peer_wire) = blocked_peer();
        let catalog =
            BrowserCatalog::new(vec![binding, peer_binding], Some("fixture".into())).unwrap();
        let (sent, mut uploads) = mpsc::channel(1);
        let fixture = tokio::spawn(upload_responder(commands, wire, sent));
        let execution = Arc::new(TestExecution::default());
        let model = upload_model(uri, {
            let execution = execution.clone();
            move || {
                if fault == "expire" {
                    execution.fault_gate(GateFault::ShortPermit);
                }
                fault == "unknown-peer"
            }
        });
        let host = TestHost::new(Arc::new(model)).with_execution(execution.clone(), true);
        let bindings = host
            .bindings()
            .0
            .with_browsers(catalog)
            .with_owner_object_export(CapabilityId::new("owlagent.browser"), export);
        let ordering = bindings.execution.ordering.clone().unwrap();
        let during_read = async {
            store.entered.notified().await;
            match fault {
                "revoke" => granted.store(false, Ordering::Release),
                "expire" => tokio::time::advance(Duration::from_millis(251)).await,
                _ => settle_unknown_peer(&execution, &ordering, &peer).await,
            }
            store.release.notify_one();
        };
        let agent = allowed_run();
        let (result, ()) = tokio::time::timeout(
            Duration::from_secs(20),
            Box::pin(async { tokio::join!(agent.run(input(fault)).host(bindings), during_read) }),
        )
        .await
        .unwrap();
        let result = result.unwrap();
        let gates = execution.gate_records();
        let (_, evidence) = gates
            .iter()
            .find(|(intent, _)| intent.effect.method == "browser_files")
            .unwrap();
        assert_eq!(
            adapter.calls.load(Ordering::Relaxed),
            0,
            "staging disclosed bytes after {fault}"
        );
        assert!(uploads.try_recv().is_err());
        assert!(peer_commands.try_recv().is_err());
        assert_eq!(evidence.disposition, EffectDisposition::NotDispatched);
        assert!(
            serde_json::to_string(evidence.reply.as_ref().unwrap())
                .unwrap()
                .contains("browser_upload_denied")
        );
        assert_eq!(
            result.execution_obligations.len(),
            usize::from(fault == "unknown-peer")
        );
        fixture.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn real_run_wait_keeps_acknowledged_and_inflight_read_evidence_on_takeover() {
    use crate::testing::TestExecution;
    use owlagent_core::{EffectDisposition, TerminalEffectOutcome};
    for sent_evaluate in [false, true] {
        let block = (!sent_evaluate).then(|| Arc::new(Notify::new()));
        let (transport, commands, wire) = carrier_for(block, Some("Runtime.evaluate"));
        let scope = ready_global_scope(transport.clone());
        let runtime = scope.runtime.clone();
        let (sent, mut reads) = mpsc::channel(1);
        let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
        let execution = Arc::new(TestExecution::default());
        let host = browser_execution_host(&[("browser_wait", wait_args(4.))], &execution);
        let bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
        let intervene = async {
            let query = if sent_evaluate {
                Some(reads.recv().await.unwrap())
            } else {
                transport.entered.notified().await;
                None
            };
            let mut control = runtime.control.subscribe();
            let task = tokio::spawn({
                let runtime = runtime.clone();
                async move { runtime.takeover().await }
            });
            control
                .wait_for(|snapshot| snapshot.state != ControlState::Automated)
                .await
                .unwrap();
            (task, query)
        };
        let agent = allowed_run();
        let (result, (takeover, query)) =
            tokio::join!(agent.run(input("poll-takeover")).host(bindings), intervene);
        let result = result.unwrap();
        let gates = execution.gate_records();
        assert_eq!(gates.len(), 1);
        assert_eq!(
            gates[0].1.disposition,
            if sent_evaluate {
                EffectDisposition::UnknownEffect
            } else {
                EffectDisposition::Terminal {
                    outcome: TerminalEffectOutcome::Failed,
                }
            }
        );
        assert_eq!(
            result.execution_obligations.len(),
            usize::from(sent_evaluate)
        );
        if let Some(query) = query {
            acknowledge(
                &wire,
                &query,
                json!({"result":{"type":"boolean","value":false}}),
            )
            .await;
        }
        takeover.await.unwrap().unwrap();
        assert!(reads.try_recv().is_err());
        fixture.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn real_run_url_wait_matches_a_route_change_in_the_same_document() {
    use crate::testing::{GateFault, TestExecution};
    let (transport, commands, wire) = carrier(None);
    let scope = ready_global_scope(transport);
    let runtime = scope.runtime.clone();
    let (sent, mut reads) = mpsc::channel(1);
    let fixture = tokio::spawn(upload_responder(commands, wire.clone(), sent));
    let execution = Arc::new(TestExecution::default());
    execution.fault_gate(GateFault::Pause);
    let args = json!({"condition":{"kind":"url","text":"#destination"},"timeout":2});
    let host = browser_execution_host(&[("browser_wait", args)], &execution);
    let bindings = host.bindings().0.with_browsers(fixture_catalog(&scope));
    let route = async {
        tokio::time::timeout(Duration::from_secs(1), execution.wait_for_gate())
            .await
            .unwrap();
        wire.send(json!({"method":"Page.navigatedWithinDocument","sessionId":"page","params":{"frameId":"frame","url":"https://fixture.test/form#destination"}}).to_string()).await.unwrap();
        // A subsequent protocol reply orders the route event before first polling.
        let call = runtime.dispatch_scope(
            scope.clone(),
            Instant::now() + Duration::from_secs(1),
            CancellationToken::new(),
        );
        call.command("Browser.getVersion", json!({}), CommandTarget::default())
            .await
            .unwrap();
        execution.resume_gate();
    };
    let agent = allowed_run();
    let (result, ()) = tokio::join!(agent.run(input("same-document")).host(bindings), route);
    assert_eq!(result.unwrap().output.as_deref(), Some("done"));
    let gates = execution.gate_records();
    let evidence = serde_json::to_string(gates[0].1.reply.as_ref().unwrap()).unwrap();
    assert!(evidence.contains("\"matched\":true"));
    assert!(reads.try_recv().is_err());
    fixture.abort();
}

#[cfg(all(feature = "browser", feature = "envd"))]
mod envd;
