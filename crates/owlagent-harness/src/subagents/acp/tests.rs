#[cfg(unix)]
use std::{
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use owlagent_core::BoxFuture;
use owlagent_core::ThreadId;
use owlagent_model::CancellationToken;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::mpsc,
};

#[cfg(unix)]
use tokio::sync::Notify;

use crate::{
    checkpoint::PortableState,
    environment::{
        Action, EnvironmentBinding, EnvironmentConnector, EnvironmentDescriptor,
        EnvironmentExecution, EnvironmentMount, EnvironmentSession, EnvironmentSource,
        MountCatalog, NativeExit, OutputPage, PathStyle, ProcessControl, ProcessObservation,
        ProcessOperation, ProcessResult, ProcessTreeCleanup, ShellRequest, TargetEvidence,
    },
    run::EgressPolicy,
};

use super::{
    bridge::{Bridge, BridgeError, DispatchTool, ToolCall, ToolDispatcher, ToolSpec, alias},
    *,
};

fn setup() -> SessionSetup {
    SessionSetup {
        key: AssociationKey {
            thread: ThreadId::new("thread"),
            peer: "peer".into(),
            configuration: "v1".into(),
        },
        existing: None,
        cwd: std::env::current_dir().unwrap(),
        additional_directories: Vec::new(),
        system_prompt_append: None,
        fork: None,
        mcp_servers: Vec::new(),
        capabilities: ClientCapabilities::default(),
        authenticate: None,
        profile: Profile::default(),
    }
}

fn prompt(observations: mpsc::Sender<Observation>) -> Prompt {
    Prompt {
        content: vec![json!({"type":"text","text":"work"})],
        timeout: Duration::from_secs(2),
        callbacks: None,
        bridge: None,
        observations,
    }
}

async fn recv(reader: &mut (impl AsyncBufRead + Unpin)) -> Value {
    crate::rpc_stdio::read_frame(reader, 64 * 1024)
        .await
        .unwrap()
}

async fn send(writer: &mut (impl AsyncWrite + Unpin), frame: &Value) {
    writer
        .write_all(format!("{frame}\n").as_bytes())
        .await
        .unwrap();
}

async fn handshake(
    reader: &mut (impl AsyncBufRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
    meta: &Value,
) {
    let hello = recv(reader).await;
    assert_eq!(hello["method"], "initialize");
    assert_eq!(hello["params"]["protocolVersion"].as_u64(), Some(1));
    send(
        writer,
        &reply(
            hello["id"].clone(),
            json!({"protocolVersion":1, "_meta":meta}),
        ),
    )
    .await;
    let new = recv(reader).await;
    assert_eq!(new["method"], "session/new");
    send(
        writer,
        &reply(new["id"].clone(), json!({"sessionId":"root"})),
    )
    .await;
}

fn setup_peer(
    hello: Value,
    exchanges: Vec<(&'static str, Value, Result<Value, i64>)>,
) -> (Client, tokio::task::JoinHandle<()>) {
    let (host, peer) = tokio::io::duplex(16 * 1024);
    let task = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(peer);
        let mut read = BufReader::new(read);
        if !hello.is_null() {
            let init = recv(&mut read).await;
            assert_eq!(init["method"], "initialize");
            send(&mut write, &reply(init["id"].clone(), hello)).await;
        }
        for (method, params, result) in exchanges {
            let request = recv(&mut read).await;
            assert_eq!(request["method"], method);
            assert_eq!(request["params"], params);
            let id = request["id"].clone();
            let response = match result {
                Ok(value) => reply(id, value),
                Err(code) => error(id, code, "fixture refusal"),
            };
            send(&mut write, &response).await;
        }
        // No retries, fallback after a refusal, or setup traffic after local validation fails.
        assert!(
            crate::rpc_stdio::read_frame(&mut read, 64 * 1024)
                .await
                .is_err()
        );
    });
    (Client::connected(host, Limits::default()), task)
}

fn session_params(setup: &SessionSetup) -> Value {
    json!({"cwd": setup.cwd, "mcpServers": setup.mcp_servers})
}

#[tokio::test]
async fn auth_offers_survive_success_and_later_refusals() {
    let methods = json!([
        {"id":"login", "name":"Sign in", "description":"Use the peer login"},
        {"id":"interactive", "type":"terminal"},
        {"id":"explicit", "type":"agent"}
    ]);
    for refusal in [None, Some("authenticate"), Some("session/new")] {
        let mut setup = setup();
        let login = if refusal == Some("session/new") {
            "explicit"
        } else {
            "login"
        };
        setup.authenticate = Some(login.into());
        let mut exchanges = vec![(
            "authenticate",
            json!({"methodId": login}),
            if refusal == Some("authenticate") {
                Err(-32001)
            } else {
                Ok(json!({}))
            },
        )];
        if refusal != Some("authenticate") {
            exchanges.push((
                "session/new",
                session_params(&setup),
                if refusal == Some("session/new") {
                    Err(-32000)
                } else {
                    Ok(json!({"sessionId":"root"}))
                },
            ));
        }
        let (mut client, peer) = setup_peer(
            json!({"protocolVersion":1,"authMethods":methods}),
            exchanges,
        );
        match refusal {
            None => assert_eq!(client.open(setup).await.unwrap().session_id, "root"),
            Some("authenticate") => {
                assert_eq!(client.open(setup).await, Err(AcpError::Refused(-32001)));
            }
            Some(_) => assert_eq!(client.open(setup).await, Err(AcpError::Refused(-32000))),
        }
        assert_eq!(
            serde_json::to_value(client.auth_methods()).unwrap(),
            methods
        );
        client.close().await.unwrap();
        peer.await.unwrap();
    }

    let mut setup = setup();
    setup.authenticate = Some("interactive".into());
    let (mut client, peer) = setup_peer(json!({"protocolVersion":1,"authMethods":methods}), vec![]);
    assert_eq!(client.open(setup).await, Err(AcpError::Setup));
    assert_eq!(client.auth_methods()[1].kind.as_deref(), Some("terminal"));
    client.close().await.unwrap();
    peer.await.unwrap();
}

#[tokio::test]
async fn initialize_rejects_malformed_auth_offers_without_publishing_partial_results() {
    for methods in [
        json!({}),
        json!([["not-an-object"]]),
        json!([null]),
        json!([{}]),
        json!([{"id":7}]),
        json!([{"id":""}]),
        json!([{"id":"good"}, {"id":"bad\n"}]),
        json!([{"id":"login","type":false}]),
        json!([{"id":"login","name":{}}]),
        json!([{"id":"login","description":[]}]),
    ] {
        let (mut client, peer) =
            setup_peer(json!({"protocolVersion":1,"authMethods":methods}), vec![]);
        assert_eq!(client.open(setup()).await, Err(AcpError::Protocol));
        assert_eq!(client.auth_methods(), []);
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn setup_sends_negotiated_directories_and_prompt_on_every_session_method() {
    for method in [
        "session/new",
        "session/load",
        "session/resume",
        "session/fork",
    ] {
        let mut setup = setup();
        setup.additional_directories = vec![setup.cwd.join("extra"), setup.cwd.join("other")];
        setup.system_prompt_append = Some("Use workspace context.".into());
        let mut caps =
            json!({"sessionCapabilities":{"additionalDirectories":{},"systemPrompt":{}}});
        let mut params = session_params(&setup);
        params["additionalDirectories"] = json!(setup.additional_directories);
        params["systemPrompt"] =
            json!({"mode":"append","content":[{"type":"text","text":"Use workspace context."}]});
        let (expected_id, result) = match method {
            "session/load" | "session/resume" => {
                if method == "session/resume" {
                    caps["sessionCapabilities"]["resume"] = json!({});
                }
                caps["loadSession"] = json!(true);
                setup.existing = Some(Association {
                    key: setup.key.clone(),
                    session_id: "source".into(),
                });
                params["sessionId"] = json!("source");
                ("source", json!({}))
            }
            "session/fork" => {
                caps["sessionCapabilities"]["fork"] = json!({});
                setup.fork = Some(SessionFork {
                    source_session_id: "source".into(),
                    fallback_to_new: false,
                });
                params["sessionId"] = json!("source");
                ("copy", json!({"sessionId":"copy"}))
            }
            _ => ("root", json!({"sessionId":"root"})),
        };
        let (mut client, peer) = setup_peer(
            json!({"protocolVersion":1,"agentCapabilities":caps,"authMethods":null}),
            vec![(method, params, Ok(result))],
        );
        assert_eq!(client.open(setup).await.unwrap().session_id, expected_id);
        assert_eq!(client.auth_methods(), []);
        assert_eq!(
            client.fork_outcome(),
            if method == "session/fork" {
                ForkOutcome::Forked
            } else {
                ForkOutcome::NotAttempted
            }
        );
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn setup_rejects_unsupported_options_and_invalid_local_inputs() {
    for (field, advertised) in [
        ("additionalDirectories", json!(true)),
        ("systemPrompt", Value::Null),
    ] {
        let mut setup = setup();
        if field == "additionalDirectories" {
            setup.additional_directories.push(setup.cwd.join("extra"));
        } else {
            setup.system_prompt_append = Some(String::new());
        }
        let (mut client, peer) = setup_peer(
            json!({"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{(field):advertised}}}),
            vec![],
        );
        assert_eq!(client.open(setup).await, Err(AcpError::Unsupported));
        client.close().await.unwrap();
        peer.await.unwrap();
    }

    for invalid in ["relative", "both", "empty-id", "control-id"] {
        let mut setup = setup();
        match invalid {
            "relative" => setup.additional_directories.push("relative".into()),
            "both" => {
                setup.existing = Some(Association {
                    key: setup.key.clone(),
                    session_id: "source".into(),
                });
                setup.fork = Some(SessionFork {
                    source_session_id: "source".into(),
                    fallback_to_new: true,
                });
            }
            _ => {
                setup.fork = Some(SessionFork {
                    source_session_id: if invalid == "empty-id" { "" } else { "bad\n" }.into(),
                    fallback_to_new: true,
                });
            }
        }
        let (mut client, peer) = setup_peer(Value::Null, vec![]);
        assert_eq!(client.open(setup).await, Err(AcpError::Setup));
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn fork_falls_back_only_when_capability_is_absent_and_host_allows_it() {
    for fallback_to_new in [false, true] {
        let mut setup = setup();
        setup.fork = Some(SessionFork {
            source_session_id: "source".into(),
            fallback_to_new,
        });
        let mut params = session_params(&setup);
        params["additionalDirectories"] = json!([]);
        let exchanges = if fallback_to_new {
            vec![("session/new", params, Ok(json!({"sessionId":"fresh"})))]
        } else {
            vec![]
        };
        let (mut client, peer) = setup_peer(
            json!({"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"additionalDirectories":{}}}}),
            exchanges,
        );
        if fallback_to_new {
            assert_eq!(client.open(setup).await.unwrap().session_id, "fresh");
        } else {
            assert_eq!(client.open(setup).await, Err(AcpError::Unsupported));
        }
        assert_eq!(client.fork_outcome(), ForkOutcome::NotAttempted);
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn fork_fallback_rejects_a_malformed_offer_or_a_nonfresh_session() {
    for (caps, reply_with_source) in [(json!({"fork": true}), false), (json!({}), true)] {
        let mut setup = setup();
        setup.fork = Some(SessionFork {
            source_session_id: "source".into(),
            fallback_to_new: true,
        });
        let exchanges = if reply_with_source {
            vec![(
                "session/new",
                session_params(&setup),
                Ok(json!({"sessionId":"source"})),
            )]
        } else {
            vec![]
        };
        let (mut client, peer) = setup_peer(
            json!({"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":caps}}),
            exchanges,
        );
        assert_eq!(client.open(setup).await, Err(AcpError::Protocol));
        assert_eq!(client.fork_outcome(), ForkOutcome::NotAttempted);
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn fork_rejects_invalid_responses_and_reports_refusal_without_creating_a_session() {
    for (result, expected, outcome) in [
        (
            Ok(json!({"sessionId":"source"})),
            AcpError::Protocol,
            ForkOutcome::NotAttempted,
        ),
        (
            Ok(json!({"sessionId":""})),
            AcpError::Protocol,
            ForkOutcome::NotAttempted,
        ),
        (
            Ok(json!({"sessionId":"copy", "configOptions":{}})),
            AcpError::Protocol,
            ForkOutcome::NotAttempted,
        ),
        (Err(-32601), AcpError::Refused(-32601), ForkOutcome::Refused),
    ] {
        let mut setup = setup();
        setup.fork = Some(SessionFork {
            source_session_id: "source".into(),
            fallback_to_new: true,
        });
        let mut params = session_params(&setup);
        params["sessionId"] = json!("source");
        let (mut client, peer) = setup_peer(
            json!({"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"fork":{}}}}),
            vec![("session/fork", params, result)],
        );
        assert_eq!(client.open(setup).await, Err(expected));
        assert_eq!(client.association, None);
        assert_eq!(client.fork_outcome(), outcome);
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

#[tokio::test]
async fn duplex_faults_retire_the_original_prompt_without_replay() {
    for fault in ["disconnect", "no_terminal", "steering_unknown"] {
        let (host, peer) = tokio::io::duplex(16 * 1024);
        let mut client = Client::connected(host, Limits::default());
        let mut setup = setup();
        setup.profile = Profile {
            steering: true,
            text_steering: Some("_legacy/text".into()),
            ..Profile::default()
        };
        let (started, seen) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(peer);
            let mut read = BufReader::new(read);
            handshake(
                &mut read,
                &mut write,
                &json!({"owlagent":{"steering":true,"textSteering":"_legacy/text"}}),
            )
            .await;
            let request = recv(&mut read).await;
            assert_eq!(request["method"], "session/prompt");
            started.send(()).unwrap();
            if fault == "disconnect" {
                return;
            }
            if fault == "steering_unknown" {
                let command = recv(&mut read).await;
                assert_eq!(command["method"], "_session/steering");
                send(
                    &mut write,
                    &error(command["id"].clone(), -32603, "injected uncertain result"),
                )
                .await;
            }
            // No fallback, replacement prompt, or steering replay before close.
            assert!(
                crate::rpc_stdio::read_frame(&mut read, 64 * 1024)
                    .await
                    .is_err()
            );
        });
        client.open(setup).await.unwrap();
        let (tx, _rx) = mpsc::channel(4);
        let (controls, steer) = PromptControls::new(CancellationToken::new());
        let mut first = prompt(tx.clone());
        first.timeout = Duration::from_millis(250);
        let (result, evidence) = tokio::join!(client.prompt(first, controls), async {
            seen.await.unwrap();
            if fault == "steering_unknown" {
                Some(
                    steer
                        .send(vec![json!({"type":"text","text":"new input"})])
                        .await,
                )
            } else {
                None
            }
        });
        assert_eq!(result, Err(AcpError::Unknown));
        if fault == "steering_unknown" {
            assert_eq!(evidence, Some(SteeringEvidence::Unknown));
        }
        let (controls, _) = PromptControls::new(CancellationToken::new());
        assert_eq!(
            client.prompt(prompt(tx), controls).await,
            Err(AcpError::Unknown)
        );
        client.close().await.unwrap();
        task.await.unwrap();
    }
}

#[cfg(unix)]
struct Approvals {
    entered: AtomicUsize,
    notify: Notify,
    release: Notify,
}

#[cfg(unix)]
impl PromptCallbacks for Approvals {
    fn permission(&self, _callback: Callback) -> BoxFuture<'_, Option<String>> {
        Box::pin(async {
            self.entered.fetch_add(1, Ordering::SeqCst);
            self.notify.notify_one();
            self.release.notified().await;
            Some("yes".into())
        })
    }

    fn dispatch(&self, _: Callback) -> BoxFuture<'_, Result<Value, CallbackError>> {
        Box::pin(async { panic!("late callbacks cannot dispatch") })
    }
}

#[cfg(unix)]
#[tokio::test]
async fn native_stdio_load_cancel_drain_and_reap_group() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("surviving-descendant");
    let mut client = Client::stdio(
        StdioBinding {
            executable: PathBuf::from("/usr/bin/env"),
            arguments: vec![
                "python3".into(),
                "-c".into(),
                include_str!("peer.py").into(),
                marker.to_string_lossy().into_owned(),
            ],
            environment: [("PATH".into(), std::env::var("PATH").unwrap())].into(),
            working_directory: directory.path().to_path_buf(),
        },
        Limits {
            cleanup: Duration::from_secs(1),
            ..Limits::default()
        },
    )
    .unwrap();
    let mut setup = setup();
    setup.existing = Some(Association {
        key: setup.key.clone(),
        session_id: "root".into(),
    });
    setup.capabilities.read_text_file = true;
    setup.profile.ordered_prompt_boundary = true;
    client.open(setup).await.unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let approvals = Arc::new(Approvals {
        entered: AtomicUsize::new(0),
        notify: Notify::new(),
        release: Notify::new(),
    });
    let mut first = prompt(tx.clone());
    first.callbacks = Some(approvals.clone());
    let cancel = CancellationToken::new();
    let (controls, _) = PromptControls::new(cancel.clone());
    let stop = tokio::select! {
        stop = client.prompt(first, controls) => stop,
        () = tokio::time::sleep(Duration::from_secs(3)) => panic!("stdio prompt timed out"),
        () = async {
            while approvals.entered.load(Ordering::SeqCst) != 2 { approvals.notify.notified().await; }
            cancel.cancel();
            // Release only after the peer saw both original cancellations and sent its tail.
            let event = rx.recv().await.expect("tail update");
            assert_eq!(event.update["sessionUpdate"], "usage_update");
            approvals.release.notify_waiters();
            std::future::pending::<()>().await;
        } => unreachable!(),
    };
    assert_eq!(stop, Ok(StopReason::Cancelled));
    if let Ok(event) = rx.try_recv() {
        assert_eq!(event.update["sessionUpdate"], "usage_update");
    }
    // The acknowledged boundary admits standard untagged second-turn traffic.
    let (tx, mut next_updates) = mpsc::channel(4);
    let mut next = prompt(tx);
    next.callbacks = Some(Arc::new(NextRead));
    let (controls, _) = PromptControls::new(CancellationToken::new());
    assert_eq!(client.prompt(next, controls).await, Ok(StopReason::EndTurn));
    assert_eq!(
        next_updates.try_recv().unwrap().update["content"]["text"],
        "next"
    );
    assert!(next_updates.try_recv().is_err());
    client.close().await.unwrap();
    // Start the marker attempt only after close, so a delayed peer cannot create
    // a marker before the client has had the opportunity to reap the group.
    std::fs::write(marker.with_extension("trigger"), b"").unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!marker.exists(), "the process group left a live descendant");
}

#[cfg(unix)]
struct NextRead;

#[cfg(unix)]
impl PromptCallbacks for NextRead {
    fn permission(&self, _: Callback) -> BoxFuture<'_, Option<String>> {
        Box::pin(async { None })
    }

    fn dispatch(&self, callback: Callback) -> BoxFuture<'_, Result<Value, CallbackError>> {
        Box::pin(async move {
            assert_eq!(callback.request_id, "standard");
            assert_eq!(callback.params["path"], "/next");
            Ok(json!({"content":"next"}))
        })
    }
}

#[tokio::test]
async fn cancelled_turn_without_boundary_retires_before_writing_another_prompt() {
    for negotiate in [false, true] {
        let (host, peer) = tokio::io::duplex(16 * 1024);
        let mut client = Client::connected(host, Limits::default());
        let mut setup = setup();
        setup.profile.ordered_prompt_boundary = negotiate;
        let (started, seen) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(peer);
            let mut read = BufReader::new(read);
            handshake(
                &mut read,
                &mut write,
                &json!({"owlagent":{"orderedPromptBoundary":negotiate}}),
            )
            .await;
            let first = recv(&mut read).await;
            assert_eq!(first["method"], "session/prompt");
            started.send(()).unwrap();
            assert_eq!(recv(&mut read).await["method"], "session/cancel");
            send(
                &mut write,
                &reply(first["id"].clone(), json!({"stopReason":"cancelled"})),
            )
            .await;
            assert!(
                crate::rpc_stdio::read_frame(&mut read, 64 * 1024)
                    .await
                    .is_err(),
                "a second prompt was sent across an ambiguous boundary"
            );
        });
        client.open(setup).await.unwrap();
        let (tx, _rx) = mpsc::channel(4);
        let cancel = CancellationToken::new();
        let (controls, _) = PromptControls::new(cancel.clone());
        let (result, ()) = tokio::join!(client.prompt(prompt(tx.clone()), controls), async {
            seen.await.unwrap();
            cancel.cancel();
        });
        assert_eq!(result, Ok(StopReason::Cancelled));
        let (controls, _) = PromptControls::new(CancellationToken::new());
        assert_eq!(
            client.prompt(prompt(tx), controls).await,
            Err(AcpError::Unknown)
        );
        client.close().await.unwrap();
        peer.await.unwrap();
    }
}

struct NoDispatch;
impl ToolDispatcher for NoDispatch {
    fn dispatch(&self, _: DispatchTool) -> BoxFuture<'_, Result<Value, CallbackError>> {
        panic!("unadmitted route dispatched")
    }
}

#[tokio::test]
async fn bridge_alias_collision_and_withheld_route_do_not_dispatch() {
    let long = "x".repeat(55);
    let tool = |name: String, identity: &str| ToolSpec {
        name,
        identity: identity.into(),
        description: "fixture".into(),
        input_schema: json!({"type":"object"}),
    };
    let short = alias(&long);
    assert_eq!(short.len(), 45);
    assert!(matches!(
        Bridge::new(vec![tool(long.clone(), "a"), tool(short.clone(), "b")]),
        Err(BridgeError::AliasCollision)
    ));
    let bridge = Bridge::new(vec![tool(long, "a")]).unwrap();
    let scope = CallbackScope {
        incarnation: Uuid::new_v4(),
        session_id: "root".into(),
        prompt_request: 3,
        scope_id: Uuid::new_v4(),
    };
    bridge
        .activate(scope.clone(), Vec::new(), Arc::new(NoDispatch))
        .unwrap();
    assert_eq!(bridge.list(Some(&scope)), []);
    let call = |name| ToolCall {
        name,
        arguments: json!({}),
        metadata: Value::Null,
    };
    assert_eq!(
        bridge.call(&scope, call(short)).await.unwrap()["isError"],
        true
    );
    assert_eq!(
        bridge.call(&scope, call("missing".into())).await,
        Err(CallbackError::InvalidParameters)
    );
    let mut child = scope.clone();
    child.session_id = "child".into();
    assert_eq!(
        bridge.call(&child, call("missing".into())).await,
        Err(CallbackError::Denied)
    );
}

struct TerminalHost {
    command: &'static str,
    cwd: String,
    waiting: Arc<tokio::sync::Notify>,
    controls: Arc<Mutex<Vec<(Action, Value)>>>,
}

impl environment::EnvironmentHost for TerminalHost {
    fn permission(&self, _: Callback) -> BoxFuture<'_, Option<String>> {
        Box::pin(async { None })
    }

    fn peer_path_style(&self, _: &CallbackScope) -> crate::environment::PathStyle {
        crate::environment::PathStyle::Windows
    }

    fn map_path(
        &self,
        _: &CallbackScope,
        use_: environment::PathUse,
        path: &str,
    ) -> Option<crate::environment::EnvironmentFileRef> {
        (use_ == environment::PathUse::Terminal && path == "C:/work").then(|| {
            crate::environment::EnvironmentFileRef {
                alias: "work".into(),
                path: self.cwd.clone(),
            }
        })
    }

    fn terminal_command(&self, callback: &Callback) -> Option<String> {
        Some(
            callback.params["command"]
                .as_str()
                .unwrap_or(self.command)
                .into(),
        )
    }

    fn authorize<'a>(
        &'a self,
        authorization: environment::Authorization<'a>,
    ) -> BoxFuture<'a, Option<environment::Permit>> {
        Box::pin(async move {
            if authorization.callback.method == "terminal/wait_for_exit"
                && let Some(milliseconds) = authorization.operands["parameters"]["wait_ms"].as_u64()
                && milliseconds > 0
            {
                assert!(milliseconds <= 500);
                self.waiting.notify_one();
            }
            if matches!(authorization.action, Action::Kill | Action::Release) {
                self.controls
                    .lock()
                    .unwrap()
                    .push((authorization.action, authorization.operands.clone()));
            }
            Some(environment::Permit {
                operation: owlagent_core::OperationId::new(uuid::Uuid::new_v4().to_string()),
                current: Arc::new(|| true),
            })
        })
    }

    fn settle(
        &self,
        _: owlagent_core::OperationId,
        disposition: owlagent_core::EffectDisposition,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            assert!(matches!(
                disposition,
                owlagent_core::EffectDisposition::Terminal { .. }
            ));
        })
    }
}

fn terminal_fixture(
    source: Arc<dyn EnvironmentSource>,
    host: TerminalHost,
) -> (EnvironmentSession, environment::EnvironmentCallbacks) {
    let descriptor = source.descriptor();
    let mount = EnvironmentMount {
        alias: "work".into(),
        working_directory: None,
        ceiling: descriptor.actions,
        binding: EnvironmentBinding {
            target: descriptor.target,
            configuration_revision: "v1".into(),
            authority_revision: "v1".into(),
            authority: Arc::new(|_| true),
        },
        source,
    };
    let session = MountCatalog::new([mount], None).unwrap().open_session();
    let callbacks = environment::EnvironmentCallbacks::new(session.environment(), Arc::new(host));
    (session, callbacks)
}

fn terminal_scope() -> CallbackScope {
    CallbackScope {
        incarnation: uuid::Uuid::new_v4(),
        session_id: "root".into(),
        prompt_request: 1,
        scope_id: uuid::Uuid::new_v4(),
    }
}

fn terminal_callback(scope: &CallbackScope, method: &str, params: Value) -> Callback {
    Callback {
        scope: scope.clone(),
        request_id: json!(method),
        method: method.into(),
        params,
        admissions: CancellationToken::new(),
    }
}

#[cfg(unix)]
#[tokio::test]
async fn long_terminal_pages_both_streams_and_waits_for_incomplete_utf8() {
    use crate::environment::direct_local::{LocalEnvironmentSource, NativeShell};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let root_str = root.to_str().unwrap();
    let source = Arc::new(
        LocalEnvironmentSource::new(
            root_str,
            root_str,
            Some(NativeShell {
                executable: PathBuf::from("/bin/sh"),
                argv: vec!["-c".into()],
            }),
        )
        .unwrap(),
    );
    let waiting = Arc::new(Notify::new());
    let (session, callbacks) = terminal_fixture(
        source,
        TerminalHost {
            cwd: root_str.into(),
            command: concat!(
                "head -c 9000 /dev/zero | tr '\\000' x; printf '\\342\\202'; printf ini >&2; ",
                "while [ ! -e continue ]; do sleep .05; done; ",
                "printf '\\254end'; head -c 9000 /dev/zero | tr '\\000' y >&2; printf done >&2",
            ),
            waiting: waiting.clone(),
            controls: Arc::default(),
        },
    );
    let scope = terminal_scope();
    let callback = |method, params| terminal_callback(&scope, method, params);
    tokio::time::timeout(Duration::from_secs(10), async {
        let started = std::time::Instant::now();
        let created = callbacks.dispatch(callback("terminal/create", json!({"cwd":r"C:\work\.","outputByteLimit":10000}))).await.unwrap();
        assert!(started.elapsed() >= Duration::from_secs(2));
        let terminal = json!({"terminalId":created["terminalId"]});
        let first = callbacks.dispatch(callback("terminal/output", terminal.clone())).await.unwrap();
        assert_eq!(first, json!({"output":format!("{}ini", "x".repeat(9000)), "truncated":false, "exitStatus":null}));
        assert_eq!(callbacks.dispatch(callback("terminal/output", terminal.clone())).await.unwrap(), first);
        let (exit, ()) = tokio::join!(
            callbacks.dispatch(callback("terminal/wait_for_exit", terminal.clone())),
            async {
                // Only complete the character once ACP offers a bounded wait at the old cursor.
                waiting.notified().await;
                std::fs::write(root.join("continue"), b"").unwrap();
            },
        );
        let exit = exit.unwrap();
        assert_eq!(exit["exitCode"], 0);
        let complete = callbacks.dispatch(callback("terminal/output", terminal)).await.unwrap();
        assert_eq!(complete["output"], format!("{}€endini{}done", "x".repeat(987), "y".repeat(9000)));
        assert_eq!(complete["truncated"], true);
        assert_eq!(complete["exitStatus"], exit);
        callbacks.finish(&scope).await.unwrap();
    }).await.unwrap();
    assert_eq!(
        session
            .close(tokio::time::Instant::now() + Duration::from_secs(2))
            .await,
        [],
    );
}

#[derive(Clone)]
struct SettledTerminal {
    // Match Envd's two foreground cases: an observation with no pages when the
    // wait budget expired, or a retained EOF that falls short of produced bytes.
    truncated: bool,
    waits: Arc<Mutex<Vec<(u64, u64, Duration)>>>,
    controls: Arc<Mutex<Vec<(Action, String)>>>,
}

impl EnvironmentSource for SettledTerminal {
    fn descriptor(&self) -> EnvironmentDescriptor {
        EnvironmentDescriptor {
            target: TargetEvidence {
                namespace: "test".into(),
                target: "terminal".into(),
                generation: "1".into(),
            },
            style: PathStyle::Posix,
            root: "/native".into(),
            cwd: "/native".into(),
            actions: [Action::Shell, Action::Wait, Action::Kill, Action::Release].into(),
            shell_egress: EgressPolicy::Unrestricted,
            hard_deadline: false,
        }
    }

    fn validate_state(
        &self,
        _: &EnvironmentBinding,
        _: Option<&PortableState>,
    ) -> crate::environment::Result<()> {
        Ok(())
    }

    fn ensure_ready(
        &self,
        _: Option<PortableState>,
        _: CancellationToken,
    ) -> BoxFuture<'_, crate::environment::Result<Box<dyn EnvironmentConnector>>> {
        Box::pin(async { Ok(Box::new(self.clone()) as Box<dyn EnvironmentConnector>) })
    }
}

impl EnvironmentConnector for SettledTerminal {
    fn open(
        self: Box<Self>,
        _: CancellationToken,
    ) -> BoxFuture<'static, crate::environment::Result<Box<dyn EnvironmentExecution>>> {
        Box::pin(async move { Ok(self as Box<dyn EnvironmentExecution>) })
    }
}

fn eof_page(text: &str, offset: u64, observed_end: u64) -> OutputPage {
    let next_offset = offset + text.len() as u64;
    OutputPage {
        requested_offset: offset,
        start_offset: offset,
        next_offset,
        retained_start: 0,
        observed_end,
        omitted_before_bytes: 0,
        decode_gap_bytes: 0,
        observation_closed: true,
        content_complete: next_offset == observed_end,
        eof: true,
        text: text.into(),
    }
}

fn settled_result(process: Option<String>, pages: Option<[OutputPage; 2]>) -> ProcessResult {
    let (stdout, stderr) = pages.map_or((None, None), |[out, err]| (Some(out), Some(err)));
    ProcessResult {
        process,
        accepted: true,
        observation: Some(ProcessObservation {
            exit: Some(NativeExit {
                success: true,
                code: Some(0),
                signal: None,
                signal_name: None,
                phase: Some("exited".into()),
                termination_reason: None,
            }),
            stdout,
            stderr,
            stdin_open: false,
            settled: true,
            child_reaped: true,
            process_tree_cleanup: ProcessTreeCleanup::Verified,
        }),
    }
}

impl EnvironmentExecution for SettledTerminal {
    fn descriptor(&self) -> EnvironmentDescriptor {
        EnvironmentSource::descriptor(self)
    }

    fn shell(
        &self,
        request: ShellRequest,
        _: CancellationToken,
    ) -> BoxFuture<'_, crate::environment::Result<ProcessResult>> {
        let pages = self
            .truncated
            .then(|| [eof_page("out", 0, 8), eof_page("err", 0, 3)]);
        Box::pin(async { Ok(settled_result(Some(request.command), pages)) })
    }

    fn process(
        &self,
        control: ProcessControl,
        _: CancellationToken,
    ) -> BoxFuture<'_, crate::environment::Result<ProcessResult>> {
        let pages = match control.operation {
            ProcessOperation::Wait {
                stdout_offset,
                stderr_offset,
                wait,
                ..
            } => {
                assert_eq!(control.process, "retained");
                self.waits
                    .lock()
                    .unwrap()
                    .push((stdout_offset, stderr_offset, wait));
                Some(if self.truncated {
                    [eof_page("", 3, 8), eof_page("", 3, 3)]
                } else {
                    [eof_page("out", 0, 3), eof_page("err", 0, 3)]
                })
            }
            ProcessOperation::Kill | ProcessOperation::Release => {
                let action = if matches!(control.operation, ProcessOperation::Kill) {
                    Action::Kill
                } else {
                    Action::Release
                };
                self.controls
                    .lock()
                    .unwrap()
                    .push((action, control.process));
                None
            }
            other => panic!("unexpected process operation {other:?}"),
        };
        Box::pin(async { Ok(settled_result(None, pages)) })
    }
}

#[tokio::test]
async fn terminal_controls_authorize_exact_run_local_process_references() {
    let projections = Arc::new(Mutex::new(Vec::new()));
    let dispatched = Arc::new(Mutex::new(Vec::new()));
    let cwd = "/native/work";
    let (session, callbacks) = terminal_fixture(
        Arc::new(SettledTerminal {
            truncated: false,
            waits: Arc::default(),
            controls: dispatched.clone(),
        }),
        TerminalHost {
            cwd: cwd.into(),
            command: "unused",
            waiting: Arc::default(),
            controls: projections.clone(),
        },
    );
    let scope = terminal_scope();
    let run = |method, params| callbacks.dispatch(terminal_callback(&scope, method, params));
    let mut terminals = Vec::new();
    for native in ["native-first", "native-second"] {
        let created = run("terminal/create", json!({"cwd":"C:/work","command":native}))
            .await
            .unwrap();
        let id = created["terminalId"].as_str().unwrap();
        let reference = callbacks.terminal_process(id).unwrap();
        assert!(reference.starts_with("process-"));
        terminals.push((json!({"terminalId":id}), reference, native));
    }
    assert_ne!(terminals[0].1, terminals[1].1);

    let order = [
        ("terminal/kill", Action::Kill, 1),
        ("terminal/kill", Action::Kill, 0),
        ("terminal/release", Action::Release, 0),
        ("terminal/release", Action::Release, 1),
    ];
    let mut expected_projections = Vec::new();
    let mut expected_dispatch = Vec::new();
    for (method, action, index) in order {
        let (params, reference, native) = &terminals[index];
        assert_eq!(run(method, params.clone()).await.unwrap(), json!({}));
        expected_projections.push((
            action,
            json!({
                "roles":[{"action":action,"alias":"work","path":null,"cwd":cwd}],
                "parameters":{"process_id":reference},
            }),
        ));
        expected_dispatch.push((action, (*native).into()));
    }
    assert_eq!(*projections.lock().unwrap(), expected_projections);
    assert_eq!(*dispatched.lock().unwrap(), expected_dispatch);
    callbacks.finish(&scope).await.unwrap();
    assert_eq!(
        session
            .close(tokio::time::Instant::now() + Duration::from_secs(2))
            .await,
        [],
    );
}

#[tokio::test]
async fn truncated_eof_can_stop_before_the_observed_end() {
    settled_output(true, "terminal/output").await;
}

#[tokio::test]
async fn settled_terminal_with_retained_handle_still_fetches_missing_pages() {
    for first in ["terminal/output", "terminal/wait_for_exit"] {
        settled_output(false, first).await;
    }
}

async fn settled_output(truncated: bool, first: &str) {
    let waits = Arc::new(Mutex::new(Vec::new()));
    let (session, callbacks) = terminal_fixture(
        Arc::new(SettledTerminal {
            truncated,
            waits: waits.clone(),
            controls: Arc::default(),
        }),
        TerminalHost {
            cwd: "/native".into(),
            command: "retained",
            waiting: Arc::default(),
            controls: Arc::default(),
        },
    );
    let scope = terminal_scope();
    let run = |method, params| callbacks.dispatch(terminal_callback(&scope, method, params));
    let peer_cwd = "C:/work";
    let created = run("terminal/create", json!({"cwd":peer_cwd}))
        .await
        .unwrap();
    let params = json!({"terminalId":created["terminalId"]});
    let exit = json!({"exitCode":0,"signal":null});
    let page = json!({"output":"outerr","truncated":truncated,"exitStatus":exit});
    let first_result = run(first, params.clone()).await.unwrap();
    assert_eq!(
        first_result,
        if first == "terminal/output" {
            page.clone()
        } else {
            exit.clone()
        }
    );
    assert_eq!(
        run("terminal/wait_for_exit", params.clone()).await.unwrap(),
        exit
    );
    assert_eq!(run("terminal/output", params).await.unwrap(), page);
    let offset = if truncated { 3 } else { 0 };
    assert_eq!(*waits.lock().unwrap(), [(offset, offset, Duration::ZERO)]);
    callbacks.finish(&scope).await.unwrap();
    assert_eq!(
        session
            .close(tokio::time::Instant::now() + Duration::from_secs(2))
            .await,
        []
    );
}

#[tokio::test]
async fn config_options_restore_and_absorb_root_updates_while_idle_and_streaming() {
    let (host, peer) = tokio::io::duplex(16 * 1024);
    let mut client = Client::connected(host, Limits::default());
    let mut setup = setup();
    setup.existing = Some(Association {
        key: setup.key.clone(),
        session_id: "root".into(),
    });
    let peer = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(peer);
        let mut read = BufReader::new(read);
        let hello = recv(&mut read).await;
        send(&mut write, &reply(hello["id"].clone(), json!({"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"resume":{}}}}))).await;
        let resume = recv(&mut read).await;
        assert_eq!(resume["method"], "session/resume");
        assert_eq!(resume["params"]["sessionId"], "root");
        send(&mut write, &reply(resume["id"].clone(), json!({"configOptions":[{"id":"reasoning","type":"select","currentValue":null,"options":[]}]}))).await;
        let change = recv(&mut read).await;
        assert_eq!(change["method"], "session/set_config_option");
        assert_eq!(
            change["params"],
            json!({"sessionId":"root","configId":"reasoning","value":"high"})
        );
        send(&mut write, &reply(change["id"].clone(), json!({"configOptions":[{"id":"reasoning","type":"select","currentValue":"high","options":[]}]}))).await;
        let prompt = recv(&mut read).await;
        assert_eq!(prompt["method"], "session/prompt");
        for update in [
            json!({"sessionUpdate":"config_option_update","configOptions":[{"id":"reasoning","type":"select","currentValue":null,"options":[]}]}),
            json!({"sessionUpdate":"compaction_update","status":"completed"}),
        ] {
            send(&mut write, &json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"root","update":update}})).await;
        }
        send(
            &mut write,
            &reply(prompt["id"].clone(), json!({"stopReason":"end_turn"})),
        )
        .await;
    });
    client.open(setup).await.unwrap();
    assert_eq!(client.config_options()[0]["currentValue"], "");
    assert_eq!(
        client
            .set_config_option("reasoning", ConfigValue::Select("high".into()))
            .await
            .unwrap()[0]["currentValue"],
        "high"
    );
    let (observations, _events) = mpsc::channel(4);
    let (controls, _steer) = PromptControls::new(CancellationToken::new());
    client.prompt(prompt(observations), controls).await.unwrap();
    assert_eq!(client.config_options()[0]["currentValue"], "");
    assert!(client.take_context_reset());
    assert!(!client.take_context_reset());
    peer.await.unwrap();
}

#[tokio::test]
async fn legacy_config_options_restore_mode_and_model_on_load() {
    let (host, peer) = tokio::io::duplex(16 * 1024);
    let mut client = Client::connected(host, Limits::default());
    let mut setup = setup();
    setup.existing = Some(Association {
        key: setup.key.clone(),
        session_id: "root".into(),
    });
    let peer = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(peer);
        let mut read = BufReader::new(read);
        let hello = recv(&mut read).await;
        send(
            &mut write,
            &reply(
                hello["id"].clone(),
                json!({"protocolVersion":1,"agentCapabilities":{"loadSession":true}}),
            ),
        )
        .await;
        let load = recv(&mut read).await;
        assert_eq!(load["method"], "session/load");
        send(&mut write, &json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"root","update":{"sessionUpdate":"current_model_update","currentModelId":"observed"}}})).await;
        send(&mut write, &reply(load["id"].clone(), json!({"modes":{"currentModeId":"plan","availableModes":[{"id":"plan","name":"Plan"}]},"models":{"currentModelId":"cached","availableModels":[{"modelId":"cached","name":"Cached"}]}}))).await;
        for (method, field, value) in [
            ("session/set_mode", "modeId", "act"),
            ("session/set_model", "modelId", "new"),
        ] {
            let change = recv(&mut read).await;
            assert_eq!(change["method"], method);
            assert_eq!(change["params"][field], value);
            send(&mut write, &reply(change["id"].clone(), json!({}))).await;
        }
    });
    client.open(setup).await.unwrap();
    assert_eq!(client.config_options()[0]["currentValue"], "plan");
    assert_eq!(client.config_options()[1]["currentValue"], "observed");
    client.set_mode("act").await.unwrap();
    client
        .set_config_option("model", ConfigValue::Select("new".into()))
        .await
        .unwrap();
    assert_eq!(client.config_options()[0]["currentValue"], "act");
    assert_eq!(client.config_options()[1]["currentValue"], "new");
    peer.await.unwrap();
}

#[tokio::test]
async fn prompt_preflight_checks_the_exact_frame_without_sending_or_reserving_it() {
    let (host, peer) = tokio::io::duplex(4096);
    let mut client = Client::connected(host, Limits::default());
    let text = vec![json!({"type":"text","text":"bounded\n\\text"})];
    assert!(matches!(client.check_prompt(&text), Err(AcpError::Setup)));
    let peer_task = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(peer);
        let mut read = BufReader::new(read);
        handshake(&mut read, &mut write, &json!({})).await;
        let frame = recv(&mut read).await;
        assert_eq!(frame["method"], "session/prompt");
        assert_eq!(frame["id"], 3);
        send(
            &mut write,
            &reply(frame["id"].clone(), json!({"stopReason":"end_turn"})),
        )
        .await;
    });
    client.open(setup()).await.unwrap();
    assert!(matches!(
        client.check_prompt(&[json!({"type":"image","data":"AA==","mimeType":"image/png"})]),
        Err(AcpError::Unsupported)
    ));
    let frame = request(
        3,
        "session/prompt",
        json!({"sessionId":"root","prompt":text}),
    );
    let len = serde_json::to_vec(&frame).unwrap().len();
    client.transport.max_frame = len - 1;
    assert!(matches!(
        client.check_prompt(&text),
        Err(AcpError::Protocol)
    ));
    client.transport.max_frame = len;
    client.check_prompt(&text).unwrap();
    let (observations, _receive) = mpsc::channel(1);
    let (controls, _) = PromptControls::new(CancellationToken::new());
    let mut call = prompt(observations);
    call.content = text.clone();
    assert_eq!(
        client.prompt(call, controls).await.unwrap(),
        StopReason::EndTurn
    );
    peer_task.await.unwrap();
    client.retired = true;
    assert!(matches!(client.check_prompt(&text), Err(AcpError::Unknown)));
}
