use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use owlagent_core::BoxFuture;
use owlagent_core::{
    Content, EffectDisposition, ErrorKind, ModelUsageSource, ProviderOrigin, SafeFailure,
};
use owlagent_model::{
    CancellationToken, ModelBinding, ModelCapabilities, ModelProfile, ModelRoute,
    NewGenerationReason, Support,
    adapters::{EndpointPolicy, StaticApiKey, TransportLimits, openai::realtime::OpenAiRealtime},
    realtime::ReconnectPolicy,
    testing::{ScriptedModel, Step},
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, oneshot},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use crate::{
    AgentBuilder,
    capability::{Capability, CapabilityId},
    composition::OutputContract,
    environment::{
        Action, ComputerCapability,
        desktop::{DesktopFrame, FrameGeometry, NativeGeometry},
    },
    failure,
    realtime::{
        DesktopController, DesktopMode, InputSettlement, LiveDesktopConfig, LiveHandle,
        LiveSession, OverlayItem, OverlayUpdate, Point,
    },
    run::{
        ContextContribution, InstructionBlock, RunBindings, RunDisposition, RunEvent, RunIdentity,
        RunInput, RunResult, RunUse,
    },
    testing::{TestExecution, TestHost},
    tools::{
        EffectEvidence, EffectGate, EffectIntent, GateDecision, PermissionMode, Tool,
        ToolDeclaration, ToolPermissions, Toolset,
    },
};

use super::native::{Native, NativeFixture, jpeg};

const LIMIT: Duration = Duration::from_secs(4);
type Peer = WebSocketStream<TcpStream>;

fn live(listener: &TcpListener, invoked: Arc<AtomicUsize>) -> (TestHost, LiveSession<String>) {
    let (host, _, session) = live_with(
        listener,
        LiveDesktopConfig::new(DesktopMode::Guide),
        |builder| builder.tool(write_tool(invoked)),
        |bindings, _| bindings,
    );
    (host, session)
}

fn live_with(
    listener: &TcpListener,
    desktop: LiveDesktopConfig,
    configure: impl FnOnce(AgentBuilder) -> AgentBuilder,
    bind: impl FnOnce(RunBindings<'static>, Arc<TestExecution>) -> RunBindings<'static>,
) -> (TestHost, CancellationToken, LiveSession<String>) {
    let (host, cancel, session, _) = live_script(listener, desktop, configure, bind, Vec::new());
    (host, cancel, session)
}

fn live_script(
    listener: &TcpListener,
    desktop: LiveDesktopConfig,
    configure: impl FnOnce(AgentBuilder) -> AgentBuilder,
    bind: impl FnOnce(RunBindings<'static>, Arc<TestExecution>) -> RunBindings<'static>,
    review_steps: Vec<Vec<Step>>,
) -> (
    TestHost,
    CancellationToken,
    LiveSession<String>,
    Option<Arc<ScriptedModel>>,
) {
    let (model, profile) = realtime_model(listener);
    let execution = Arc::new(TestExecution::default());
    let script = (!review_steps.is_empty())
        .then(|| Arc::new(ScriptedModel::from_steps(review_steps).with_profile(profile)));
    let bound = model.clone();
    let host = if let Some(script) = &script {
        TestHost::new(script.clone())
    } else {
        TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone()))
    }
    .with_local_network()
    .with_execution(execution.clone(), true);
    let agent = configure(
        AgentBuilder::new("realtime-loopback")
            .default_dependencies(|| ())
            .output(OutputContract::text())
            .unpriced()
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                ..ToolPermissions::default()
            }),
    )
    .build()
    .unwrap();
    let (bindings, cancellation) = host.bindings();
    let session = agent
        .live(RunInput::keyed_text("loopback", "input", "begin"), model)
        .desktop(desktop)
        // These fixtures accept a single socket; peer loss should settle the session.
        .reconnect(ReconnectPolicy { max_per_drop: 0, ..Default::default() })
        .host(bind(bindings, execution));
    (host, cancellation, session, script)
}

fn realtime_model(listener: &TcpListener) -> (Arc<OpenAiRealtime>, ModelProfile) {
    let profile = ModelProfile {
        route: ModelRoute {
            model_id: "live-fixture".into(),
            scope: "loopback".into(),
            dialect: "openai-realtime".into(),
            origin: ProviderOrigin {
                adapter: "openai".into(),
                api_family: "openai-compatible".into(),
                endpoint_or_deployment: "local".into(),
                account: Some("fixture-account".into()),
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities {
            duplex: Support::Yes,
            function_tools: Support::Yes,
            instruction_roles: Some(["system".into(), "developer".into()].into()),
            in_memory: Support::Yes,
            media_bytes: Support::Yes,
            image_mime: Some(["image/jpeg".into()].into()),
            ..ModelCapabilities::default()
        },
    };
    let model = OpenAiRealtime::bind(
        profile.clone(),
        &format!("ws://{}/realtime", listener.local_addr().unwrap()),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
            ..EndpointPolicy::default()
        },
        TransportLimits {
            deadline: LIMIT,
            ..TransportLimits::default()
        },
        Arc::new(StaticApiKey::new("fixture-key").unwrap()),
    )
    .unwrap();
    (Arc::new(model), profile)
}

#[tokio::test]
async fn live_requires_declared_dependencies_before_connecting() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let (model, _) = realtime_model(&listener);
    let bound = model.clone();
    let host = TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone()))
        .with_local_network();
    let agent = AgentBuilder::new("typed-live")
        .deps::<u8>()
        .output(OutputContract::text())
        .build()
        .unwrap();
    let result = agent
        .live("begin", model)
        .overrides(crate::run::RunOverrides::default())
        .host(host.bindings().0)
        .collect()
        .await
        .unwrap();
    let RunDisposition::Failed(failure) = result.outcome.disposition() else {
        panic!("binding must fail before opening the provider connection");
    };
    assert_eq!(failure.code, "run_dependencies_missing");
}

fn write_tool(invoked: Arc<AtomicUsize>) -> Tool<()> {
    Tool::<()>::raw_standalone(
        ToolDeclaration::new(
            "write_entry",
            json!({"type":"object","additionalProperties":false}),
        ),
        Ok::<Value, _>,
        None,
        move |_, _| {
            invoked.fetch_add(1, SeqCst);
            Box::pin(async { Ok(()) })
        },
        |()| Ok(vec![Content::Text("written".into())]),
    )
}

async fn next(peer: &mut Peer) -> Option<Value> {
    loop {
        match timeout(LIMIT, peer.next()).await.unwrap() {
            Some(Ok(Message::Text(text))) => return Some(serde_json::from_str(&text).unwrap()),
            Some(Ok(Message::Close(_)) | Err(_)) | None => return None,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
            other => panic!("unexpected event: {other:?}"),
        }
    }
}

async fn receive(peer: &mut Peer, kind: &str) -> Value {
    let wire = next(peer).await.unwrap();
    assert_eq!(wire["type"], kind);
    wire
}

async fn emit(peer: &mut Peer, wire: Value) {
    peer.send(Message::Text(wire.to_string().into()))
        .await
        .unwrap();
}

async fn setup(listener: &TcpListener) -> (Peer, String) {
    let (peer, config) = handshake(listener).await;
    let tool = config["session"]["tools"][0]["name"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(tool, "write_entry");
    (peer, tool)
}

async fn handshake(listener: &TcpListener) -> (Peer, Value) {
    let (socket, _) = timeout(LIMIT, listener.accept()).await.unwrap().unwrap();
    // Deliver consecutive scripted frames without waiting for a delayed TCP ACK.
    socket.set_nodelay(true).unwrap();
    let mut peer = timeout(LIMIT, accept_async(socket)).await.unwrap().unwrap();
    let config = receive(&mut peer, "session.update").await;
    emit(&mut peer, json!({"type":"session.created","session":{"audio":{"input":{"turn_detection":{"type":"server_vad"}}}}})).await;
    emit(&mut peer, json!({"type":"session.updated","session":{"audio":{"input":{"turn_detection":null,"transcription":null}}}})).await;
    let input = receive(&mut peer, "conversation.item.create").await;
    assert_eq!(input["item"]["content"][0]["text"], "begin");
    emit(
        &mut peer,
        json!({"type":"conversation.item.added","item":input["item"]}),
    )
    .await;
    (peer, config)
}

async fn propose(peer: &mut Peer, tool: &str) {
    let request = receive(peer, "response.create").await;
    emit(peer, json!({"type":"response.created","response":{"id":"provider-response","metadata":request["response"]["metadata"]}})).await;
    emit(peer, json!({"type":"response.output_item.done","response_id":"provider-response","item":{"id":"proposal","type":"function_call","status":"completed","call_id":"call-write","name": tool,"arguments":"{}"}})).await;
}

async fn finish(peer: &mut Peer, status: &str) {
    emit(peer, json!({"type":"response.done","response":{"id":"provider-response","status":status,"usage":{"input_tokens":20,"output_tokens":6}}})).await;
}

async fn terminal(mut session: LiveSession<String>) -> RunResult<String> {
    let mut terminal = None;
    while let Some(event) = timeout(Duration::from_secs(30), session.next())
        .await
        .unwrap()
    {
        if let RunEvent::Result(event) = event {
            assert!(terminal.replace(event.result).is_none());
        }
    }
    terminal.expect("exactly one terminal result")
}

#[tokio::test]
async fn cancelled_live_admission_retains_the_unknown_hold_but_denial_does_not() {
    for deny in [false, true] {
        timeout(LIMIT, async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (model, _) = realtime_model(&listener);
            let bound = model.clone();
            let host = TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone()))
                .with_local_network();
            let (bindings, cancel) = host.checkpoint_bindings();
            if deny {
                host.reject_admission(true);
            } else {
                host.pause_next_admission();
            }
            let agent = AgentBuilder::new("live-admission")
                .unpriced()
                .build()
                .unwrap();
            let live = agent.live("begin", model).host(bindings);
            let handle = live.handle();
            let driver = tokio::spawn(live.collect());
            let (mut peer, _) = handshake(&listener).await;
            handle.ready().await.unwrap();
            let (created, ()) = tokio::join!(handle.create_response(), async {
                if !deny {
                    eventually(|| !host.evidence().admissions.is_empty()).await;
                    cancel.cancel();
                }
            });
            assert!(created.is_err());
            handle.close();
            let result = driver.await.unwrap().unwrap();
            assert!(next(&mut peer).await.is_none());
            assert_eq!(result.usage.requests, 0);
            assert_eq!(result.pending_usage.unfenced.len(), usize::from(!deny));
            if !deny {
                assert_eq!(
                    result.pending_usage.unfenced[0],
                    (host.evidence().admissions[0].binding.clone(), None)
                );
            }
            let cut = result.checkpoint.latest_candidate().unwrap();
            assert_eq!(
                serde_json::to_value(&cut.state().usage).unwrap()["unfenced"],
                json!(result.pending_usage.unfenced)
            );
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn manual_text_survives_checkpoint_and_resume_without_reconnect() {
    use crate::{checkpoint::RestoreRequest, run::RunObservation};
    use owlagent_model::realtime::RealtimeInput;
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (model, _) = realtime_model(&listener);
        let bound = model.clone();
        let host = TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone())).with_local_network();
        let agent = AgentBuilder::new("live-history").output(OutputContract::text()).unpriced().build().unwrap();
        let mut live = agent.live("begin", model.clone())
            .reconnect(ReconnectPolicy { max_per_drop: 0, ..Default::default() })
            .host(host.checkpoint_bindings().0);
        let handle = live.handle();
        let (accepted, mut responses) = tokio::sync::mpsc::channel(2);
        let driver = tokio::spawn(async move {
            while let Some(event) = live.next().await {
                match event {
                    RunEvent::Observation { observation: RunObservation::ModelResponse { accepted: true, .. }, .. } => accepted.send(()).await.unwrap(),
                    RunEvent::Result(result) => return result.result,
                    RunEvent::Observation { .. } => (),
                }
            }
            panic!("missing terminal result")
        });
        let (mut peer, _) = handshake(&listener).await;
        handle.ready().await.unwrap();
        for (id, text) in [("one", "answer-one"), ("two", "answer-two")] {
            if id == "two" {
                handle.send(RealtimeInput::Text("question-two".into())).await.unwrap();
                let item = receive(&mut peer, "conversation.item.create").await;
                assert_eq!(item["item"]["content"][0]["text"], "question-two");
                ack(&mut peer, &item).await;
            }
            begin(&handle, &mut peer, id).await;
            emit(&mut peer, json!({"type":"response.output_text.done","response_id":id,"item_id":id,"content_index":0,"text":text})).await;
            finish_named(&mut peer, id).await;
            responses.recv().await.unwrap();
        }
        handle.close();
        let result = driver.await.unwrap();
        let cut = result.checkpoint.latest_candidate().unwrap();
        let messages = serde_json::to_string(&cut.state().history.messages).unwrap();
        assert_eq!(messages.matches("question-two").count(), 1);
        assert!(messages.find("answer-one").unwrap() < messages.find("question-two").unwrap());
        assert!(messages.find("question-two").unwrap() < messages.find("answer-two").unwrap());
        let next = agent.resume_live(RestoreRequest::new(cut.clone()), model)
            .host(host.successor_bindings(&cut).unwrap().0);
        let handle = next.handle();
        let driver = tokio::spawn(next.collect());
        let (mut peer, _) = handshake(&listener).await;
        for (role, text) in [("assistant", "answer-one"), ("user", "question-two"), ("assistant", "answer-two")] {
            let item = receive(&mut peer, "conversation.item.create").await;
            assert_eq!(item["item"]["role"], role);
            assert_eq!(item["item"]["content"][0]["text"], text);
            ack(&mut peer, &item).await;
        }
        handle.ready().await.unwrap();
        handle.close();
        driver.await.unwrap().unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn denied_generation_does_not_write_and_lost_tool_ack_never_replays_effect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let invoked = Arc::new(AtomicUsize::new(0));
    let (host, session) = live(&listener, invoked.clone());
    let handle = session.handle();
    let (terminal, (), ()) = tokio::join!(
        terminal(session),
        async {
            handle.ready().await.unwrap();
            host.reject_admission(true);
            assert!(handle.create_response().await.is_err());
            host.reject_admission(false);
            assert!(handle.create_response().await.is_ok());
        },
        async {
            let (mut peer, tool) = setup(&listener).await;
            propose(&mut peer, &tool).await;
            assert_eq!(invoked.load(SeqCst), 0);
            finish(&mut peer, "completed").await;
            let result = receive(&mut peer, "conversation.item.create").await;
            assert_eq!(result["item"]["type"], "function_call_output");
            assert_eq!(result["item"]["call_id"], "call-write");
            assert!(
                result["item"]["output"]
                    .as_str()
                    .unwrap()
                    .contains("written")
            );
            drop(peer);
        }
    );
    assert_eq!(invoked.load(SeqCst), 1);
    assert_eq!(handle.close_evidence().unwrap().unresolved_results.len(), 1);
    assert!(handle.create_response().await.is_err());
    let admissions = host.evidence().admissions;
    assert_eq!(admissions.len(), 2);
    assert!(
        admissions
            .iter()
            .all(|request| request.reason == NewGenerationReason::Realtime)
    );
    assert_eq!(terminal.usage.requests, 1);
    assert_eq!(terminal.usage.tokens.input_tokens, Some(20));
    assert_eq!(terminal.usage_snapshot.records.len(), 1);
    assert_eq!(
        terminal.usage_snapshot.records[0].source,
        ModelUsageSource::Realtime
    );
    assert!(matches!(
        terminal.outcome.disposition(),
        RunDisposition::Failed(_)
    ));
}

#[tokio::test]
async fn create_queued_during_reconnect_delivers_results_on_the_new_socket() {
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (model, _) = realtime_model(&listener);
        let model = Arc::new((*model).clone().fail_create_write());
        let bound = model.clone();
        let host = TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone()))
            .with_local_network()
            .with_execution(Arc::new(TestExecution::default()), true);
        let invoked = Arc::new(AtomicUsize::new(0));
        let agent = AgentBuilder::new("live-retry")
            .unpriced()
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                ..Default::default()
            })
            .tool(write_tool(invoked.clone()))
            .build()
            .unwrap();
        let live = agent.live("begin", model).host(host.bindings().0);
        let handle = live.handle();
        let driver = tokio::spawn(live.collect());
        let (mut first, _) = setup(&listener).await;
        // Make the initial item ACK visible to the owner before injecting the failed write.
        first
            .send(Message::Ping(bytes::Bytes::new()))
            .await
            .unwrap();
        assert!(matches!(first.next().await, Some(Ok(Message::Pong(_)))));
        handle.ready().await.unwrap();
        assert_eq!(
            handle.create_response().await.unwrap_err().code,
            "realtime_write_failed"
        );
        let (created, (mut peer, tool)) =
            tokio::join!(biased; handle.create_response(), setup(&listener));
        created.unwrap();
        propose(&mut peer, &tool).await;
        finish(&mut peer, "completed").await;
        let result = receive(&mut peer, "conversation.item.create").await;
        assert_eq!(result["item"]["call_id"], "call-write");
        assert!(
            result["item"]["output"]
                .as_str()
                .unwrap()
                .contains("written")
        );
        ack(&mut peer, &result).await;
        handle.close();
        driver.await.unwrap().unwrap();
        assert_eq!(invoked.load(SeqCst), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_does_not_deliver_remaining_results_from_the_old_socket() {
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let invoked = Arc::new(AtomicUsize::new(0));
        let (model, _) = realtime_model(&listener);
        let bound = model.clone();
        let host = TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone()))
            .with_local_network()
            .with_execution(Arc::new(TestExecution::default()), true);
        let agent = AgentBuilder::new("live-batch-reconnect")
            .output(OutputContract::text()).unpriced()
            .tool(write_tool(invoked.clone())).build().unwrap();
        let mut session = agent.live(RunInput::keyed_text("loopback", "input", "begin"), model)
            .desktop(LiveDesktopConfig::new(DesktopMode::Control)).host(host.bindings().0);
        let handle = session.handle();
        let desktop = handle.desktop().unwrap();
        let mut mode_changes = desktop.subscribe_mode();
        let mut delivery = handle.subscribe_delivery_unconfirmed();
        let drive = async {
            let mut accepted = 0;
            while let Some(event) = session.next().await {
                match event {
                    RunEvent::Observation { observation: crate::run::RunObservation::ModelResponse { accepted: true, .. }, .. } => {
                        accepted += 1;
                        if accepted == 2 {
                            handle.close();
                        }
                    }
                    RunEvent::Result(result) => return result.result,
                    RunEvent::Observation { .. } => (),
                }
            }
            panic!("missing terminal result")
        };
        let (result, (), ()) = tokio::join!(drive, async {
            handle.ready().await.unwrap();
            handle.create_response().await.unwrap();
            delivery.wait_for(Option::is_some).await.unwrap();
            mode_changes.wait_for(|mode| *mode == DesktopMode::Guide).await.unwrap();
            handle.create_response().await.unwrap();
        }, async {
            let (mut peer, tool) = setup(&listener).await;
            propose(&mut peer, &tool).await;
            emit(&mut peer, json!({"type":"response.output_item.done","response_id":"provider-response","item":{"id":"another-proposal","type":"function_call","status":"completed","call_id":"call-second","name":tool,"arguments":"{}"}})).await;
            finish(&mut peer, "completed").await;
            let first = receive(&mut peer, "conversation.item.create").await;
            assert_eq!(first["item"]["call_id"], "call-write");
            drop(peer);
            let (mut peer, _) = handshake(&listener).await;
            let request = receive(&mut peer, "response.create").await;
            emit(&mut peer, json!({"type":"response.created","response":{"id":"provider-continuation","metadata":request["response"]["metadata"]}})).await;
            emit(&mut peer, json!({"type":"response.output_text.delta","response_id":"provider-continuation","item_id":"message","content_index":0,"delta":"continued"})).await;
            emit(&mut peer, json!({"type":"response.output_text.done","response_id":"provider-continuation","item_id":"message","content_index":0,"text":"continued"})).await;
            finish_named(&mut peer, "provider-continuation").await;
            assert!(next(&mut peer).await.is_none());
        });
        assert_eq!(invoked.load(SeqCst), 2);
        assert_eq!(result.usage.requests, 2);
        assert_eq!(result.outcome.disposition(), &RunDisposition::Completed);
    }).await.unwrap();
}

#[tokio::test]
async fn barge_in_before_response_commit_discards_the_proposed_effect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let invoked = Arc::new(AtomicUsize::new(0));
    let (_, session) = live(&listener, invoked.clone());
    let handle = session.handle();
    let (proposed, observed) = oneshot::channel();
    let (terminal, (), ()) = tokio::join!(
        terminal(session),
        async {
            handle.ready().await.unwrap();
            let response = handle.create_response().await.unwrap();
            observed.await.unwrap();
            handle.interrupt(response, None).await.unwrap();
            handle.close();
        },
        async {
            let (mut peer, tool) = setup(&listener).await;
            propose(&mut peer, &tool).await;
            proposed.send(()).unwrap();
            let cancel = receive(&mut peer, "response.cancel").await;
            assert_eq!(cancel["response_id"], "provider-response");
            finish(&mut peer, "cancelled").await;
            assert!(next(&mut peer).await.is_none());
        }
    );
    assert_eq!(invoked.load(SeqCst), 0);
    assert_eq!(terminal.usage.requests, 1);
    assert_eq!(terminal.usage.tokens.output_tokens, Some(6));
    assert_eq!(terminal.outcome.disposition(), &RunDisposition::Completed);
    let incomplete = terminal.into_output().unwrap_err();
    assert!(matches!(
        incomplete.result().view(),
        crate::run::RunResultView::Completed(None)
    ));
    assert!(incomplete.failure().is_none());
}

struct NativeSession {
    peer: Peer,
    handle: LiveHandle,
    desktop: DesktopController,
    cancel: CancellationToken,
    terminal: tokio::task::JoinHandle<RunResult<String>>,
    native: Arc<Native>,
    frames: tokio::sync::mpsc::Sender<DesktopFrame>,
}

impl NativeSession {
    async fn new(
        configure: impl FnOnce(AgentBuilder) -> AgentBuilder,
        bind: impl FnOnce(RunBindings<'static>, Arc<TestExecution>) -> RunBindings<'static>,
    ) -> Self {
        Self::new_with_script(configure, bind, Vec::new()).await.0
    }

    async fn new_with_script(
        configure: impl FnOnce(AgentBuilder) -> AgentBuilder,
        bind: impl FnOnce(RunBindings<'static>, Arc<TestExecution>) -> RunBindings<'static>,
        review_steps: Vec<Vec<Step>>,
    ) -> (Self, Option<Arc<ScriptedModel>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let NativeFixture {
            provider,
            frames,
            share,
            catalog,
        } = NativeFixture::new();
        let (_, cancel, session, script) = live_script(
            &listener,
            LiveDesktopConfig::new(DesktopMode::Control).native_share(share, Arc::new(|_, _| true)),
            |builder| configure(builder.capability_arc(Arc::new(ComputerCapability::default()))),
            move |bindings, execution| bind(bindings.with_mounts(catalog), execution),
            review_steps,
        );
        let handle = session.handle();
        let desktop = handle.desktop().unwrap();
        let terminal = tokio::spawn(terminal(session));
        let (peer, config) = handshake(&listener).await;
        assert!(names(&config).any(|name| name == "computer_click"));
        handle.ready().await.unwrap();
        (
            Self {
                peer,
                handle,
                desktop,
                cancel,
                terminal,
                native: provider,
                frames,
            },
            script,
        )
    }

    async fn frame(&mut self, marker: u8) {
        let geometry = self.native.geometry.lock().unwrap().clone();
        self.frames
            .send(DesktopFrame {
                jpeg: jpeg(marker),
                geometry,
            })
            .await
            .unwrap();
        ack_image(&mut self.peer).await;
        // Peer writes are not acceptance. Wait for the harness's acknowledged trusted basis.
        eventually(|| {
            self.desktop
                .scope()
                .check(Action::ComputerClick, true)
                .is_ok()
        })
        .await;
    }

    async fn propose(&mut self, tag: &str, arguments: &Value) {
        begin(&self.handle, &mut self.peer, tag).await;
        call(&mut self.peer, tag, "computer_click", arguments).await;
    }

    async fn done(&mut self, tag: &str) -> String {
        finish_named(&mut self.peer, tag).await;
        result(&mut self.peer, tag).await
    }

    async fn close(self) -> RunResult<String> {
        self.handle.close();
        self.terminal.await.unwrap()
    }
}

fn names(config: &Value) -> impl Iterator<Item = &str> {
    config["session"]["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|tool| tool["name"].as_str().unwrap())
}

async fn eventually(predicate: impl Fn() -> bool) {
    timeout(LIMIT, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("condition reached");
}

async fn ack_image(peer: &mut Peer) {
    let input = receive(peer, "conversation.item.create").await;
    assert_eq!(input["item"]["content"][0]["type"], "input_image");
    ack(peer, &input).await;
}

async fn ack(peer: &mut Peer, wire: &Value) {
    emit(
        peer,
        json!({"type":"conversation.item.added","item":wire["item"]}),
    )
    .await;
}

async fn begin(handle: &LiveHandle, peer: &mut Peer, tag: &str) {
    let (admitted, request) =
        tokio::join!(handle.create_response(), receive(peer, "response.create"));
    admitted.unwrap();
    emit(peer, json!({"type":"response.created","response":{"id":tag,"metadata":request["response"]["metadata"]}})).await;
}

async fn call(peer: &mut Peer, tag: &str, tool: &str, arguments: &Value) {
    emit(
        peer,
        json!({"type":"response.output_item.done","response_id":tag,"item":{
            "id":format!("item-{tag}"),"type":"function_call","status":"completed",
            "call_id":format!("call-{tag}"),"name":tool,"arguments":arguments.to_string()
        }}),
    )
    .await;
}

async fn finish_named(peer: &mut Peer, tag: &str) {
    emit(peer, json!({"type":"response.done","response":{"id":tag,"status":"completed","usage":{"input_tokens":20,"output_tokens":6}}})).await;
}

async fn result(peer: &mut Peer, tag: &str) -> String {
    let output = receive(peer, "conversation.item.create").await;
    assert_eq!(output["item"]["type"], "function_call_output");
    assert_eq!(output["item"]["call_id"], format!("call-{tag}"));
    ack(peer, &output).await;
    output["item"]["output"].as_str().unwrap().to_owned()
}

fn click() -> Value {
    json!({"observation_id":"live","point":{"x":500,"y":500}})
}

fn move_display(native: &Native, offset: i32) {
    let mut geometry = native.geometry.lock().unwrap();
    geometry.evidence = FrameGeometry::Native {
        geometry: NativeGeometry {
            origin: [-500 + offset, 10],
            extent: [2000, 1000],
        },
    };
}

#[tokio::test]
async fn response_cannot_borrow_new_geometry_or_promote_an_untrusted_frame() {
    for trusted in [true, false] {
        let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
        if trusted {
            live.frame(1).await;
        } else {
            live.desktop.offer_frame(jpeg(1), 20, 10).unwrap();
            ack_image(&mut live.peer).await;
        }
        live.propose("old", &click()).await;
        move_display(&live.native, 120);
        live.frame(2).await;
        let failure = live.done("old").await;
        assert!(
            failure.contains(if trusted {
                "stale_mount"
            } else {
                "desktop_frame_required"
            }),
            "{failure}"
        );
        assert_eq!(live.native.step_attempts.load(SeqCst), 0);
        assert!(live.native.dispatched.lock().unwrap().is_empty());
        live.close().await;
    }
}

#[tokio::test]
async fn geometry_epoch_does_not_revive_but_same_geometry_refresh_is_compatible() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    live.propose("old", &click()).await;
    move_display(&live.native, 120);
    live.frame(2).await;
    move_display(&live.native, 0);
    live.frame(3).await;
    assert!(live.done("old").await.contains("stale_mount"));
    assert!(live.native.dispatched.lock().unwrap().is_empty());
    live.propose("current", &click()).await;
    live.frame(4).await;
    assert!(
        live.done("current")
            .await
            .contains("\"input_cleanup_complete\":true")
    );
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5)]);
    live.close().await;
}

fn overlay_point() -> OverlayUpdate {
    OverlayUpdate {
        items: vec![OverlayItem::Point {
            at: Point { x: 500, y: 500 },
        }],
        virtual_cursor: None,
    }
}

async fn reached(barrier: &Semaphore) {
    timeout(LIMIT, barrier.acquire())
        .await
        .expect("provider reached barrier")
        .unwrap()
        .forget();
}

async fn wait_report(desktop: &DesktopController) -> InputSettlement {
    let mut reports = desktop.subscribe_input_reports();
    if let Some(report) = reports.latest() {
        return report;
    }
    timeout(Duration::from_secs(22), reports.changed())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn peer_eof_fences_a_waiting_input_before_its_permit() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    let target = live.desktop.target();
    let mut overlays = live.desktop.subscribe_overlays(Arc::new(|_| true));
    live.desktop.overlay().set(target, overlay_point()).unwrap();
    assert_eq!(overlays.changed().await.unwrap().items.len(), 1);
    live.native.hold_before_step.store(1, SeqCst);
    live.propose("waiting", &click()).await;
    finish_named(&mut live.peer, "waiting").await;
    reached(&live.native.before_step).await;
    // Send an orderly EOF while retaining the read half.
    tokio::io::AsyncWriteExt::shutdown(live.peer.get_mut())
        .await
        .unwrap();
    assert_eq!(
        timeout(LIMIT, overlays.changed())
            .await
            .unwrap()
            .unwrap()
            .items,
        []
    );
    live.native.release.add_permits(1);
    let report = wait_report(&live.desktop).await;
    assert_eq!(report.effect, EffectDisposition::NotDispatched);
    assert!(live.native.dispatched.lock().unwrap().is_empty());
    assert_eq!(live.native.cleanups.load(SeqCst), 0);
    assert!(matches!(
        live.terminal.await.unwrap().outcome.disposition(),
        RunDisposition::Failed(_)
    ));
}

struct RecordingGate {
    execution: Arc<TestExecution>,
    intents: Arc<Mutex<Vec<EffectIntent>>>,
}

impl EffectGate for RecordingGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        self.intents.lock().unwrap().push(intent.clone());
        self.execution.before_effect(intent)
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        self.execution.record(intent, evidence)
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        self.execution.reconcile(caller, intent)
    }
}

#[tokio::test]
async fn exact_native_effect_authority_reaches_observe_and_input_permit() {
    for during_observe in [true, false] {
        let allowed = Arc::new(AtomicBool::new(true));
        let intents = Arc::new(Mutex::new(Vec::<EffectIntent>::new()));
        let mut live = NativeSession::new(|builder| builder, {
            let allowed = allowed.clone();
            let intents = intents.clone();
            move |bindings, execution| {
                TestHost::authorize_bindings(
                    bindings.with_effect_gate(Arc::new(RecordingGate { execution, intents })),
                    Arc::new(move |_, usage| match usage {
                        RunUse::Effect {
                            method: "computer_click",
                            target,
                            execution: None,
                        } => {
                            assert_eq!(target.surface, "tool/computer/computer_click");
                            assert_eq!(target.provider.as_deref(), Some("test"));
                            assert_eq!(target.device.as_deref(), Some("desktop"));
                            assert_eq!(target.generation.as_deref(), Some("execution"));
                            assert_eq!(target.session, None);
                            allowed.load(SeqCst)
                        }
                        _ => true, // Native display and tool grants stay current.
                    }),
                )
            }
        })
        .await;
        live.frame(1).await;
        let wait = if during_observe {
            live.native.hold_observe.store(true, SeqCst);
            &live.native.observing
        } else {
            // Stop inside the second provider call, after dispatch preparation and before commit.
            live.native.hold_before_step.store(1, SeqCst);
            &live.native.before_step
        };
        begin(&live.handle, &mut live.peer, "effect").await;
        call(&mut live.peer, "effect", "computer_click", &click()).await;
        finish_named(&mut live.peer, "effect").await;
        reached(wait).await;
        {
            let intents = intents.lock().unwrap();
            assert_eq!(intents.len(), 1);
            let effect = &intents[0].effect;
            let proof = &effect.operands["desktop"];
            let basis = &proof["basis"];
            assert!(basis["sequence"].is_number());
            assert_eq!(proof["target"], "main");
            assert_eq!(basis["geometry"]["geometry"]["origin"], json!([-500, 10]));
            assert_eq!(basis["geometry"]["geometry"]["extent"], json!([2000, 1000]));
            assert_eq!(basis["image_size"], json!([20, 10]));
            assert_eq!(
                effect.operands["environment"]["parameters"]["point"],
                click()["point"]
            );
        }
        allowed.store(false, SeqCst);
        live.native.release.add_permits(1);
        let output = result(&mut live.peer, "effect").await;
        assert!(output.contains("environment_action_denied"), "{output}");
        assert_eq!(
            wait_report(&live.desktop).await.effect,
            EffectDisposition::NotDispatched
        );
        assert!(live.native.dispatched.lock().unwrap().is_empty());
        assert_eq!(live.native.cleanups.load(SeqCst), 0);
        live.close().await;
    }
}

struct DispatchGate {
    execution: Arc<TestExecution>,
    current: Arc<AtomicBool>,
    expiration: Option<Arc<Mutex<Option<tokio::time::Instant>>>>,
    delay_click: bool,
    click_waiting: Semaphore,
    allow_click: Semaphore,
    typed: AtomicBool,
}

impl DispatchGate {
    fn new(execution: Arc<TestExecution>) -> Self {
        Self {
            execution,
            current: Arc::new(AtomicBool::new(true)),
            expiration: None,
            delay_click: false,
            click_waiting: Semaphore::new(0),
            allow_click: Semaphore::new(0),
            typed: AtomicBool::new(false),
        }
    }
}

impl EffectGate for DispatchGate {
    fn before_effect<'a>(
        &'a self,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<GateDecision, SafeFailure>> {
        Box::pin(async move {
            if intent.effect.method == "computer_click" && self.delay_click {
                self.click_waiting.add_permits(1);
                self.allow_click.acquire().await.unwrap().forget();
            }
            if intent.effect.method == "computer_type_text" {
                self.typed.store(true, SeqCst);
            }
            let reserved = self.execution.before_effect(intent).await?;
            if !matches!(reserved, GateDecision::Permit(_)) {
                return Ok(reserved);
            }
            let until = tokio::time::Instant::now()
                + if self.expiration.is_some() {
                    Duration::from_millis(800)
                } else {
                    LIMIT
                };
            if let Some(expiration) = &self.expiration {
                *expiration.lock().unwrap() = Some(until);
            }
            let current = self.current.clone();
            Ok(GateDecision::Permit(crate::tools::EffectPermit::issue(
                intent.clone(),
                until.into_std(),
                move || current.load(SeqCst),
            )))
        })
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> BoxFuture<'a, Result<(), SafeFailure>> {
        self.execution.record(intent, evidence)
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> BoxFuture<'a, Result<EffectEvidence, SafeFailure>> {
        self.execution.reconcile(caller, intent)
    }
}

#[tokio::test]
async fn provider_wait_preserves_the_inline_decision_and_original_effect_permit() {
    for revoke in ["approval", "gate", "expiry"] {
        let approval = Arc::new(AtomicBool::new(true));
        let current = Arc::new(AtomicBool::new(true));
        let expiration = Arc::new(Mutex::new(None));
        let mut live = NativeSession::new(
            |builder| {
                builder.tool_permissions(ToolPermissions {
                    default: PermissionMode::Allow,
                    rules: [("tool/computer/computer_click".into(), PermissionMode::Ask)].into(),
                })
            },
            |bindings, execution| {
                let mut gate = DispatchGate::new(execution);
                gate.current = current.clone();
                gate.expiration = (revoke == "expiry").then(|| expiration.clone());
                let approval = approval.clone();
                bindings
                    .with_effect_gate(Arc::new(gate))
                    .with_inline_approver(Arc::new(move |_| {
                        let approval = approval.clone();
                        Box::pin(async move {
                            Some(crate::subagents::InlineApproval {
                                decision_ref: "click-approval".into(),
                                current: Arc::new(move || approval.load(SeqCst)),
                            })
                        })
                    }))
            },
        )
        .await;
        live.frame(1).await;
        live.native.hold_before_step.store(1, SeqCst);
        live.propose("fenced", &click()).await;
        finish_named(&mut live.peer, "fenced").await;
        reached(&live.native.before_step).await;
        match revoke {
            "approval" => approval.store(false, SeqCst),
            "gate" => current.store(false, SeqCst),
            _ => {
                let expires = expiration.lock().unwrap().unwrap();
                tokio::time::sleep_until(expires).await;
            }
        }
        live.native.release.add_permits(1);
        let output = result(&mut live.peer, "fenced").await;
        assert!(
            output.contains("environment_action_denied"),
            "{revoke}: {output}"
        );
        assert_eq!(
            wait_report(&live.desktop).await.effect,
            EffectDisposition::NotDispatched
        );
        assert!(live.native.dispatched.lock().unwrap().is_empty());
        assert_eq!(live.native.cleanups.load(SeqCst), 0);
        live.close().await;
    }
}

#[tokio::test]
async fn live_input_fifo_is_reserved_before_the_effect_gate() {
    let execution = Arc::new(TestExecution::default());
    let mut gate = DispatchGate::new(execution);
    gate.delay_click = true;
    let gate = Arc::new(gate);
    let mut live = NativeSession::new(
        |builder| builder,
        |bindings, _| bindings.with_effect_gate(gate.clone()),
    )
    .await;
    live.frame(1).await;
    live.propose("ordered", &click()).await;
    emit(
        &mut live.peer,
        json!({"type":"response.output_item.done","response_id":"ordered","item":{
            "id":"type-item","type":"function_call","status":"completed","call_id":"call-type",
            "name":"computer_type_text","arguments":json!({"text":"after click"}).to_string()
        }}),
    )
    .await;
    finish_named(&mut live.peer, "ordered").await;
    reached(&gate.click_waiting).await;
    assert!(
        timeout(
            Duration::from_millis(75),
            eventually(|| gate.typed.load(SeqCst))
        )
        .await
        .is_err()
    );
    assert!(live.native.dispatched.lock().unwrap().is_empty());
    gate.allow_click.add_permits(1);
    result(&mut live.peer, "ordered").await;
    result(&mut live.peer, "type").await;
    assert_eq!(
        *live.native.dispatched.lock().unwrap(),
        [(10, 5), (u32::MAX, 0)]
    );
    live.close().await;
}

#[tokio::test]
async fn checked_input_cleanup_recovers_control_in_the_same_live_session() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    let previous = live.desktop.scope().revoked;
    live.native.cleanup_failed.store(true, SeqCst);
    live.propose("uncertain", &click()).await;
    assert!(
        live.done("uncertain")
            .await
            .contains("computer_input_frozen")
    );
    let unknown = wait_report(&live.desktop).await;
    assert_eq!(unknown.effect, EffectDisposition::UnknownEffect);
    assert!(!unknown.result.unwrap().input_cleanup_complete);
    assert!(previous.is_cancelled());
    live.desktop.resume_control();
    assert!(
        live.desktop
            .scope()
            .check(Action::ComputerClick, true)
            .is_err()
    );

    live.native.cleanup_failed.store(false, SeqCst);
    live.desktop.reconcile_input();
    live.desktop.resume_control();
    assert!(
        live.desktop
            .scope()
            .check(Action::ComputerClick, true)
            .is_err()
    );
    live.frame(2).await;
    live.propose("resumed", &click()).await;
    assert!(
        live.done("resumed")
            .await
            .contains("input_cleanup_complete")
    );
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5), (10, 5)]);
    assert_eq!(
        live.close().await.outcome.disposition(),
        &RunDisposition::Completed
    );
}

#[tokio::test]
async fn desktop_supplement_requires_the_original_share_and_current_observe_grant() {
    for revoke_grant in [true, false] {
        let entered = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let mut live = NativeSession::new(
            |builder| {
                let mut declaration = ToolDeclaration::new(
                    "wait_for_host",
                    json!({"type":"object","additionalProperties":false}),
                );
                // This boundary drains the prior screenshot call before the tool starts.
                declaration.ordering = crate::tools::OrderingPolicy::BatchSequential;
                let (entered, release) = (entered.clone(), release.clone());
                builder.tool(Tool::<()>::raw_standalone(
                    declaration,
                    Ok::<Value, _>,
                    None,
                    move |_, _| {
                        let (entered, release) = (entered.clone(), release.clone());
                        Box::pin(async move {
                            entered.add_permits(1);
                            release.acquire().await.unwrap().forget();
                            Ok(())
                        })
                    },
                    |()| Ok(vec![Content::Text("released".into())]),
                ))
            },
            |bindings, _| bindings,
        )
        .await;
        begin(&live.handle, &mut live.peer, "capture").await;
        call(&mut live.peer, "capture", "computer_observe", &json!({})).await;
        emit(
            &mut live.peer,
            json!({"type":"response.output_item.done","response_id":"capture","item":{
                "id":"wait-item","type":"function_call","status":"completed","call_id":"call-wait",
                "name":"wait_for_host","arguments":"{}"
            }}),
        )
        .await;
        finish_named(&mut live.peer, "capture").await;
        reached(&entered).await;
        if revoke_grant {
            live.native.observe_current.store(false, SeqCst);
        } else {
            live.desktop.select_share(None);
        }
        release.add_permits(1);

        // RunUse::Model and the response fence stayed current, so the JSON arrives.
        // The separate visual item must not leave the adapter, and neither may replay.
        let output = receive(&mut live.peer, "conversation.item.create").await;
        assert_eq!(output["item"]["type"], "function_call_output");
        assert_eq!(output["item"]["call_id"], "call-capture");
        assert!(
            output["item"]["output"]
                .as_str()
                .unwrap()
                .contains("screenshot")
        );
        let mut delivery = live.handle.subscribe_delivery_unconfirmed();
        let report =
            tokio::time::timeout(Duration::from_secs(2), delivery.wait_for(Option::is_some))
                .await
                .unwrap()
                .unwrap()
                .clone();
        // The revoked supplement was not sent. This single-socket fixture can still
        // close on the provider's result error, independently of delivery reporting.
        assert!(report.unwrap().supplement_item_id.is_none());
        while let Some(frame) = next(&mut live.peer).await {
            assert_ne!(
                frame["item"]["type"], "message",
                "revoked visual supplement escaped"
            );
        }
        let terminal = live.terminal.await.unwrap();
        assert!(
            !matches!(terminal.outcome.disposition(), RunDisposition::Failed(error) if error.code == "realtime_result_unknown")
        );
    }
}

#[tokio::test]
async fn accessibility_review_redacts_exact_operands_and_readback_requires_current_inspect() {
    use owlagent_core::{CallDisposition, ToolReturnPart};
    use owlagent_model::{FinishReason, PartKind, PartValue, ProviderEvent};

    let low_risk = |_| {
        vec![
            Step::Emit(ProviderEvent::PartStart {
                id: 1,
                kind: PartKind::Text,
            }),
            Step::Emit(ProviderEvent::PartEnd {
                id: 1,
                value: Some(PartValue::Text(r#"{"risk":"low"}"#.into())),
            }),
            Step::Emit(ProviderEvent::Finished {
                reason: FinishReason::Stop,
                safe_detail: None,
            }),
        ]
    };
    let (mut live, script) = NativeSession::new_with_script(
        |builder| {
            builder.tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                rules: [
                    ("tool/computer/computer_ax".into(), PermissionMode::Review),
                    (
                        "tool/computer/computer_press_keys".into(),
                        PermissionMode::Review,
                    ),
                ]
                .into(),
            })
        },
        |bindings, _| bindings.with_model_reviewer(crate::tools::ModelToolReviewer::default()),
        (0..4).map(low_risk).collect(),
    )
    .await;
    begin(&live.handle, &mut live.peer, "keys").await;
    call(
        &mut live.peer,
        "keys",
        "computer_press_keys",
        &json!({"keys":["control", "a"]}),
    )
    .await;
    assert!(live.done("keys").await.contains("input_cleanup_complete"));
    begin(&live.handle, &mut live.peer, "roots").await;
    call(
        &mut live.peer,
        "roots",
        "computer_accessibility_roots",
        &json!({}),
    )
    .await;
    let roots = live.done("roots").await;
    let roots: ToolReturnPart = serde_json::from_str(&roots).unwrap();
    let Content::Structured { value, .. } = &roots.content[0] else {
        panic!("expected roots")
    };
    let reference = value["roots"][0].as_str().unwrap().to_owned();
    let private = "private-éxact";
    for (tag, readback, revoke) in [
        ("unrequested", false, false),
        ("inspected", true, false),
        ("revoked", true, true),
    ] {
        live.native.revoke_inspect_after_input.store(revoke, SeqCst);
        begin(&live.handle, &mut live.peer, tag).await;
        call(&mut live.peer, tag, "computer_ax", &json!({"ref":reference,"readback":readback,"request":{"op":"value_string_set","value":private}})).await;
        let reply = live.done(tag).await;
        let reply: ToolReturnPart = serde_json::from_str(&reply).unwrap();
        assert_eq!(
            reply.disposition,
            CallDisposition::Returned,
            "{tag}: {reply:?}"
        );
        let Content::Structured { value, .. } = &reply.content[0] else {
            panic!("expected mutation receipt")
        };
        assert_eq!(value["receipt"], "original mutation");
        if readback && !revoke {
            assert_eq!(value["observation"]["node"].as_str().unwrap().len(), 36);
        } else {
            assert!(value["observation"].is_null());
        }
    }
    let observed = live.native.accessibility.lock().unwrap().clone();
    assert_eq!(observed.len(), 3);
    assert!(
        observed
            .iter()
            .all(|arguments| arguments["request"]["value"] == private)
    );
    assert_review_operands(&script.unwrap(), private);
    assert_eq!(
        live.close().await.outcome.disposition(),
        &RunDisposition::Completed
    );
}

fn assert_review_operands(script: &ScriptedModel, private: &str) {
    let reviews = script.received();
    assert_eq!(reviews.len(), 4);
    for (index, (request, _)) in reviews.iter().enumerate() {
        let owlagent_core::Message::Request(review) = &request.history().messages[0] else {
            panic!("expected reviewer request")
        };
        let owlagent_core::RequestPart::UserInput { content, .. } = &review.parts[0] else {
            panic!("expected reviewer input")
        };
        let Content::Text(payload) = &content[0] else {
            panic!("expected reviewer JSON")
        };
        assert!(!payload.contains(private));
        let payload: Value = serde_json::from_str(payload).unwrap();
        let parameters = &payload["arguments"]["parameters"];
        if index == 0 {
            assert_eq!(parameters["keys"], json!({"bytes":8,"count":2}));
        } else {
            assert_eq!(
                parameters["request"],
                json!({"op":"value_string_set","value":{"bytes":private.len()}})
            );
        }
    }
}

#[tokio::test]
async fn non_desktop_unknown_effect_cannot_claim_recoverable_input_freeze() {
    let mut live = NativeSession::new(
        |builder| {
            builder.tool(Tool::<()>::raw_standalone(
                ToolDeclaration::new(
                    "unknown_write",
                    json!({"type":"object","additionalProperties":false}),
                ),
                Ok::<Value, _>,
                None,
                |_, _| Box::pin(async { Err::<(), _>(crate::environment::input_frozen_failure()) }),
                |()| Ok(Vec::new()),
            ))
        },
        |bindings, _| bindings,
    )
    .await;
    begin(&live.handle, &mut live.peer, "unknown-write").await;
    call(&mut live.peer, "unknown-write", "unknown_write", &json!({})).await;
    finish_named(&mut live.peer, "unknown-write").await;
    assert!(next(&mut live.peer).await.is_none());
    let terminal = live.terminal.await.unwrap();
    assert!(
        matches!(terminal.outcome.disposition(), RunDisposition::Failed(error) if error.code == "tool_effect_unresolved")
    );
}

#[tokio::test]
async fn native_owner_panic_after_commit_records_unknown_effect() {
    let gate = Arc::new(TestExecution::default());
    let intents = Arc::new(Mutex::new(Vec::new()));
    let mut live = NativeSession::new(|builder| builder, {
        let gate = gate.clone();
        let intents = intents.clone();
        move |bindings, _| {
            bindings.with_effect_gate(Arc::new(RecordingGate {
                execution: gate,
                intents,
            }))
        }
    })
    .await;
    live.frame(1).await;
    live.native.panic_after_commit.store(true, SeqCst);
    live.propose("lost-owner", &click()).await;
    finish_named(&mut live.peer, "lost-owner").await;
    // Ambiguous effects must never be projected as a retryable tool result.
    assert!(next(&mut live.peer).await.is_none());
    let terminal = live.terminal.await.unwrap();
    assert!(
        matches!(terminal.outcome.disposition(), RunDisposition::Failed(error)
        if error.code == "tool_effect_unresolved"),
        "{:?}",
        terminal.outcome.disposition()
    );
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5)]);
    assert_eq!(live.native.step_attempts.load(SeqCst), 1);
    let intent = {
        let intents = intents.lock().unwrap();
        assert_eq!(intents.len(), 1);
        intents[0].clone()
    };
    assert!(gate.events().iter().any(|event| matches!(event,
        crate::testing::ExecutionEvent::Record(operation) if operation == &intent.effect.operation)));
    assert_eq!(
        gate.reconcile(&intent.run, &intent)
            .await
            .unwrap()
            .disposition,
        EffectDisposition::UnknownEffect
    );
}

#[tokio::test]
async fn native_cleanup_remains_owned_after_cancellation() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    live.native.hold.store(true, SeqCst);
    live.native.hold_cleanup.store(true, SeqCst);
    live.propose("drain", &click()).await;
    finish_named(&mut live.peer, "drain").await;
    reached(&live.native.first).await;
    live.cancel.cancel();
    live.native.release.add_permits(1);
    eventually(|| live.native.cleanups.load(SeqCst) == 1).await;
    assert!(live.desktop.subscribe_input_reports().latest().is_none());
    live.native.release.add_permits(1);
    let report = wait_report(&live.desktop).await;
    assert!(report.result.unwrap().input_cleanup_complete);
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5)]);
    live.terminal.await.unwrap();
}

#[tokio::test]
async fn corrected_tool_parameters_settle_the_exact_call_and_allow_the_next_response() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    live.propose(
        "invalid",
        &json!({"observation_id":"live","point":{"x":500}}),
    )
    .await;
    let correction: Value = serde_json::from_str(&live.done("invalid").await).unwrap();
    assert_eq!(correction["call"]["ordinal"], 0, "{correction}");
    assert!(live.native.dispatched.lock().unwrap().is_empty());
    assert!(correction.to_string().contains("point.y"));
    live.propose("corrected", &click()).await;
    assert!(
        live.done("corrected")
            .await
            .contains("\"input_cleanup_complete\":true")
    );
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5)]);
    live.close().await;
}

struct RoundHooks {
    id: CapabilityId,
    reject_response: bool,
    invoked: Arc<AtomicUsize>,
    events: Mutex<Vec<&'static str>>,
}

impl RoundHooks {
    fn record(&self, event: &'static str) -> BoxFuture<'_, Result<(), SafeFailure>> {
        self.events.lock().unwrap().push(event);
        Box::pin(async { Ok(()) })
    }
}

impl Capability for RoundHooks {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn bind(
        self: std::sync::Arc<Self>,
        _: crate::run::BindContext<'_>,
    ) -> Result<crate::capability::Binding, owlagent_core::SafeFailure> {
        Ok(crate::capability::Binding::default().with_hooks(self))
    }
}
impl crate::capability::BoundCapability for RoundHooks {
    fn wraps(&self, _: crate::capability::HookPhase) -> bool {
        false
    }
    fn toolsets(self: std::sync::Arc<Self>) -> Vec<std::sync::Arc<dyn crate::tools::BoundToolset>> {
        vec![self]
    }

    fn context<'a>(
        &'a self,
        _: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, ContextContribution> {
        Box::pin(async {
            Ok(ContextContribution {
                instructions: vec![InstructionBlock {
                    stable_id: "fixture-guidance".into(),
                    placement: crate::run::InstructionPlacement {
                        position: 0,
                        exclusive: false,
                    },
                    role: None,
                    stability: owlagent_model::InstructionStability::Dynamic,
                    text: "Use the fixture safely.".into(),
                    retention: crate::run::ContextRetention::Required,
                }],
                data: Vec::new(),
            })
        })
    }

    fn observe<'a>(
        &'a self,
        _: crate::capability::RunView<'a>,
        fact: &'a crate::capability::RunFact,
    ) -> crate::capability::HookFuture<'a, ()> {
        match fact {
            crate::capability::RunFact::StepStarted(_) => self.record("step enter"),
            crate::capability::RunFact::StepFinished(_) => self.record("step exit"),
            crate::capability::RunFact::AttemptStarted(_) => self.record("attempt enter"),
            crate::capability::RunFact::AttemptFinished(_) => self.record("attempt exit"),
            crate::capability::RunFact::ModelRequest(_) => self.record("request"),
            crate::capability::RunFact::ModelResponse(_) => {
                let recorded = self.record("response");
                Box::pin(async move {
                    recorded.await?;
                    if self.reject_response {
                        return Err(failure(
                            ErrorKind::CapabilityOrLifecycle,
                            "fixture_response_denied",
                            "Fixture veto.",
                        ));
                    }
                    Ok(())
                })
            }
            _ => Box::pin(async { Ok(()) }),
        }
    }
}
impl crate::tools::BoundToolset for RoundHooks {
    fn id(&self) -> &'static str {
        "RoundHooks"
    }
    fn prepare<'a>(
        &'a self,
        context: crate::capability::RunView<'a>,
    ) -> crate::capability::HookFuture<'a, crate::tools::Toolset> {
        Box::pin(async move {
            assert_eq!(self.events.lock().unwrap().last(), Some(&"step enter"));
            Ok(if context.summary().step == 0 {
                Toolset::default().tool(write_tool(self.invoked.clone()))
            } else {
                Toolset::default()
            })
        })
    }
}

#[tokio::test]
async fn second_manual_response_cannot_use_the_previous_rounds_dynamic_tools() {
    let hooks = Arc::new(RoundHooks {
        id: CapabilityId::new("fixture.dynamic"),
        reject_response: false,
        invoked: Arc::default(),
        events: Mutex::default(),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_, _, session) = live_with(
        &listener,
        LiveDesktopConfig::new(DesktopMode::Guide),
        |builder| builder.capability_arc(hooks.clone()),
        |bindings, _| bindings,
    );
    let handle = session.handle();
    let terminal = tokio::spawn(terminal(session));
    let (mut peer, config) = handshake(&listener).await;
    assert!(names(&config).any(|name| name == "write_entry"));
    assert_eq!(config["session"]["instructions"], "Use the fixture safely.");
    begin(&handle, &mut peer, "first").await;
    finish_named(&mut peer, "first").await;
    eventually(|| hooks.events.lock().unwrap().last() == Some(&"step exit")).await;
    let error = handle.create_response().await.unwrap_err();
    assert_eq!(error.code, "realtime_declaration_changed");
    assert!(
        next(&mut peer).await.is_none(),
        "no second response can use the stale declaration"
    );
    assert_eq!(hooks.invoked.load(SeqCst), 0);
    assert_eq!(
        *hooks.events.lock().unwrap(),
        [
            "step enter",
            "attempt enter",
            "request",
            "response",
            "attempt exit",
            "step exit",
            "step enter",
            "step exit"
        ]
    );
    assert!(matches!(
        terminal.await.unwrap().outcome.disposition(),
        RunDisposition::Failed(_)
    ));
}

#[tokio::test]
async fn response_hook_can_veto_native_effects_before_dispatch() {
    let hooks = Arc::new(RoundHooks {
        id: CapabilityId::new("fixture.veto"),
        reject_response: true,
        invoked: Arc::default(),
        events: Mutex::default(),
    });
    let mut live = NativeSession::new(
        |builder| builder.capability_arc(hooks.clone()),
        |bindings, _| bindings,
    )
    .await;
    live.frame(1).await;
    live.propose("veto", &click()).await;
    finish_named(&mut live.peer, "veto").await;
    assert!(next(&mut live.peer).await.is_none());
    assert_eq!(live.native.step_attempts.load(SeqCst), 0);
    assert_eq!(hooks.invoked.load(SeqCst), 0);
    let result = live.terminal.await.unwrap();
    assert!(
        matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "fixture_response_denied")
    );
    assert_eq!(
        *hooks.events.lock().unwrap(),
        [
            "step enter",
            "attempt enter",
            "request",
            "response",
            "attempt exit",
            "step exit"
        ]
    );
}

#[tokio::test]
async fn overlay_uses_native_permission_identity_and_remains_outside_history() {
    for deny in [None, Some("tool/native/*"), Some("tool/native/overlay_set")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_, _, session) = live_with(
            &listener,
            LiveDesktopConfig::new(DesktopMode::Guide),
            |builder| {
                builder.tool_permissions(ToolPermissions {
                    rules: deny
                        .into_iter()
                        .map(|rule| (rule.into(), PermissionMode::Deny))
                        .collect(),
                    default: PermissionMode::Allow,
                })
            },
            |bindings, _| bindings,
        );
        let handle = session.handle();
        let desktop = handle.desktop().unwrap();
        let mut overlays = desktop.subscribe_overlays(Arc::new(|_| true));
        let terminal = tokio::spawn(terminal(session));
        let (mut peer, config) = handshake(&listener).await;
        assert_eq!(
            names(&config).any(|name| name == "overlay_set"),
            deny.is_none()
        );
        begin(&handle, &mut peer, "overlay").await;
        call(
            &mut peer,
            "overlay",
            "overlay_set",
            &json!({"items":[{"type":"label","at":{"x":500,"y":500},"text":"transient-marker"}]}),
        )
        .await;
        if deny.is_none() {
            finish_named(&mut peer, "overlay").await;
            assert!(result(&mut peer, "overlay").await.contains("revision"));
            assert_eq!(overlays.changed().await.unwrap().items.len(), 1);
            handle.close();
        } else {
            assert!(next(&mut peer).await.is_none());
            assert_eq!(overlays.changed().await.unwrap().items, []);
        }
        let history = serde_json::to_string(&terminal.await.unwrap().public_history).unwrap();
        assert!(
            !history.contains("transient-marker") && !history.contains("overlay_set"),
            "{history}"
        );
    }
}

#[cfg(feature = "codeact")]
mod codeact_response {
    use super::*;
    use crate::run::RunObservation;
    use crate::{
        capability::codeact::{
            CodeActCallbacks, CodeActCapability, CodeActFault, CodeActLimits, CodeActRequest,
            CodeActRunner, CodeActRuntime, CodeActSession,
        },
        environment::{
            EnvironmentBinding, EnvironmentMount, EnvironmentSource, MountCatalog,
            direct_local::LocalEnvironmentSource,
        },
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Runtime {
        opened: AtomicUsize,
        running: Notify,
        done: Notify,
        callbacks: Mutex<Option<CodeActCallbacks>>,
        output: Mutex<Value>,
    }
    struct Session(Arc<Runtime>);

    impl CodeActRuntime for Session {
        fn supports(&self, _: CodeActLimits) -> bool {
            true
        }

        fn open(&self, _: CodeActLimits) -> Result<Arc<dyn CodeActSession>, CodeActFault> {
            self.0.opened.fetch_add(1, SeqCst);
            Ok(Arc::new(Self(self.0.clone())))
        }
    }

    impl CodeActSession for Session {
        fn evaluate(
            &self,
            request: CodeActRequest,
        ) -> BoxFuture<'static, Result<Value, CodeActFault>> {
            let runtime = self.0.clone();
            Box::pin(async move {
                request.callbacks.store("kept", json!(1)).unwrap();
                *runtime.callbacks.lock().unwrap() = Some(request.callbacks);
                runtime.running.notify_one();
                runtime.done.notified().await;
                Ok(runtime.output.lock().unwrap().clone())
            })
        }

        fn close(&self) -> BoxFuture<'static, ()> {
            Box::pin(std::future::ready(()))
        }
    }

    async fn propose_codeact(listener: &TcpListener, name: &str, args: Value) -> Peer {
        let (mut peer, config) = handshake(listener).await;
        assert!(
            config["session"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["name"] == name)
        );
        let request = receive(&mut peer, "response.create").await;
        emit(&mut peer, json!({"type":"response.created","response":{"id":"provider-response","metadata":request["response"]["metadata"]}})).await;
        emit(&mut peer, json!({"type":"response.output_item.done","response_id":"provider-response","item":{"id":"proposal","type":"function_call","status":"completed","call_id":"call-codeact","name":name,"arguments":args.to_string()}})).await;
        finish(&mut peer, "completed").await;
        peer
    }

    fn local_program(directory: &tempfile::TempDir) -> MountCatalog {
        std::fs::write(directory.path().join("program"), "[]").unwrap();
        let root = directory.path().to_str().unwrap();
        let source = Arc::new(LocalEnvironmentSource::new(root, root, None).unwrap());
        let descriptor = source.descriptor();
        MountCatalog::new(
            [EnvironmentMount {
                alias: "work".into(),
                working_directory: None,
                ceiling: descriptor.actions,
                binding: EnvironmentBinding {
                    target: descriptor.target,
                    configuration_revision: "initial".into(),
                    authority_revision: "grant".into(),
                    authority: Arc::new(|_| true),
                },
                source,
            }],
            Some("work"),
        )
        .unwrap()
    }

    async fn finish_round(
        mut session: LiveSession<String>,
        handle: &LiveHandle,
    ) -> RunResult<String> {
        loop {
            match session.next().await.unwrap() {
                RunEvent::Observation {
                    observation: RunObservation::UsageReport(_),
                    ..
                } => handle.close(),
                RunEvent::Result(event) => return event.result,
                RunEvent::Observation { .. } => (),
            }
        }
    }

    #[tokio::test]
    async fn barge_in_during_codeact_approval_prevents_file_use_and_vm_open() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let runtime = Arc::new(Runtime::default());
        let approving = Arc::new(Notify::new());
        let approve = Arc::new(Notify::new());
        let file_uses = Arc::new(AtomicUsize::new(0));
        let (_, _, session) = live_with(
            &listener,
            LiveDesktopConfig::new(DesktopMode::Guide),
            |builder| {
                builder
                    .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Program])))
                    .tool_permissions(ToolPermissions {
                        rules: [("tool/native/run_program".into(), PermissionMode::Ask)].into(),
                        ..Default::default()
                    })
            },
            |bindings, _| {
                let (bindings, _) = bindings.bind_mounts(local_program(&directory));
                TestHost::authorize_bindings(
                    bindings,
                    Arc::new({
                        let file_uses = file_uses.clone();
                        move |_, use_| {
                            if let RunUse::Effect {
                                method: "environment.file.stat" | "environment.file.read",
                                ..
                            } = use_
                            {
                                file_uses.fetch_add(1, SeqCst);
                            }
                            true
                        }
                    }),
                )
                .with_codeact_runtime(Arc::new(Session(runtime.clone())))
                .with_codeact_approval(Arc::new({
                    let approving = approving.clone();
                    let approve = approve.clone();
                    move |_| {
                        approving.notify_one();
                        let approve = approve.clone();
                        Box::pin(async move {
                            approve.notified().await;
                            true
                        })
                    }
                }))
            },
        );
        let handle = session.handle();
        let (outcome, (), ()) = timeout(LIMIT, async {
            tokio::join!(
                Box::pin(finish_round(session, &handle)),
                async {
                    handle.ready().await.unwrap();
                    let response = handle.create_response().await.unwrap();
                    approving.notified().await;
                    // The provider already closed its response. The Harness fence is revoked
                    // synchronously even if the transport can no longer interrupt that response.
                    let _ = handle.interrupt(response, None).await;
                    approve.notify_one();
                },
                async {
                    let mut peer =
                        propose_codeact(&listener, "run_program", json!({"path":"program"})).await;
                    assert!(next(&mut peer).await.is_none());
                }
            )
        })
        .await
        .unwrap();
        assert_eq!(outcome.outcome.disposition(), &RunDisposition::Completed);
        assert_eq!(file_uses.load(SeqCst), 0);
        assert_eq!(runtime.opened.load(SeqCst), 0);
    }

    #[tokio::test]
    async fn nested_screenshots_follow_admission_order_and_stay_out_of_vm_media() {
        let runtime = Arc::new(Runtime::default());
        let mut live = NativeSession::new(
            |builder| {
                builder.capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            },
            |bindings, _| bindings.with_codeact_runtime(Arc::new(Session(runtime.clone()))),
        )
        .await;
        timeout(LIMIT, async {
            begin(&live.handle, &mut live.peer, "screenshots").await;
            call(
                &mut live.peer,
                "screenshots",
                "run_code",
                &json!({"code":"[]"}),
            )
            .await;
            finish_named(&mut live.peer, "screenshots").await;
            runtime.running.notified().await;
            let callbacks = runtime.callbacks.lock().unwrap().clone().unwrap();
            live.native.hold_observe.store(true, SeqCst);
            let first = tokio::spawn({
                let callbacks = callbacks.clone();
                async move {
                    callbacks
                        .call("computer_observe".into(), json!({}))
                        .await
                        .unwrap()
                }
            });
            reached(&live.native.observing).await;
            let second = callbacks
                .call("computer_observe".into(), json!({}))
                .await
                .unwrap();
            assert!(!first.is_finished());
            live.native.release.add_permits(1);
            let first = first.await.unwrap();
            let ids = [&first, &second].map(|reply| {
                assert_eq!(reply.as_array().unwrap().len(), 1);
                assert!(!reply.to_string().contains("base64"));
                reply[0]["structured"]["value"]["screenshot"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            });
            assert_ne!(ids[0], ids[1]);
            runtime.done.notify_one();
            let output = result(&mut live.peer, "screenshots").await;
            assert!(!output.contains("base64"));
            let supplement = receive(&mut live.peer, "conversation.item.create").await;
            let parts = supplement["item"]["content"].as_array().unwrap();
            assert_eq!(parts.len(), 5);
            for (i, id) in ids.iter().enumerate() {
                assert_eq!(parts[2 * i + 1]["text"], format!("Tool image ID: {id}"));
                assert_eq!(parts[2 * i + 2]["type"], "input_image");
            }
            ack(&mut live.peer, &supplement).await;
        })
        .await
        .unwrap();
        live.handle.close();
        assert!(next(&mut live.peer).await.is_none());
        assert_eq!(
            live.terminal.await.unwrap().outcome.disposition(),
            &RunDisposition::Completed
        );
    }

    #[tokio::test]
    async fn codeact_output_limit_keeps_effect_ledger_without_replay() {
        use owlagent_core::{CallDisposition, ToolReturnPart};
        let runtime = Arc::new(Runtime {
            output: Mutex::new(json!("x".repeat(180))),
            ..Runtime::default()
        });
        let output_bytes = 256;
        let mut live = NativeSession::new(
            |builder| {
                builder.capability_arc(Arc::new(
                    CodeActCapability::new([CodeActRunner::Inline]).with_limits(CodeActLimits {
                        output_bytes,
                        ..CodeActLimits::default()
                    }),
                ))
            },
            |bindings, _| bindings.with_codeact_runtime(Arc::new(Session(runtime.clone()))),
        )
        .await;
        begin(&live.handle, &mut live.peer, "ledger-limit").await;
        call(
            &mut live.peer,
            "ledger-limit",
            "run_code",
            &json!({"code":"[]"}),
        )
        .await;
        finish_named(&mut live.peer, "ledger-limit").await;
        timeout(LIMIT, runtime.running.notified()).await.unwrap();
        let callbacks = runtime.callbacks.lock().unwrap().clone().unwrap();
        callbacks
            .call("computer_type_text".into(), json!({"text":"once"}))
            .await
            .unwrap();
        runtime.done.notify_one();
        let reply = result(&mut live.peer, "ledger-limit").await;
        let reply: ToolReturnPart = serde_json::from_str(&reply).unwrap();
        assert!(
            matches!(reply.disposition, CallDisposition::Failed(error) if error.code == "codeact_json_limit")
        );
        assert!(
            matches!(&reply.content[..], [Content::Structured { role, .. }] if role == "codeact_started")
        );
        assert!(serde_json::to_vec(&reply.content).unwrap().len() <= output_bytes);
        assert_eq!(*live.native.dispatched.lock().unwrap(), [(u32::MAX, 0)]);
        assert_eq!(
            live.close().await.outcome.disposition(),
            &RunDisposition::Completed
        );
    }

    #[tokio::test]
    async fn pausing_nested_desktop_approval_closes_only_the_runner() {
        let runtime = Arc::new(Runtime::default());
        let approving = Arc::new(Notify::new());
        let mut live = NativeSession::new(
            |builder| {
                builder
                    .capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
                    .tool_permissions(ToolPermissions {
                        default: PermissionMode::Allow,
                        rules: [("tool/computer/computer_click".into(), PermissionMode::Ask)]
                            .into(),
                    })
            },
            |bindings, _| {
                let approving = approving.clone();
                bindings
                    .with_codeact_runtime(Arc::new(Session(runtime.clone())))
                    .with_codeact_approval(Arc::new(move |_| {
                        approving.notify_one();
                        Box::pin(std::future::pending())
                    }))
            },
        )
        .await;
        live.frame(1).await;
        begin(&live.handle, &mut live.peer, "nested-approval").await;
        call(
            &mut live.peer,
            "nested-approval",
            "run_code",
            &json!({"code":"[]"}),
        )
        .await;
        finish_named(&mut live.peer, "nested-approval").await;
        timeout(LIMIT, runtime.running.notified()).await.unwrap();
        let callbacks = runtime.callbacks.lock().unwrap().clone().unwrap();
        callbacks
            .call("computer_type_text".into(), json!({"text":"once"}))
            .await
            .unwrap();
        let attempt =
            tokio::spawn(async move { callbacks.call("computer_click".into(), click()).await });
        timeout(LIMIT, approving.notified()).await.unwrap();
        live.desktop.pause();
        assert!(timeout(LIMIT, attempt).await.unwrap().unwrap().is_err());
        let output = result(&mut live.peer, "nested-approval").await;
        assert!(output.contains("codeact_started"), "{output}");
        assert_eq!(*live.native.dispatched.lock().unwrap(), [(u32::MAX, 0)]);
        live.desktop.resume_control();
        live.frame(2).await;
        begin(&live.handle, &mut live.peer, "next-response").await;
        call(
            &mut live.peer,
            "next-response",
            "computer_type_text",
            &json!({"text":"after pause"}),
        )
        .await;
        assert!(
            live.done("next-response")
                .await
                .contains("input_cleanup_complete")
        );
        assert_eq!(
            *live.native.dispatched.lock().unwrap(),
            [(u32::MAX, 0), (u32::MAX, 0)]
        );
        assert_eq!(
            live.close().await.outcome.disposition(),
            &RunDisposition::Completed
        );
    }

    #[tokio::test]
    async fn barge_in_fences_running_codeact_store_and_forget() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runtime = Arc::new(Runtime::default());
        let (_, _, session) = live_with(
            &listener,
            LiveDesktopConfig::new(DesktopMode::Guide),
            |builder| {
                builder.capability_arc(Arc::new(CodeActCapability::new([CodeActRunner::Inline])))
            },
            |bindings, _| bindings.with_codeact_runtime(Arc::new(Session(runtime.clone()))),
        );
        let handle = session.handle();
        let (outcome, (), ()) = timeout(LIMIT, async {
            tokio::join!(
                Box::pin(finish_round(session, &handle)),
                async {
                    handle.ready().await.unwrap();
                    let response = handle.create_response().await.unwrap();
                    runtime.running.notified().await;
                    let _ = handle.interrupt(response, None).await;
                    let callbacks = runtime.callbacks.lock().unwrap().clone().unwrap();
                    assert!(callbacks.store("late", json!(2)).is_err());
                    assert!(callbacks.forget("kept").is_err());
                    runtime.done.notify_one();
                },
                async {
                    let mut peer =
                        propose_codeact(&listener, "run_code", json!({"code":"[]"})).await;
                    assert!(next(&mut peer).await.is_none());
                }
            )
        })
        .await
        .unwrap();
        let state = outcome
            .outcome
            .state()
            .get(&CapabilityId::new("owlagent.codeact"))
            .unwrap();
        let owlagent_core::BytesValue::Inline(payload) = &state.payload else {
            panic!("inline state")
        };
        assert_eq!(
            serde_json::from_slice::<Value>(payload).unwrap(),
            json!({"kept":1})
        );
    }
}
