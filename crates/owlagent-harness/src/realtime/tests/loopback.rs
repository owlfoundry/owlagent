use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use owlagent_core::{
    Content, EffectDisposition, ErrorKind, InputId, InputKey, InputSource, ModelUsageSource,
    ProviderOrigin, SafeFailure,
};
use owlagent_model::{
    CancellationToken, ModelCapabilities, ModelFuture, ModelProfile, ModelRoute,
    NewGenerationReason, Support,
    adapters::{EndpointPolicy, StaticApiKey, TransportLimits},
    realtime::CodexLiveModel,
    testing::ScriptedModel,
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, oneshot},
    time::{advance, timeout},
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

use crate::{
    HarnessBuilder,
    capability::{Capability, CapabilityId},
    composition::{ModelCostPolicy, OutputContract},
    environment::desktop::DesktopFrame,
    failure,
    realtime::{
        ComputerBatch, DesktopController, DesktopMode, LiveDesktopConfig, LiveHandle, LiveSession,
        OverlayItem, OverlayUpdate, Point,
    },
    run::{
        AgentContext, AttemptFacts, ContextContribution, HarnessRunEvent, HarnessRunResult,
        InstructionBlock, ModelRequestFacts, ModelResponseFacts, RunBindings, RunDisposition,
        RunIdentity, RunInput, RunOverrides, RunUse, StepFacts,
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
    configure: impl FnOnce(HarnessBuilder) -> HarnessBuilder,
    bind: impl FnOnce(RunBindings<'static>, Arc<TestExecution>) -> RunBindings<'static>,
) -> (TestHost, CancellationToken, LiveSession<String>) {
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
            media_bytes: Support::Yes,
            image_mime: Some(["image/jpeg".into()].into()),
            ..ModelCapabilities::default()
        },
    };
    let model = CodexLiveModel::bind(
        profile.clone(),
        &format!("ws://{}/realtime", listener.local_addr().unwrap()),
        &EndpointPolicy {
            allow_loopback_cleartext: true,
            ..EndpointPolicy::default()
        },
        TransportLimits {
            deadline: LIMIT,
            ..TransportLimits::default()
        },
        Arc::new(StaticApiKey::new("fixture-key").unwrap()),
    )
    .unwrap();
    let execution = Arc::new(TestExecution::default());
    let host = TestHost::new(Arc::new(
        ScriptedModel::from_steps([]).with_profile(profile),
    ))
    .with_execution(execution.clone(), true);
    let agent = configure(
        HarnessBuilder::new("realtime-loopback")
            .default_dependencies(|| ())
            .output(OutputContract::text())
            .cost_policy(ModelCostPolicy::Disabled)
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                ..ToolPermissions::default()
            }),
    )
    .build()
    .unwrap();
    let (bindings, cancellation) = host.bindings();
    let session = agent.live(
        (),
        RunInput {
            key: InputKey {
                source: InputSource::new("loopback"),
                input_id: InputId::new("input"),
            },
            content: vec![Content::Text("begin".into())],
        },
        bind(bindings, execution),
        RunOverrides::default(),
        Arc::new(model),
        Some(desktop),
    );
    (host, cancellation, session)
}

fn write_tool(invoked: Arc<AtomicUsize>) -> Tool<()> {
    Tool::<()>::standalone(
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

async fn terminal(mut session: LiveSession<String>) -> HarnessRunResult<String> {
    let mut terminal = None;
    while let Some(event) = timeout(Duration::from_secs(30), session.next())
        .await
        .unwrap()
    {
        if let HarnessRunEvent::Result(event) = event {
            assert!(terminal.replace(event.result).is_none());
        }
    }
    terminal.expect("exactly one terminal result")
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
    assert!(terminal.output.is_none());
}

struct NativeSession {
    peer: Peer,
    handle: LiveHandle,
    desktop: DesktopController,
    cancel: CancellationToken,
    terminal: tokio::task::JoinHandle<HarnessRunResult<String>>,
    native: Arc<Native>,
    frames: tokio::sync::mpsc::Sender<DesktopFrame>,
}

impl NativeSession {
    async fn new(
        configure: impl FnOnce(HarnessBuilder) -> HarnessBuilder,
        bind: impl FnOnce(RunBindings<'static>, Arc<TestExecution>) -> RunBindings<'static>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let NativeFixture {
            provider,
            frames,
            share,
            catalog,
        } = NativeFixture::new();
        let (_, cancel, session) = live_with(
            &listener,
            LiveDesktopConfig::new(DesktopMode::Control).native_share(share, Arc::new(|_, _| true)),
            configure,
            move |bindings, execution| bind(bindings.with_environment(catalog).0, execution),
        );
        let handle = session.handle();
        let desktop = handle.desktop().unwrap();
        let terminal = tokio::spawn(terminal(session));
        let (peer, config) = handshake(&listener).await;
        assert!(names(&config).any(|name| name == "computer_batch"));
        handle.ready().await.unwrap();
        Self {
            peer,
            handle,
            desktop,
            cancel,
            terminal,
            native: provider,
            frames,
        }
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
        eventually(|| self.desktop.response_basis().1.is_some()).await;
    }

    async fn propose(&mut self, tag: &str, batch: &Value) {
        begin(&self.handle, &mut self.peer, tag).await;
        call(&mut self.peer, tag, "computer_batch", batch).await;
    }

    async fn done(&mut self, tag: &str) -> String {
        finish_named(&mut self.peer, tag).await;
        result(&mut self.peer, tag).await
    }

    async fn close(self) -> HarnessRunResult<String> {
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

fn clicks(count: usize) -> Value {
    json!({"observation_id":"live", "steps": vec![json!({"type":"click","at":{"x":500,"y":500}}); count]})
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
        live.propose("old", &clicks(1)).await;
        live.native.geometry.lock().unwrap().origin[0] += 120;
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
    live.propose("old", &clicks(1)).await;
    live.native.geometry.lock().unwrap().origin[0] += 120;
    live.frame(2).await;
    live.native.geometry.lock().unwrap().origin[0] -= 120;
    live.frame(3).await;
    assert!(live.done("old").await.contains("stale_mount"));
    assert!(live.native.dispatched.lock().unwrap().is_empty());
    live.propose("current", &clicks(1)).await;
    live.frame(4).await;
    assert!(live.done("current").await.contains("\"completed_steps\":1"));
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

async fn wait_report(desktop: &DesktopController) -> ComputerBatch {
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
async fn peer_eof_fences_the_remaining_steps_before_draining_native_cleanup() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    let target = live.desktop.target();
    let mut overlays = live.desktop.subscribe_overlays(Arc::new(|_| true));
    live.desktop
        .overlay()
        .overlay_set(target, overlay_point())
        .unwrap();
    assert_eq!(overlays.changed().await.unwrap().items.len(), 1);
    // Step 1 completes, then step 2 enters the provider but has not committed a send.
    live.native.hold_before_step.store(2, SeqCst);
    live.propose("batch", &clicks(4)).await;
    finish_named(&mut live.peer, "batch").await;
    reached(&live.native.before_step).await;
    drop(live.peer);
    assert_eq!(
        timeout(LIMIT, overlays.changed())
            .await
            .unwrap()
            .unwrap()
            .items,
        []
    );
    assert_eq!(
        live.desktop.overlay().overlay_set(target, overlay_point()),
        Err(crate::realtime::DesktopError::Closed)
    );
    live.native.release.add_permits(1);
    let report = wait_report(&live.desktop).await;
    assert_eq!(
        (
            report.completed_steps,
            report.stopped_before_step,
            report.uncertain_step,
            report.input_cleanup_complete
        ),
        (1, Some(1), None, true)
    );
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5)]);
    assert_eq!(live.native.cleanups.load(SeqCst), 1);
    assert_eq!(live.native.step_attempts.load(SeqCst), 2);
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
    ) -> ModelFuture<'a, Result<GateDecision, SafeFailure>> {
        self.intents.lock().unwrap().push(intent.clone());
        self.execution.before_effect(intent)
    }

    fn record<'a>(
        &'a self,
        intent: &'a EffectIntent,
        evidence: EffectEvidence,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.execution.record(intent, evidence)
    }

    fn reconcile<'a>(
        &'a self,
        caller: &'a RunIdentity,
        intent: &'a EffectIntent,
    ) -> ModelFuture<'a, Result<EffectEvidence, SafeFailure>> {
        self.execution.reconcile(caller, intent)
    }
}

#[tokio::test]
async fn exact_native_effect_authority_reaches_observe_and_each_input_permit() {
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
                            method: "computer_batch",
                            target,
                            execution: None,
                        } => {
                            assert_eq!(target.surface, "tool/native/computer_batch");
                            assert_eq!(target.provider.as_deref(), Some("test"));
                            assert_eq!(target.device.as_deref(), Some("desktop"));
                            assert_eq!(target.generation.as_deref(), Some("execution"));
                            assert!(target.session.as_deref().unwrap().ends_with(":main"));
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
            live.native.hold_before_step.store(2, SeqCst);
            &live.native.before_step
        };
        begin(&live.handle, &mut live.peer, "effect").await;
        call(&mut live.peer, "effect", "computer_batch", &clicks(4)).await;
        finish_named(&mut live.peer, "effect").await;
        reached(wait).await;
        {
            let intents = intents.lock().unwrap();
            assert_eq!(intents.len(), 1);
            let effect = &intents[0].effect;
            let proof = &effect.operands["desktop"];
            assert!(
                effect
                    .target
                    .session
                    .as_ref()
                    .unwrap()
                    .starts_with(proof["mount"].as_str().unwrap())
            );
            assert!(proof["execution_sequence"].is_number());
            assert_eq!(proof["display"], "main");
            assert_eq!(proof["origin"], json!([-500, 10]));
            assert_eq!(proof["extent"], json!([2000, 1000]));
            assert_eq!(proof["image_size"], json!([20, 10]));
            assert_eq!(effect.operands["batch"], clicks(4));
        }
        allowed.store(false, SeqCst);
        live.native.release.add_permits(1);
        let output = result(&mut live.peer, "effect").await;
        assert!(output.contains("desktop_denied"), "{output}");
        let report = wait_report(&live.desktop).await;
        let expected = usize::from(!during_observe);
        assert_eq!(report.completed_steps, expected);
        assert_eq!(report.stopped_before_step, Some(expected));
        assert_eq!(live.native.dispatched.lock().unwrap().len(), expected);
        assert_eq!(live.native.cleanups.load(SeqCst), expected);
        live.close().await;
    }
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
    live.propose("lost-owner", &clicks(2)).await;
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
async fn native_cleanup_outlives_the_cancelled_execution_owners_drain_deadline() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    live.native.hold.store(true, SeqCst);
    live.native.hold_cleanup.store(true, SeqCst);
    live.propose("drain", &clicks(4)).await;
    finish_named(&mut live.peer, "drain").await;
    reached(&live.native.first).await;
    tokio::time::pause(); // Keep the actual WebSocket handshake and first write off virtual time.
    live.cancel.cancel();
    tokio::task::yield_now().await;
    advance(Duration::from_secs(2)).await; // Past OWNER_DRAIN; before the native step timeout.
    eventually(|| live.handle.close_evidence().is_some()).await;
    assert!(live.desktop.input_reports().borrow().is_none());
    assert_eq!(live.native.cleanups.load(SeqCst), 0);
    advance(Duration::from_secs(10)).await;
    eventually(|| live.native.cleanups.load(SeqCst) == 1).await;
    assert!(live.desktop.input_reports().borrow().is_none());
    advance(Duration::from_secs(10)).await;
    let report = wait_report(&live.desktop).await;
    assert_eq!(
        (
            report.completed_steps,
            report.stopped_before_step,
            report.uncertain_step,
            report.input_cleanup_complete,
            report.reason
        ),
        (0, Some(1), Some(0), false, Some("desktop_input_unknown"))
    );
    assert_eq!(*live.native.dispatched.lock().unwrap(), [(10, 5)]);
    assert_eq!(live.native.cleanups.load(SeqCst), 1);
    live.terminal.await.unwrap();
    assert_eq!(live.native.cleanups.load(SeqCst), 1);
}

#[tokio::test]
async fn corrected_tool_parameters_settle_the_exact_call_and_allow_the_next_response() {
    let mut live = NativeSession::new(|builder| builder, |bindings, _| bindings).await;
    live.frame(1).await;
    live.propose(
        "invalid",
        &json!({"observation_id":"live","steps":[{"type":"click"}]}),
    )
    .await;
    let correction: Value = serde_json::from_str(&live.done("invalid").await).unwrap();
    assert_eq!(
        correction["retry_prompt"]["call"]["ordinal"], 0,
        "{correction}"
    );
    assert!(live.native.dispatched.lock().unwrap().is_empty());
    live.propose("corrected", &clicks(1)).await;
    assert!(
        live.done("corrected")
            .await
            .contains("\"completed_steps\":1")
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
    fn record(&self, event: &'static str) -> ModelFuture<'_, Result<(), SafeFailure>> {
        self.events.lock().unwrap().push(event);
        Box::pin(async { Ok(()) })
    }
}

impl Capability for RoundHooks {
    fn id(&self) -> &CapabilityId {
        &self.id
    }

    fn prepare_tools<'a>(
        &'a self,
        _: AgentContext<'a>,
        step: &'a StepFacts,
    ) -> ModelFuture<'a, Result<Vec<Toolset>, SafeFailure>> {
        Box::pin(async {
            assert_eq!(self.events.lock().unwrap().last(), Some(&"step enter"));
            Ok(if step.ordinal == 0 {
                vec![Toolset::default().tool(write_tool(self.invoked.clone()))]
            } else {
                Vec::new()
            })
        })
    }

    fn prepare_context<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a StepFacts,
    ) -> ModelFuture<'a, Result<ContextContribution, SafeFailure>> {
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

    fn on_step_enter<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a StepFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.record("step enter")
    }
    fn on_step_exit<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a StepFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.record("step exit")
    }
    fn on_attempt_enter<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a AttemptFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.record("attempt enter")
    }
    fn on_attempt_exit<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a AttemptFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.record("attempt exit")
    }
    fn on_model_request<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a ModelRequestFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
        self.record("request")
    }
    fn on_model_response<'a>(
        &'a self,
        _: AgentContext<'a>,
        _: &'a ModelResponseFacts,
    ) -> ModelFuture<'a, Result<(), SafeFailure>> {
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
        |builder| builder.capability(hooks.clone()),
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
        |builder| builder.capability(hooks.clone()),
        |bindings, _| bindings,
    )
    .await;
    live.frame(1).await;
    live.propose("veto", &clicks(1)).await;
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
        let history = serde_json::to_string(&terminal.await.unwrap().history).unwrap();
        assert!(
            !history.contains("transient-marker") && !history.contains("overlay_set"),
            "{history}"
        );
    }
}

#[cfg(feature = "codeact")]
mod codeact_response {
    use super::*;
    use crate::run::HarnessObservation;
    use crate::{
        capability::codeact::{
            CodeActCallbacks, CodeActCapability, CodeActFault, CodeActLimits, CodeActRequest,
            CodeActRunner, CodeActRuntime, CodeActSession,
        },
        environment::{
            EnvironmentBinding, EnvironmentMount, EnvironmentSource, MountCatalog,
            direct_local::DirectLocal,
        },
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Runtime {
        opened: AtomicUsize,
        running: Notify,
        done: Notify,
        callbacks: Mutex<Option<CodeActCallbacks>>,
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
        ) -> ModelFuture<'static, Result<Value, CodeActFault>> {
            let runtime = self.0.clone();
            Box::pin(async move {
                request.callbacks.store("kept", json!(1)).unwrap();
                *runtime.callbacks.lock().unwrap() = Some(request.callbacks);
                runtime.running.notify_one();
                runtime.done.notified().await;
                Ok(Value::Null)
            })
        }

        fn close(&self) -> ModelFuture<'static, ()> {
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
        let source = Arc::new(DirectLocal::new(root, root, None).unwrap());
        let descriptor = source.descriptor();
        let logical = if cfg!(windows) { "Z:/work" } else { "/work" };
        MountCatalog::new(
            [EnvironmentMount {
                alias: "work".into(),
                logical_root: logical.into(),
                native_root: descriptor.root,
                cwd: logical.into(),
                style: descriptor.style,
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
    ) -> HarnessRunResult<String> {
        loop {
            match session.next().await.unwrap() {
                HarnessRunEvent::Observation {
                    observation: HarnessObservation::UsageReport(_),
                    ..
                } => handle.close(),
                HarnessRunEvent::Result(event) => return event.result,
                HarnessRunEvent::Observation { .. } => (),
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
                    .capability(Arc::new(CodeActCapability::new([CodeActRunner::Program])))
                    .tool_permissions(ToolPermissions {
                        rules: [("tool/native/run_program".into(), PermissionMode::Ask)].into(),
                        ..Default::default()
                    })
            },
            |bindings, _| {
                let (bindings, _) = bindings.with_environment(local_program(&directory));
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
                finish_round(session, &handle),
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
    async fn barge_in_fences_running_codeact_store_and_forget() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runtime = Arc::new(Runtime::default());
        let (_, _, session) = live_with(
            &listener,
            LiveDesktopConfig::new(DesktopMode::Guide),
            |builder| builder.capability(Arc::new(CodeActCapability::new([CodeActRunner::Inline]))),
            |bindings, _| bindings.with_codeact_runtime(Arc::new(Session(runtime.clone()))),
        );
        let handle = session.handle();
        let (outcome, (), ()) = timeout(LIMIT, async {
            tokio::join!(
                finish_round(session, &handle),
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
