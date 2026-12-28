#![cfg(all(feature = "realtime", feature = "testing"))]

use std::{sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use owlagent_core::{ModelUsageSource, PrivateNetworkAccess};
use owlagent_harness::{
    AgentBuilder, RunEvent,
    checkpoint::RestoreRequest,
    composition::OutputContract,
    realtime::{DesktopMode, LiveDesktopConfig},
    run::{
        CompactionOperator, CompactionTarget, EgressPolicy, ModelBinding, PatchStatus,
        RunObservation,
    },
    testing::TestHost,
};
use owlagent_model::{
    FinishReason, PartDelta, PartKind, ProviderEvent, Support,
    adapters::{
        EndpointPolicy, StaticApiKey, TransportLimits,
        google::{
            GoogleDeployment,
            realtime::{GoogleRealtime, GoogleRealtimeOptions},
        },
    },
    testing::{ScriptedModel, Step, fixture_profile},
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

const DEADLINE: Duration = Duration::from_secs(10);
type Peer = WebSocketStream<TcpStream>;

async fn setup(listener: &TcpListener) -> (Peer, Value) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut peer = accept_async(socket).await.unwrap();
    let setup = receive(&mut peer).await;
    send(&mut peer, json!({"setupComplete":{}})).await;
    (peer, setup)
}

async fn send(peer: &mut Peer, value: Value) {
    peer.send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

async fn receive(peer: &mut Peer) -> Value {
    let frame = peer.next().await.unwrap().unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn gemini_live_compacts_a_long_turn_downgrades_and_seeds_a_successor() {
    timeout(DEADLINE, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (host, realtime) = gemini(&listener);
        let detached = Arc::new(ScriptedModel::from_steps([vec![
            Step::Emit(ProviderEvent::PartStart { id: 1, kind: PartKind::Text }),
            Step::Emit(ProviderEvent::PartDelta { id: 1, delta: PartDelta::Text("Retained Gemini summary".into()) }),
            Step::Emit(ProviderEvent::PartEnd { id: 1, value: None }),
            Step::Emit(ProviderEvent::Finished { reason: FinishReason::Stop, safe_detail: None }),
        ]]));
        let operator = CompactionOperator::new(CompactionTarget::new(ModelBinding::new(detached.clone(), EgressPolicy::LocalOnly)), DEADLINE);
        let (folded, fold_seen) = oneshot::channel();
        let (seeded, seed_seen) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, declaration) = setup(&listener).await;
            assert_eq!(declaration["setup"]["model"], "models/gemini-live-fixture");
            assert!(receive(&mut socket).await["realtimeInput"]["activityStart"].is_object());
            assert_eq!(receive(&mut socket).await["realtimeInput"]["text"], "Original task");
            assert!(receive(&mut socket).await["realtimeInput"]["activityEnd"].is_object());
            send(&mut socket, json!({"serverContent": {
                "modelTurn":{"parts":[{"text":"a".repeat(67_000)}]}, "turnComplete": true
            },"usageMetadata":{"promptTokenCount":15,"responseTokenCount":100,"totalTokenCount":115}})).await;
            fold_seen.await.unwrap();
            send(&mut socket, json!({"goAway":{"timeLeft":"1s"}})).await;
            let (mut successor, declaration) = setup(&listener).await;
            assert!(declaration["setup"]["sessionResumption"]["handle"].is_null());
            let seed = receive(&mut successor).await;
            assert_eq!(seed["clientContent"]["turns"][0]["parts"][0]["text"], "Retained Gemini summary");
            seeded.send(()).unwrap();
            let _ = successor.next().await;
            let (mut new_run, _) = setup(&listener).await;
            let seed = receive(&mut new_run).await;
            assert_eq!(seed["clientContent"]["turns"][0]["parts"][0]["text"], "Retained Gemini summary");
            let _ = new_run.next().await;
        });
        let agent = AgentBuilder::new("gemini-live-compaction").output(OutputContract::text()).unpriced().build().unwrap();
        let mut live = agent.live("Original task", realtime.clone()).desktop(LiveDesktopConfig::new(DesktopMode::Control))
            .host(host.checkpoint_bindings().0.with_compaction_operator(operator));
        let handle = live.handle();
        let desktop = handle.desktop().unwrap();
        let mut modes = desktop.subscribe_mode();
        let driver = tokio::spawn(async move {
            let mut folded = Some(folded);
            while let Some(event) = live.next().await {
                match event {
                    RunEvent::Observation { observation: RunObservation::PatchDisposition { disposition: PatchStatus::Applied, .. }, .. } => {
                        if let Some(folded) = folded.take() { folded.send(()).unwrap(); }
                    }
                    RunEvent::Result(result) => return result.result,
                    RunEvent::Observation { .. } => (),
                }
            }
            panic!("terminal result missing")
        });
        if let Err(error) = handle.ready().await {
            panic!("{error:?}; terminal={:?}", driver.await.unwrap().outcome.disposition());
        }
        assert_eq!(desktop.mode(), DesktopMode::Control);
        handle.create_response().await.unwrap();
        seed_seen.await.unwrap();
        assert_eq!(*modes.wait_for(|mode| *mode == DesktopMode::Guide).await.unwrap(), DesktopMode::Guide);
        handle.close();
        let result = driver.await.unwrap();
        assert_eq!(detached.received().len(), 1);
        assert!(result.usage_snapshot.records.iter().any(|record| record.source == ModelUsageSource::Compaction));
        let cut = result.checkpoint.latest_candidate().unwrap();
        assert!(cut.state().history.messages.iter().any(|message| format!("{message:?}").contains("Retained Gemini summary")));
        assert!(!cut.state().history.messages.iter().any(|message| format!("{message:?}").contains(&"a".repeat(500))));
        let follow = agent.live("unused builder input", realtime).resume(RestoreRequest::new(cut.clone()))
            .host(host.successor_bindings(&cut).unwrap().0);
        let follow_handle = follow.handle();
        let follow = tokio::spawn(follow.collect());
        follow_handle.ready().await.unwrap();
        follow_handle.close();
        follow.await.unwrap().unwrap();
        server.await.unwrap();
    }).await.unwrap();
}

fn gemini(listener: &TcpListener) -> (TestHost, Arc<GoogleRealtime>) {
    let mut profile = fixture_profile();
    profile.route.model_id = "gemini-live-fixture".into();
    profile.route.dialect = "google-gla".into();
    profile.route.origin.adapter = "google".into();
    profile.route.origin.api_family = "google-gla".into();
    profile.route.origin.model = Some(profile.route.model_id.clone());
    profile.route.origin.account = Some("fixture".into());
    profile.capabilities.duplex = Support::Yes;
    profile.capabilities.media_bytes = Support::Yes;
    profile.capabilities.function_tools = Support::Yes;
    profile.capabilities.audio_mime = None;
    let realtime = Arc::new(
        GoogleRealtime::bind(
            profile.clone(),
            GoogleDeployment::GenerativeLanguage,
            Some(&format!("ws://{}", listener.local_addr().unwrap())),
            GoogleRealtimeOptions::default(),
            &EndpointPolicy {
                allow_loopback_cleartext: true,
                private_network_access: PrivateNetworkAccess::AllowLocal,
                ..Default::default()
            },
            TransportLimits {
                deadline: DEADLINE,
                ..Default::default()
            },
            Arc::new(
                StaticApiKey::header("x-goog-api-key", "fixture-key")
                    .unwrap()
                    .with_account("fixture"),
            ),
        )
        .unwrap(),
    );
    let primary = Arc::new(ScriptedModel::from_steps([]).with_profile(profile));
    let host = TestHost::new(primary).with_local_network();
    (host, realtime)
}
use owlagent_harness::capability::{
    Binding, BoundCapability, Call, Capability, CapabilityId, HookFuture, RequestView, RunDraft,
    TextEdit,
};
use std::sync::atomic::{AtomicUsize, Ordering};
#[derive(Default)]
struct Pause {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    responses: AtomicUsize,
}
struct Redact(CapabilityId, Arc<AtomicUsize>, Arc<Pause>);
impl Capability for Redact {
    fn id(&self) -> &CapabilityId {
        &self.0
    }
    fn bind(
        self: Arc<Self>,
        _: owlagent_harness::run::BindContext<'_>,
    ) -> Result<Binding, owlagent_core::SafeFailure> {
        Ok(Binding::default().with_hooks(self))
    }
}
impl BoundCapability for Redact {
    fn on_model_response<'a>(
        &'a self,
        _: owlagent_harness::run::AgentContext<'a>,
        _: &'a owlagent_harness::run::ModelResponseFacts,
    ) -> HookFuture<'a, ()> {
        Box::pin(async move {
            if self.2.responses.fetch_add(1, Ordering::SeqCst) == 0 {
                self.2.entered.notify_one();
                self.2.release.notified().await;
            }
            Ok(())
        })
    }
    fn wrap_run<'a>(&'a self, call: Call<'a, RunDraft>) -> HookFuture<'a> {
        Box::pin(async move {
            self.1.fetch_add(1, Ordering::SeqCst);
            let end = call.proceed().await;
            self.1.fetch_add(1, Ordering::SeqCst);
            end
        })
    }
    fn wrap_model<'a>(&'a self, mut call: Call<'a, RequestView>) -> HookFuture<'a> {
        call.input.messages.edits.push(TextEdit {
            message: 0,
            part: 0,
            content: 0,
            expected: "private".into(),
            replacement: "masked".into(),
        });
        call.proceed()
    }
}
#[tokio::test]
async fn gemini_settles_multiple_batches_inside_one_projected_live_turn() {
    use owlagent_harness::{
        testing::TestExecution,
        tools::{PermissionMode, ToolPermissions},
    };
    use owlagent_model::realtime::{RealtimeAudioFormat, ReconnectPolicy};
    timeout(DEADLINE, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (host, realtime) = gemini(&listener);
        let host = host.with_execution(Arc::new(TestExecution::default()), true);
        let pause = Arc::new(Pause::default());
        let peer = pause.clone();
        let server = tokio::spawn(tool_peer(listener, peer));
        let wraps = Arc::new(AtomicUsize::new(0));
        let calls = Arc::new(AtomicUsize::new(0));
        let dispatched = calls.clone();
        let agent = AgentBuilder::new("gemini-tools")
            .unpriced()
            .default_dependencies(|| ())
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                ..Default::default()
            })
            .capability(Redact(CapabilityId::new("redact"), wraps.clone(), pause))
            .tool_no_args("lookup", "Find the answer", move || {
                dispatched.fetch_add(1, Ordering::SeqCst);
                async { "found" }
            })
            .build()
            .unwrap();
        let mut live = agent
            .live("private", realtime)
            .input_audio(RealtimeAudioFormat::Pcm16Mono {
                sample_rate_hz: 16000,
            })
            .reconnect(ReconnectPolicy::default())
            .host(host.checkpoint_bindings().0)
            .with_input_transcription(true);
        let handle = live.handle();
        let close = handle.clone();
        let driver = tokio::spawn(async move {
            let mut responses = 0;
            while let Some(event) = live.next().await {
                match event {
                    RunEvent::Observation {
                        observation: RunObservation::ModelResponse { accepted: true, .. },
                        ..
                    } => {
                        responses += 1;
                        if responses == 4 {
                            close.close();
                        }
                    }
                    RunEvent::Result(result) => return (responses, result.result),
                    RunEvent::Observation { .. } => (),
                }
            }
            panic!("missing result")
        });
        if let Err(e) = handle.ready().await {
            panic!("{e:?} {:?}", driver.await.unwrap().1.outcome.disposition());
        }
        handle.create_response().await.unwrap();
        let (count, result) = driver.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(count, 4, "{:?}", result.outcome.disposition());
        assert_eq!(host.evidence().admissions.len(), 1);
        assert_eq!(host.evidence().settlements.len(), 1);
        assert_eq!(wraps.load(Ordering::SeqCst), 2);
        let history = serde_json::to_string(
            &result
                .checkpoint
                .latest_candidate()
                .unwrap()
                .state()
                .history,
        )
        .unwrap();
        assert!(history.contains("private") && history.contains("done"));
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_rejects_driver_actions_before_opening_the_socket() {
    use owlagent_harness::{capability::builtin::DetectLoopsCapability, run::RunDisposition};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (host, realtime) = gemini(&listener);
    let agent = AgentBuilder::new("unsupported-action")
        .unpriced()
        .default_dependencies(|| ())
        .capability(DetectLoopsCapability::default())
        .build()
        .unwrap();
    let session = agent
        .live("input", realtime)
        .host(host.checkpoint_bindings().0);
    tokio::select! {
        _ = listener.accept() => panic!("connected before checking driver actions"),
        result = timeout(DEADLINE, session.collect()) => {
            let result = result.unwrap().unwrap();
            assert!(matches!(result.outcome.disposition(), RunDisposition::Failed(error) if error.code == "realtime_driver_action_unsupported"), "{:?}", result.outcome.disposition());
        }
    }
}

async fn tool_peer(listener: TcpListener, peer: Arc<Pause>) {
    let (mut socket, declaration) = setup(&listener).await;
    assert!(declaration["setup"]["inputAudioTranscription"].is_object());
    assert!(receive(&mut socket).await["realtimeInput"]["activityStart"].is_object());
    assert_eq!(
        receive(&mut socket).await["realtimeInput"]["text"],
        "masked"
    );
    assert!(receive(&mut socket).await["realtimeInput"]["activityEnd"].is_object());
    send(
        &mut socket,
        json!({"toolCall":{"functionCalls":[{"id":"revoked","name":"lookup","args":{}}]}}),
    )
    .await;
    peer.entered.notified().await;
    send(
        &mut socket,
        json!({"toolCallCancellation":{"ids":["revoked"]}}),
    )
    .await;
    // A pong proves the independent socket owner has processed the cancellation.
    socket
        .send(Message::Ping(bytes::Bytes::new()))
        .await
        .unwrap();
    assert!(matches!(socket.next().await, Some(Ok(Message::Pong(_)))));
    peer.release.notify_one();
    for id in ["first", "second"] {
        send(
            &mut socket,
            json!({"toolCall":{"functionCalls":[{"id":id,"name":"lookup","args":{}}]}}),
        )
        .await;
        let reply = receive(&mut socket).await;
        let result = &reply["toolResponse"]["functionResponses"][0];
        assert_eq!(result["id"], id);
        assert!(result["response"].to_string().contains("found"));
    }
    send(&mut socket,json!({"serverContent":{"modelTurn":{"parts":[{"text":"done"}]},"turnComplete":true},"usageMetadata":{"promptTokenCount":5,"responseTokenCount":2,"totalTokenCount":7}})).await;
    let _ = socket.next().await;
}
