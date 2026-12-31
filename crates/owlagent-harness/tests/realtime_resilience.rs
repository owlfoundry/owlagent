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
        CompactionBinding, CompactionOperator, CompactionTarget, EgressPolicy, ModelBinding,
        PatchStatus, RunObservation,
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
            .host(host.checkpoint_bindings().0.with_compaction(CompactionBinding {
                summary_timeout: Some(DEADLINE), ..Default::default()
            }).with_compaction_operator(operator));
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
        let follow = agent.resume_live(RestoreRequest::new(cut.clone()), realtime)
            .host(host.successor_bindings(&cut).unwrap().0);
        let follow_handle = follow.handle();
        let follow = tokio::spawn(follow.collect());
        follow_handle.ready().await.unwrap();
        follow_handle.close();
        follow.await.unwrap().unwrap();
        server.await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one checkpoint lineage across Graph, Live and Graph"
)]
async fn live_opening_replaces_interrupted_graph_file_memory_projection() {
    use owlagent_core::{
        BytesValue, Content, ErrorKind, InputId, InputKey, InputSource, SafeFailure,
    };
    use owlagent_harness::{
        RunInput,
        capability::{
            MemoryAccess,
            file_memory::{FileMemoryCapability, FileMemoryMount, FileMemoryMounts},
        },
        checkpoint::{BoundaryKind, CheckpointCandidate},
        run::{ModelRecoveryPolicy, RunDisposition},
        testing::{CutFault, TestExecution},
    };
    use owlagent_model::{PartValue, realtime::RealtimeModel as _};
    use owlagent_storage::{
        memory::file::{
            ExpectedFile, FileDependencies, FileMemoryStore, FileMutation, FileMutationOutcome,
            MutationOrigin,
        },
        reference::InMemoryFileStore,
        state::StateBlobStore,
    };

    timeout(
        DEADLINE,
        Box::pin(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (live_host, realtime) = gemini(&listener);
            let live_host = live_host.with_execution(Arc::new(TestExecution::default()), true);
            let model = Arc::new(
                ScriptedModel::from_steps([
                    vec![Step::Emit(ProviderEvent::Interrupted(SafeFailure {
                        kind: ErrorKind::ModelOrTransport,
                        code: "fixture_interruption".into(),
                        message: "Graph transport interrupted after receiving context.".into(),
                        correlation: None,
                        retry_hint: None,
                        effect: None,
                    }))],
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
                    ],
                ])
                .with_profile(realtime.profile().clone()),
            );
            let graph_host = live_host.clone().with_model(model.clone());
            let store = Arc::new(InMemoryFileStore::default());
            let write = |expected, text: &'static str| async {
                let FileMutationOutcome::Applied {
                    entry: Some(entry), ..
                } = store
                    .mutate(
                        MutationOrigin {
                            conversation: "fixture",
                            operation: text,
                        },
                        &FileDependencies::new(),
                        FileMutation::Write {
                            path: "a.md".into(),
                            expected,
                            text: text.into(),
                        },
                    )
                    .await
                    .unwrap()
                else {
                    panic!("file write failed");
                };
                entry.version
            };
            let v1 = write(ExpectedFile::Absent, "graph-memory-v1").await;
            let capabilities = Arc::new(FileMemoryCapability::default());
            let owner = capabilities.owner().clone();
            let mount = || {
                FileMemoryMounts(vec![FileMemoryMount {
                    name: "notes".into(),
                    cursor_key: "fixture".into(),
                    access: MemoryAccess::ReadWrite,
                    always_load: vec!["a.md".into()],
                    store: store.clone(),
                }])
            };
            let agent = AgentBuilder::new("file-memory-graph-live-graph")
                .unpriced()
                .capability_arc(capabilities)
                .output_text()
                .build()
                .unwrap();
            let memory = async |cut: &CheckpointCandidate| -> Value {
                let namespace = cut.state().capabilities.get(&owner).unwrap();
                match &namespace.payload {
                    BytesValue::Inline(bytes) => serde_json::from_slice(bytes).unwrap(),
                    BytesValue::Ref(reference) => {
                        let bytes = graph_host
                            .checkpoints()
                            .blobs()
                            .load(reference)
                            .await
                            .unwrap();
                        serde_json::from_slice(&bytes).unwrap()
                    }
                }
            };
            graph_host
                .checkpoints()
                .fault_next(BoundaryKind::Terminal, CutFault::Decline);
            let interrupted = Box::pin(
                agent
                    .run(RunInput {
                        key: InputKey {
                            source: InputSource::new("memory"),
                            input_id: InputId::new("graph"),
                        },
                        content: vec![Content::Text("Start Graph".into())],
                    })
                    .host(
                        graph_host
                            .checkpoint_bindings()
                            .0
                            .with_erased_capability_input(owner.clone(), mount()),
                    ),
            )
            .await
            .unwrap();
            let diagnostic = interrupted.checkpoint.latest_candidate().unwrap();
            let cut = graph_host
                .checkpoints()
                .head(&diagnostic.state().history.scope)
                .unwrap();
            assert_eq!(
                cut.kind(),
                BoundaryKind::Interrupted,
                "{:?}",
                interrupted.outcome.disposition()
            );
            let frozen = memory(&cut).await;
            assert!(
                frozen["input"]["blocks"]
                    .to_string()
                    .contains("graph-memory-v1"),
                "{frozen}; requests={}, disposition={:?}",
                model.received().len(),
                interrupted.outcome.disposition()
            );
            let v2 = write(ExpectedFile::Version(v1), "live-memory-v2").await;
            let recovery = || ModelRecoveryPolicy {
                verify_effects: Some(Arc::new(|_, evidence| {
                    assert_eq!(
                        evidence.native_effects,
                        [] as [owlagent_model::NativeEffectEvidence; 0]
                    );
                    Box::pin(std::future::ready(Ok(())))
                })),
                ..Default::default()
            };

            let (disconnect, hold) = oneshot::channel();
            let server = tokio::spawn(async move {
                let (mut socket, _) = setup(&listener).await;
                let seed = receive(&mut socket).await.to_string();
                assert!(
                    seed.contains("live-memory-v2") && !seed.contains("graph-memory-v1"),
                    "{seed}"
                );
                hold.await.unwrap();
                socket.close(None).await.unwrap();
            });
            let live = agent
                .resume_live(RestoreRequest::new(cut.clone()), realtime)
                .host(
                    live_host
                        .successor_bindings(&cut)
                        .unwrap()
                        .0
                        .with_erased_capability_input(owner.clone(), mount())
                        .with_model_recovery(recovery()),
                );
            let handle = live.handle();
            let driver = tokio::spawn(live.collect());
            if let Err(error) = handle.ready().await {
                let result = driver.await.unwrap().unwrap();
                panic!(
                    "{error:?}; Live disposition: {:?}",
                    result.outcome.disposition()
                );
            }
            disconnect.send(()).unwrap();
            server.await.unwrap();
            handle.close();
            let live = driver.await.unwrap().unwrap();
            let cut = live.checkpoint.latest_candidate().unwrap();
            let opening = memory(&cut).await;
            let guard = json!({"version":v2});
            assert!(
                opening["input"].is_null() && opening["next_input"].is_null(),
                "{opening}"
            );
            assert_eq!(opening["guards"]["notes"]["active"]["a.md"], guard);
            assert!(opening["cursors"]["notes"].is_string());

            let mut restore = RestoreRequest::new(cut.clone());
            restore.input = Some(RunInput {
                key: InputKey {
                    source: InputSource::new("memory"),
                    input_id: InputId::new("graph-again"),
                },
                content: vec![Content::Text("Continue Graph".into())],
            });
            let restored = Box::pin(
                agent.resume(restore).host(
                    graph_host
                        .successor_bindings(&cut)
                        .unwrap()
                        .0
                        .with_erased_capability_input(owner.clone(), mount())
                        .with_model_recovery(recovery()),
                ),
            )
            .await
            .unwrap();
            assert_eq!(restored.outcome.disposition(), &RunDisposition::Completed);
            let requests = model.received();
            assert_eq!(requests.len(), 2);
            assert!(
                !serde_json::to_string(requests[1].0.history())
                    .unwrap()
                    .contains("graph-memory-v1")
            );
            let restored = memory(&restored.checkpoint.latest_candidate().unwrap()).await;
            assert_eq!(restored["cursors"], opening["cursors"]);
            assert_eq!(restored["guards"]["notes"]["active"]["a.md"], guard);
        }),
    )
    .await
    .unwrap();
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
    let bound = realtime.clone();
    let host = TestHost::from_binding(move || ModelBinding::from_realtime(bound.clone()))
        .with_local_network();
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
    fn observe<'a>(
        &'a self,
        _: owlagent_harness::capability::RunView<'a>,
        fact: &'a owlagent_harness::capability::RunFact,
    ) -> owlagent_harness::capability::HookFuture<'a, ()> {
        if !matches!(
            fact,
            owlagent_harness::capability::RunFact::ModelResponse(_)
        ) {
            return Box::pin(async { Ok(()) });
        }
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
            .input_transcription(true)
            .host(host.checkpoint_bindings().0);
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
    use owlagent_harness::{capability::builtin::HandoffCapability, run::RunDisposition};
    struct HistoryMustNotRun(CapabilityId);
    impl Capability for HistoryMustNotRun {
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
    impl BoundCapability for HistoryMustNotRun {
        fn process_history<'a>(
            &'a self,
            _: owlagent_harness::capability::RunView<'a>,
        ) -> HookFuture<'a, Option<owlagent_harness::capability::HistoryPatch>> {
            panic!("a graph-only run must be rejected before history processing");
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (host, realtime) = gemini(&listener);
    let agent = AgentBuilder::new("unsupported-action")
        .unpriced()
        .default_dependencies(|| ())
        .capability(HistoryMustNotRun(CapabilityId::new("history-guard")))
        .capability(HandoffCapability::default())
        .build()
        .unwrap();
    let session = agent
        .live("input", realtime)
        .host(host.checkpoint_bindings().0.with_driver_actions(false));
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

#[tokio::test]
async fn realtime_only_binding_rejects_unary_work_before_connecting() {
    use owlagent_harness::{run::RunDisposition, tools::ModelToolReviewer};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (host, model) = gemini(&listener);
    let agent = AgentBuilder::new("live-preflight")
        .unpriced()
        .build()
        .unwrap();
    for (bindings, code, alternative) in [
        (
            host.bindings()
                .0
                .with_model_reviewer(ModelToolReviewer::default()),
            "model_reviewer_requires_unary",
            "with_tool_reviewer",
        ),
        (
            host.bindings().0.with_compaction(CompactionBinding {
                summary_timeout: Some(DEADLINE),
                ..Default::default()
            }),
            "compaction_summary_requires_unary",
            "CompactionTarget",
        ),
    ] {
        let live = agent.live("input", model.clone()).host(bindings);
        tokio::select! {
            _ = listener.accept() => panic!("opened socket before rejecting {code}"),
            result = timeout(DEADLINE, live.collect()) => {
                let result = result.unwrap().unwrap();
                let RunDisposition::Failed(error) = result.outcome.disposition() else { panic!("expected {code}") };
                assert_eq!(error.code, code);
                assert!(error.message.contains("unary ModelBinding"));
                assert!(error.message.contains(alternative));
            }
        }
    }
}

#[tokio::test]
async fn realtime_only_binding_rejects_unary_invocation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (host, _) = gemini(&listener);
    let agent = AgentBuilder::new("unary").unpriced().build().unwrap();
    let result = agent.run("input").host(host.bindings().0).await.unwrap();
    assert!(
        matches!(result.outcome.disposition(), owlagent_harness::run::RunDisposition::Failed(error) if error.code == "realtime_binding_requires_live")
    );
}

#[tokio::test]
async fn realtime_binding_rejects_a_different_socket_owner_on_the_same_route() {
    let allowed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (host, _) = gemini(&allowed);
    let (_, different) = gemini(&other);
    let agent = AgentBuilder::new("binding").unpriced().build().unwrap();
    let result = agent
        .live("input", different)
        .host(host.bindings().0)
        .collect()
        .await
        .unwrap();
    assert!(
        matches!(result.outcome.disposition(), owlagent_harness::run::RunDisposition::Failed(error) if error.code == "realtime_adapter_mismatch")
    );
}

async fn manual_turn(peer: &mut Peer, text: &str) {
    assert!(receive(peer).await["realtimeInput"]["activityStart"].is_object());
    assert_eq!(receive(peer).await["realtimeInput"]["text"], text);
    assert!(receive(peer).await["realtimeInput"]["activityEnd"].is_object());
}

async fn answer(peer: &mut Peer, text: &str) {
    send(peer, json!({"serverContent":{"modelTurn":{"parts":[{"text":text}]},"turnComplete":true},"usageMetadata":{"promptTokenCount":5,"responseTokenCount":2,"totalTokenCount":7}})).await;
}

fn assert_causal_order(text: &str) {
    assert_eq!(text.matches("question-two").count(), 1, "{text}");
    let mut rest = text;
    for marker in [
        "answer-one",
        "question-two",
        "lookup",
        "lookup-result",
        "answer-two",
    ] {
        rest = rest
            .split_once(marker)
            .unwrap_or_else(|| panic!("missing {marker} in {rest}"))
            .1;
    }
}

async fn manual_tool_server(listener: TcpListener, spoken: bool) {
    let (mut socket, setup_body) = setup(&listener).await;
    let config = &setup_body["setup"]["generationConfig"];
    assert_eq!(config["maxOutputTokens"], 32);
    assert_eq!(config["temperature"], 0.5);
    manual_turn(&mut socket, "question-one").await;
    answer(&mut socket, "answer-one").await;
    if spoken {
        assert!(receive(&mut socket).await["realtimeInput"]["activityStart"].is_object());
        assert!(receive(&mut socket).await["realtimeInput"]["audio"].is_object());
        assert!(receive(&mut socket).await["realtimeInput"]["activityEnd"].is_object());
        send(
            &mut socket,
            json!({"serverContent":{"inputTranscription":{"text":"question-"}}}),
        )
        .await;
    } else {
        manual_turn(&mut socket, "question-two").await;
    }
    send(
        &mut socket,
        json!({"toolCall":{"functionCalls":[{"id":"tool-id","name":"lookup","args":{}}]}}),
    )
    .await;
    assert!(
        receive(&mut socket)
            .await
            .to_string()
            .contains("lookup-result")
    );
    if spoken {
        send(
            &mut socket,
            json!({"serverContent":{"inputTranscription":{"text":"two"}}}),
        )
        .await;
    }
    answer(&mut socket, "answer-two").await;
    let _ = socket.next().await;
    let (mut resumed, _) = setup(&listener).await;
    assert_causal_order(&receive(&mut resumed).await.to_string());
    let _ = resumed.next().await;
}

#[tokio::test]
async fn manual_input_precedes_tool_exchange_in_checkpoint_and_resume_seed() {
    check_manual_input(false).await;
}

#[tokio::test]
async fn spoken_input_spanning_a_tool_batch_precedes_it_in_checkpoint_and_resume_seed() {
    check_manual_input(true).await;
}

async fn check_manual_input(spoken: bool) {
    use owlagent_harness::{
        testing::TestExecution,
        tools::{PermissionMode, ToolPermissions},
    };
    use owlagent_model::realtime::{OutputMode, RealtimeAudioFormat, RealtimeInput};
    timeout(DEADLINE, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (host, realtime) = gemini(&listener);
        let host = host.with_execution(Arc::new(TestExecution::default()), true);
        let server = tokio::spawn(manual_tool_server(listener, spoken));
        let agent = AgentBuilder::new("manual-tools")
            .unpriced()
            .model_settings(owlagent_harness::run::ModelSettingsPatch {
                max_output_tokens: Some(32),
                temperature: serde_json::Number::from_f64(0.5),
                ..Default::default()
            })
            .tool_permissions(ToolPermissions {
                default: PermissionMode::Allow,
                ..Default::default()
            })
            .tool_no_args("lookup", "Lookup", || async { "lookup-result" })
            .build()
            .unwrap();
        let mut live = agent
            .live("question-one", realtime.clone())
            .input_audio(RealtimeAudioFormat::Pcm16Mono {
                sample_rate_hz: 16_000,
            })
            .input_transcription(spoken)
            .output_mode(OutputMode::Text)
            .host(host.checkpoint_bindings().0);
        let handle = live.handle();
        let (first, ready) = oneshot::channel();
        let close = handle.clone();
        let driver = tokio::spawn(async move {
            let mut first = Some(first);
            let mut responses = 0;
            while let Some(event) = live.next().await {
                match event {
                    RunEvent::Observation {
                        observation: RunObservation::ModelResponse { accepted: true, .. },
                        ..
                    } => {
                        responses += 1;
                        if let Some(first) = first.take() {
                            first.send(()).unwrap();
                        }
                        if responses == 3 {
                            close.close();
                        }
                    }
                    RunEvent::Result(result) => return result.result,
                    RunEvent::Observation { .. } => (),
                }
            }
            panic!("missing result")
        });
        handle.ready().await.unwrap();
        handle.create_response().await.unwrap();
        ready.await.unwrap();
        handle
            .send(if spoken {
                RealtimeInput::Audio(vec![0, 0].into())
            } else {
                RealtimeInput::Text("question-two".into())
            })
            .await
            .unwrap();
        handle.create_response().await.unwrap();
        let result = driver.await.unwrap();
        let cut = result.checkpoint.latest_candidate().unwrap();
        assert_causal_order(&serde_json::to_string(&cut.state().history.messages).unwrap());
        let next = agent
            .resume_live(RestoreRequest::new(cut.clone()), realtime)
            .host(host.successor_bindings(&cut).unwrap().0);
        let handle = next.handle();
        let driver = tokio::spawn(next.collect());
        handle.ready().await.unwrap();
        handle.close();
        driver.await.unwrap().unwrap();
        server.await.unwrap();
    })
    .await
    .unwrap();
}

#[cfg(feature = "otel")]
#[tokio::test]
async fn live_chat_span_records_first_public_chunk_and_final_usage() {
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};
    use owlagent_harness::otel::{OtelConfig, TraceLevel};
    for text in ["done", ""] {
        timeout(DEADLINE, async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (host, realtime) = gemini(&listener);
            let server = tokio::spawn(async move {
                let (mut peer, _) = setup(&listener).await;
                manual_turn(&mut peer, "input").await;
                answer(&mut peer, text).await;
                let _ = peer.next().await;
            });
            let exporter = InMemorySpanExporter::default();
            let provider = SdkTracerProvider::builder()
                .with_simple_exporter(exporter.clone())
                .build();
            let mut config = OtelConfig::default().with_tracer_provider(provider.clone());
            config.trace_level = Some(TraceLevel::Verbose);
            let agent = AgentBuilder::new("live-tracing")
                .unpriced()
                .otel(config)
                .build()
                .unwrap();
            let mut live = agent.live("input", realtime).host(host.bindings().0);
            let handle = live.handle();
            let close = handle.clone();
            let driver = tokio::spawn(async move {
                while let Some(event) = live.next().await {
                    if matches!(
                        event,
                        RunEvent::Observation {
                            observation: RunObservation::ModelResponse { accepted: true, .. },
                            ..
                        }
                    ) {
                        close.close();
                    }
                }
            });
            handle.ready().await.unwrap();
            handle.create_response().await.unwrap();
            driver.await.unwrap();
            server.await.unwrap();
            let spans = exporter.get_finished_spans().unwrap();
            let chat = spans.iter().find(|s| s.name == "gen_ai.chat").unwrap();
            let attribute = |name| {
                &chat
                    .attributes
                    .iter()
                    .find(|kv| kv.key.as_str() == name)
                    .unwrap()
                    .value
            };
            assert_eq!(
                attribute("gen_ai.request.model").to_string(),
                "gemini-live-fixture"
            );
            assert_eq!(attribute("gen_ai.provider.name").to_string(), "google");
            assert_eq!(
                attribute("gen_ai.usage.input_tokens"),
                &opentelemetry::Value::I64(5)
            );
            assert_eq!(
                attribute("gen_ai.usage.output_tokens"),
                &opentelemetry::Value::I64(2)
            );
            let ttft = chat
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "gen_ai.response.time_to_first_chunk");
            if text.is_empty() {
                assert!(ttft.is_none());
            } else {
                assert!(
                    matches!(ttft.unwrap().value, opentelemetry::Value::F64(time) if time >= 0.0)
                );
            }
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn live_refuses_unapproved_dispatch_and_checks_manual_media_without_closing() {
    use owlagent_harness::{
        capability::media::{ContentFilter, MediaProfileOverride, MediaProjection, MediaSupport},
        run::RunDisposition,
        testing::TestExecution,
        tools::{PermissionMode, ToolPermissions},
    };
    use owlagent_model::realtime::RealtimeInput;
    timeout(DEADLINE, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (host, realtime) = gemini(&listener);
        let (seen, observed) = oneshot::channel();
        let mut server = tokio::spawn(async move {
            let (mut socket, _) = setup(&listener).await;
            assert!(receive(&mut socket).await["realtimeInput"]["activityStart"].is_object());
            assert_eq!(receive(&mut socket).await["realtimeInput"]["text"], "initial");
            assert!(receive(&mut socket).await["realtimeInput"]["activityEnd"].is_object());
            send(&mut socket, json!({"toolCall":{"functionCalls":[{"id":"permission","name":"guarded","args":{}}]}})).await;
            let reply = receive(&mut socket).await;
            let result = &reply["toolResponse"]["functionResponses"][0];
            assert_eq!(result["id"], "permission");
            assert!(result["response"].to_string().contains("realtime_deferred_unavailable"), "{reply}");
            seen.send(()).unwrap();
            let _ = socket.next().await;
        });
        let agent = AgentBuilder::new("live-approval-and-media")
            .unpriced().default_dependencies(|| ())
            .tool_no_args("guarded", "Requires approval", || async { panic!("unapproved tool executed"); #[allow(unreachable_code)] "not executed" })
            .tool_permissions(ToolPermissions { default: PermissionMode::Ask, ..ToolPermissions::default() })
            .build().unwrap();
        let host = host.with_execution(Arc::new(TestExecution::default()), true);
        let live = agent.live("initial", realtime).host(host.checkpoint_bindings().0.with_media_projection(MediaProjection {
            profile: MediaProfileOverride { image: MediaSupport { support: Some(Support::Yes), mime_types: Some(["image/jpeg".to_owned()].into()) }, ..MediaProfileOverride::default() },
            content: ContentFilter { max_binary_bytes: Some(4), ..ContentFilter::default() },
            ..MediaProjection::default()
        }));
        let handle = live.handle();
        let mut run = tokio::spawn(live.collect());
        if let Err(error) = handle.ready().await {
            panic!("Live did not open: {error:?}; outcome: {:?}", run.await.unwrap().unwrap().outcome.disposition());
        }
        for (mime, bytes, code) in [
            ("image/png", bytes::Bytes::from_static(b"abcd"), "realtime_input_media_unsupported"),
            ("image/jpeg", bytes::Bytes::from_static(b"abcde"), "realtime_input_media_limit"),
        ] {
            assert_eq!(handle.send(RealtimeInput::Image { mime: mime.into(), bytes }).await.unwrap_err().code, code);
        }
        handle.create_response().await.unwrap();
        tokio::select! {
            result = observed => result.unwrap(),
            result = &mut run => panic!("Live ended before sending a tool result: {:?}", result.unwrap().unwrap().outcome.disposition()),
            result = &mut server => panic!("peer ended before receiving a tool result: {result:?}"),
        }
        handle.close();
        assert!(matches!(run.await.unwrap().unwrap().outcome.disposition(), RunDisposition::Completed));
        server.await.unwrap();
    }).await.unwrap();
}

#[cfg(feature = "codeact")]
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise both sides of the runner barrier over one Live session"
)]
async fn live_runner_drains_earlier_calls_before_dispatching_later_calls() {
    use owlagent_core::{BoxFuture, Content};
    use owlagent_harness::{
        capability::codeact::{
            CodeActCapability, CodeActFault, CodeActLimits, CodeActRequest, CodeActRunner,
            CodeActRuntime, CodeActSession,
        },
        run::RunDisposition,
        testing::TestExecution,
        tools::{OrderingPolicy, Tool, ToolDeclaration},
    };
    use tokio::sync::{Notify, mpsc};

    #[derive(Clone)]
    struct Runner {
        arrived: mpsc::UnboundedSender<&'static str>,
        release: Arc<Notify>,
    }
    impl CodeActRuntime for Runner {
        fn supports(&self, _: CodeActLimits) -> bool {
            true
        }
        fn open(&self, _: CodeActLimits) -> Result<Arc<dyn CodeActSession>, CodeActFault> {
            Ok(Arc::new(self.clone()))
        }
    }
    impl CodeActSession for Runner {
        fn evaluate(&self, _: CodeActRequest) -> BoxFuture<'static, Result<Value, CodeActFault>> {
            let runner = self.clone();
            Box::pin(async move {
                runner.arrived.send("runner").unwrap();
                runner.release.notified().await;
                Ok(json!("runner ended"))
            })
        }
        fn close(&self) -> BoxFuture<'static, ()> {
            Box::pin(async {})
        }
    }

    timeout(DEADLINE, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (host, realtime) = gemini(&listener);
        let host = host.with_execution(Arc::new(TestExecution::default()), true);
        let (arrived, mut events) = mpsc::unbounded_channel();
        let (first_release, runner_release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let independent = |name: &'static str, release: Option<Arc<Notify>>| {
            let mut declaration = ToolDeclaration::new(name, json!({"type":"object"}));
            declaration.ordering = OrderingPolicy::Independent;
            let arrived = arrived.clone();
            Tool::raw_standalone(declaration, Ok, None, move |_: Value, _| {
                let (arrived, release) = (arrived.clone(), release.clone());
                Box::pin(async move {
                    arrived.send(name).unwrap();
                    if let Some(release) = release { release.notified().await; }
                    Ok(name)
                })
            }, |name| Ok(vec![Content::Text(name.into())]))
        };
        let agent = AgentBuilder::new("live-codeact-barrier").unpriced().default_dependencies(|| ())
            .tool(independent("first", Some(first_release.clone())))
            .tool(independent("last", None))
            .capability(CodeActCapability::new([CodeActRunner::Inline]))
            .build().unwrap();
        let live = agent.live("initial", realtime).host(host.checkpoint_bindings().0.with_codeact_runtime(Arc::new(Runner {
            arrived: arrived.clone(),
            release: runner_release.clone(),
        })));
        let handle = live.handle();
        let mut run = tokio::spawn(live.collect());
        let peer = async {
            let (mut socket, setup) = setup(&listener).await;
            assert!(setup.to_string().contains("run_code"));
            manual_turn(&mut socket, "initial").await;
            send(&mut socket, json!({"toolCall":{"functionCalls":[
                {"id":"first","name":"first","args":{}},
                {"id":"runner","name":"run_code","args":{"code":"pass"}},
                {"id":"last","name":"last","args":{}}
            ]}})).await;
            assert_eq!(events.recv().await, Some("first"));
            assert!(timeout(Duration::from_millis(20), events.recv()).await.is_err());
            first_release.notify_one();
            assert_eq!(events.recv().await, Some("runner"));
            assert!(timeout(Duration::from_millis(20), events.recv()).await.is_err());
            runner_release.notify_one();
            assert_eq!(events.recv().await, Some("last"));
            for (id, value) in [("first", "first"), ("runner", "runner ended"), ("last", "last")] {
                let reply = receive(&mut socket).await;
                let result = &reply["toolResponse"]["functionResponses"][0];
                assert_eq!(result["id"], id);
                assert!(result["response"].to_string().contains(value), "{reply}");
            }
            socket
        };
        let start = async {
            handle.ready().await.unwrap();
            handle.create_response().await.unwrap();
        };
        let mut socket = tokio::select! {
            (socket, ()) = async { tokio::join!(peer, start) } => socket,
            result = &mut run => panic!("Live closed before the barrier settled: {:?}", result.unwrap().unwrap().outcome.disposition()),
        };
        handle.close();
        assert!(matches!(run.await.unwrap().unwrap().outcome.disposition(), RunDisposition::Completed));
        let _ = socket.next().await;
    }).await.unwrap();
}
