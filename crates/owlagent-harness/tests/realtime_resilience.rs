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
        let mut profile = fixture_profile();
        profile.route.model_id = "gemini-live-fixture".into();
        profile.route.dialect = "google-gla".into();
        profile.route.origin.adapter = "google".into();
        profile.route.origin.api_family = "google-gla".into();
        profile.route.origin.model = Some(profile.route.model_id.clone());
        profile.route.origin.account = Some("fixture".into());
        profile.capabilities.duplex = Support::Yes;
        let realtime = Arc::new(GoogleRealtime::bind(
            profile.clone(), GoogleDeployment::GenerativeLanguage,
            Some(&format!("ws://{}", listener.local_addr().unwrap())),
            GoogleRealtimeOptions::default(),
            &EndpointPolicy { allow_loopback_cleartext: true, private_network_access: PrivateNetworkAccess::AllowLocal, ..Default::default() },
            TransportLimits { deadline: DEADLINE, ..Default::default() },
            Arc::new(StaticApiKey::header("x-goog-api-key", "fixture-key").unwrap().with_account("fixture")),
        ).unwrap());
        let primary = Arc::new(ScriptedModel::from_steps([]).with_profile(profile));
        let host = TestHost::new(primary).with_local_network();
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
