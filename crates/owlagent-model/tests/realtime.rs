#![cfg(feature = "realtime")]

mod common;
#[path = "realtime/google.rs"]
mod google;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use common::{Admission, BudgetLog};
use futures_util::{SinkExt, StreamExt};
use owlagent_core::{ModelCallId, ProviderOrigin, ResponseId, ThreadId};
use owlagent_model::adapters::openai::realtime::OpenAiRealtime;
use owlagent_model::{
    BudgetDisposition, CancellationToken, DispatchEvidence, GenerationLimits, ModelCapabilities,
    ModelProfile, ModelRoute, NewGenerationReason, Support, ToolDefinition,
    adapters::{AuthSource, EndpointPolicy, StaticApiKey, TransportLimits, openai::ModelAffinity},
    realtime::{
        InputReceipt, LiveCall, OutputMode, Playback, RealtimeBinding, RealtimeConfig,
        RealtimeEvent, RealtimeInput, RealtimeResultImage, RealtimeSession, RealtimeToolResult,
        ResponseEnd, ResponseOutcome, ResultDelivery,
    },
};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

const TEST_DEADLINE: Duration = Duration::from_secs(3);
type Peer = WebSocketStream<TcpStream>;

fn profile() -> ModelProfile {
    ModelProfile {
        route: ModelRoute {
            model_id: "test model+&".into(),
            scope: "bound-live".into(),
            dialect: "openai-realtime".into(),
            origin: ProviderOrigin {
                adapter: "openai".into(),
                api_family: "openai-compatible".into(),
                endpoint_or_deployment: "loopback".into(),
                account: Some("account".into()),
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities {
            duplex: Support::Yes,
            websocket: Support::Unknown,
            function_tools: Support::Yes,
            native_tools: Support::Yes,
            media_bytes: Support::Yes,
            image_mime: Some(BTreeSet::from(["image/png".into(), "image/jpeg".into()])),
            audio_mime: Some(BTreeSet::from(["audio/pcm".into()])),
            native_tool_kinds: Some(BTreeSet::from(["web_search".into()])),
            output_limit: Some(100),
            ..Default::default()
        },
    }
}

fn limits() -> TransportLimits {
    TransportLimits {
        deadline: TEST_DEADLINE,
        ..TransportLimits::default()
    }
}
fn policy() -> EndpointPolicy {
    EndpointPolicy {
        allow_loopback_cleartext: true,
        private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
        ..EndpointPolicy::default()
    }
}
fn static_auth() -> Arc<dyn AuthSource> {
    Arc::new(StaticApiKey::new("fixture-secret").unwrap())
}
fn config() -> RealtimeConfig {
    RealtimeConfig::new(ThreadId::new("thread-ä"))
}
fn tools_config() -> RealtimeConfig {
    let mut config = config();
    config.tools.push(ToolDefinition::Function {
        name: "tool".into(),
        input_schema: json!({"type":"object"}),
        description: None,
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    });
    config
}

fn binding(index: u32) -> RealtimeBinding {
    let b = common::request(&profile(), index).binding;
    RealtimeBinding {
        run: b.run,
        response: b.response,
        route: b.route,
        contribution: b.contribution,
    }
}

async fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
fn url(listener: &TcpListener) -> String {
    format!("ws://{}/realtime", listener.local_addr().unwrap())
}
fn model(listener: &TcpListener, limits: TransportLimits) -> OpenAiRealtime {
    OpenAiRealtime::bind(profile(), &url(listener), &policy(), limits, static_auth()).unwrap()
}

async fn accept_with(listener: &TcpListener, bearer: &'static str) -> Peer {
    let (socket, _) = timeout(TEST_DEADLINE, listener.accept())
        .await
        .unwrap()
        .unwrap();
    timeout(
        TEST_DEADLINE,
        accept_hdr_async(socket, |request: &Request, response: Response| {
            assert_eq!(
                request.uri().to_string(),
                "/realtime?model=test+model%2B%26"
            );
            assert_eq!(request.headers()["authorization"].to_str().unwrap(), bearer);
            assert_eq!(
                request.headers()["x-session-id"].to_str().unwrap(),
                ModelAffinity::from_thread(&config().thread).to_string()
            );
            Ok(response)
        }),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn accept(listener: &TcpListener) -> Peer {
    accept_with(listener, "Bearer fixture-secret").await
}

async fn next_text(ws: &mut Peer) -> Option<String> {
    loop {
        match timeout(TEST_DEADLINE, ws.next()).await.unwrap() {
            Some(Ok(Message::Text(text))) => return Some(text.to_string()),
            Some(Ok(Message::Close(_)) | Err(_)) | None => return None,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => (),
            other => panic!("unexpected peer message: {other:?}"),
        }
    }
}

async fn recv(ws: &mut Peer, kind: &str) -> Value {
    let event: Value = serde_json::from_str(&next_text(ws).await.expect("client frame")).unwrap();
    assert_eq!(event["type"], kind);
    event
}

async fn emit(ws: &mut Peer, value: Value) {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

async fn handshake(ws: &mut Peer, input: Value) {
    let update = recv(ws, "session.update").await;
    let configured = &update["session"]["audio"]["input"];
    assert_eq!(configured.get("turn_detection"), Some(&Value::Null));
    assert_eq!(configured.get("transcription"), Some(&Value::Null));
    emit(ws, json!({"type":"session.created","session":{"audio":{"input":{"turn_detection":{"type":"server_vad"}}}}})).await;
    emit(
        ws,
        json!({"type":"session.updated","session":{"audio":{"input":input}}}),
    )
    .await;
}

async fn ready(ws: &mut Peer) {
    handshake(ws, json!({"turn_detection":null,"transcription":null})).await;
}

async fn created(ws: &mut Peer, response: &str) -> Value {
    let event = recv(ws, "response.create").await;
    assert_eq!(event["response"]["max_output_tokens"], 100);
    let metadata = event["response"]["metadata"].clone();
    emit(
        ws,
        json!({"type":"response.created","response":{"id": response, "metadata":metadata}}),
    )
    .await;
    metadata
}

fn usage() -> Value {
    json!({"input_tokens":20,"output_tokens":6,
        "input_token_details":{"audio_tokens":4,"image_tokens":3,"cached_tokens":5,"cached_tokens_details":{"audio_tokens":2}},
        "output_token_details":{"audio_tokens":2}})
}

async fn done(ws: &mut Peer, id: &str, status: &str) {
    emit(
        ws,
        json!({"type":"response.done","response":{"id":id,"status":status,"usage":usage()}}),
    )
    .await;
}

async fn connect(
    model: &OpenAiRealtime,
    config: RealtimeConfig,
    admission: Arc<Admission>,
    cancel: CancellationToken,
) -> RealtimeSession {
    model.connect(config, admission, cancel).await.unwrap()
}

async fn event(session: &mut RealtimeSession) -> RealtimeEvent {
    timeout(TEST_DEADLINE, session.next())
        .await
        .unwrap()
        .expect("session event")
}

async fn outcome(session: &mut RealtimeSession) -> Box<ResponseOutcome> {
    loop {
        if let RealtimeEvent::ResponseDone(outcome) = event(session).await {
            return outcome;
        }
    }
}

#[tokio::test]
async fn realtime_output_limit_narrows_the_profile_and_ga_rejects_temperature() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let mut settings = config();
    settings.temperature = Some(1.into());
    let admission = Arc::new(Admission::default());
    assert!(
        model
            .connect(settings, admission.clone(), CancellationToken::new())
            .await
            .is_err()
    );
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        let event = recv(&mut ws, "response.create").await;
        assert_eq!(event["response"]["max_output_tokens"], 32);
        emit(&mut ws, json!({"type":"response.created","response":{"id":"limited","metadata":event["response"]["metadata"]}})).await;
        done(&mut ws, "limited", "completed").await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut settings = config();
    settings.max_output_tokens = Some(32);
    let mut session = model
        .connect(settings, admission, CancellationToken::new())
        .await
        .unwrap();
    session
        .handle()
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    session.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn manual_mode_gate_fails_closed_and_duplex_is_explicit() {
    let listener = listen().await;
    for duplex in [Support::Unknown, Support::No] {
        let mut profile = profile();
        profile.capabilities.duplex = duplex;
        profile.capabilities.websocket = Support::Yes;
        assert!(
            OpenAiRealtime::bind(profile, &url(&listener), &policy(), limits(), static_auth())
                .is_err()
        );
    }
    assert!(
        OpenAiRealtime::bind(
            profile(),
            &format!("{}?model=untrusted", url(&listener)),
            &policy(),
            limits(),
            static_auth()
        )
        .is_err()
    );
    for effective in [
        json!({}),
        json!({"turn_detection":{"type":"server_vad"}}),
        json!({"turn_detection":null,"transcription":{"model":"other"}}),
    ] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            handshake(&mut ws, effective).await;
            assert!(next_text(&mut ws).await.is_none());
        });
        let error = model
            .connect(
                config(),
                Arc::new(Admission::default()),
                CancellationToken::new(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "realtime_manual_mode_unconfirmed");
        server.await.unwrap();
    }
    let listener = listen().await;
    let model = model(
        &listener,
        TransportLimits {
            deadline: Duration::from_millis(250),
            ..limits()
        },
    );
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        recv(&mut ws, "session.update").await;
        emit(&mut ws, json!({"type":"session.created"})).await;
        assert!(next_text(&mut ws).await.is_none());
    });
    assert_eq!(
        model
            .connect(
                config(),
                Arc::new(Admission::default()),
                CancellationToken::new()
            )
            .await
            .err()
            .unwrap()
            .code,
        "provider_deadline_exceeded"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn no_response_create_for_invalid_limits_denial_or_cancelled_permit() {
    for cancel_on_permit in [false, true] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            assert!(next_text(&mut ws).await.is_none());
        });
        let cancel = CancellationToken::new();
        let admission = Arc::new(Admission {
            refusal: (!cancel_on_permit).then(|| common::failure("host_denied")),
            cancel_after_admit: cancel_on_permit.then(|| cancel.clone()),
            ..Default::default()
        });
        let session = connect(&model, config(), admission.clone(), cancel).await;
        let handle = session.handle();
        let mut wrong = binding(0);
        wrong.route.origin.account = Some("different-account".into());
        assert_eq!(
            handle
                .create_response(wrong, GenerationLimits::default())
                .await
                .unwrap_err()
                .failure
                .code,
            "invalid_generation_binding"
        );
        for (limits, code) in [
            (
                GenerationLimits {
                    usage_exhausted: true,
                    capacity_exhausted: false,
                },
                "usage_limit_exceeded",
            ),
            (
                GenerationLimits {
                    usage_exhausted: false,
                    capacity_exhausted: true,
                },
                "usage_capacity_exceeded",
            ),
        ] {
            assert_eq!(
                handle
                    .create_response(binding(0), limits)
                    .await
                    .unwrap_err()
                    .failure
                    .code,
                code
            );
        }
        assert_eq!(admission.calls(), 0);
        let error = handle
            .create_response(binding(0), GenerationLimits::default())
            .await
            .unwrap_err();
        assert_eq!(
            error.failure.code,
            if cancel_on_permit {
                "model_cancelled"
            } else {
                "model_call_check_failed"
            }
        );
        session.close().await;
        assert_eq!(admission.calls(), 1);
        if cancel_on_permit {
            assert!(
                matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if **disposition == BudgetDisposition::ReleaseUnused)
            );
        } else {
            assert_eq!(admission.log(), []);
        }
        server.await.unwrap();
    }
}

#[tokio::test]
async fn failed_create_reconnects_without_an_orphan_response_done() {
    let listener = listen().await;
    let model = model(&listener, limits()).fail_create_write();
    let server = tokio::spawn(async move {
        let mut first = accept(&listener).await;
        ready(&mut first).await;
        let mut next = accept(&listener).await;
        ready(&mut next).await;
        assert!(next_text(&mut first).await.is_none());
        created(&mut next, "second").await;
        done(&mut next, "second", "completed").await;
        assert!(next_text(&mut next).await.is_none());
    });
    let admission = Arc::new(Admission::default());
    let mut session = connect(
        &model,
        config(),
        admission.clone(),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    let error = handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap_err();
    assert_eq!(error.failure.code, "realtime_write_failed");
    let evidence = error.evidence.unwrap();
    assert_eq!(evidence.binding.response, binding(1).response);
    assert_eq!(evidence.dispatch, DispatchEvidence::Possible);
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: false
        }
    ));
    handle
        .create_response(binding(2), GenerationLimits::default())
        .await
        .unwrap();
    let second = outcome(&mut session).await;
    assert_eq!(second.end, ResponseEnd::Completed);
    assert_eq!(second.evidence.binding.response, binding(2).response);
    assert_eq!(session.close().await.unresolved_generation, Some(evidence));
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, first), BudgetLog::Finished(_, second)]
        if matches!(first.as_ref(), BudgetDisposition::Reconcile(_)) && matches!(second.as_ref(), BudgetDisposition::Settle(_)))
    );
    server.await.unwrap();
}

#[tokio::test]
async fn sequential_generations_have_independent_admission_and_usage() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        for id in ["provider-a", "provider-b"] {
            let metadata = created(&mut ws, id).await;
            emit(&mut ws, json!({"type":"response.output_text.delta","response_id":id,"item_id":"message","content_index":0,"delta":"hello","usage":usage()})).await;
            emit(&mut ws, json!({"type":"response.output_text.done","response_id":id,"item_id":"message","content_index":0,"text":"hello"})).await;
            emit(&mut ws, json!({"type":"response.done","response":{"id":id,"status":"completed","model":"served","service_tier":"priority","metadata":metadata,"usage":usage()}})).await;
        }
        assert!(next_text(&mut ws).await.is_none());
    });
    let admission = Arc::new(Admission::default());
    let mut session = connect(
        &model,
        config(),
        admission.clone(),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    let mut observed = Vec::new();
    for index in 1..=2 {
        let binding = binding(index);
        let call = handle
            .create_response(binding.clone(), GenerationLimits::default())
            .await
            .unwrap();
        assert!(matches!(
            event(&mut session).await,
            RealtimeEvent::ResponseStarted { .. }
        ));
        assert!(matches!(
            event(&mut session).await,
            RealtimeEvent::Usage { .. }
        ));
        assert!(matches!(
            event(&mut session).await,
            RealtimeEvent::TextDelta { .. }
        ));
        assert!(matches!(
            event(&mut session).await,
            RealtimeEvent::TextDone { .. }
        ));
        let RealtimeEvent::ResponseDone(response) = event(&mut session).await else {
            panic!("terminal, no duplicate usage")
        };
        assert_eq!(response.end, ResponseEnd::Completed);
        assert_eq!(response.evidence.call_id, call);
        assert_eq!(response.evidence.binding.response, binding.response);
        assert_eq!(
            response.evidence.binding.attempt.as_str(),
            format!("realtime:{}", binding.response.as_str())
        );
        assert_eq!(response.evidence.dispatch, DispatchEvidence::Dispatched);
        let usage = &response.evidence.usage.usage.counts;
        assert_eq!(usage.total_tokens(), Some(26));
        assert_eq!(usage.cache_read_tokens, Some(5));
        assert_eq!(usage.intersections.cache_read_audio, Some(2));
        assert_eq!(usage.input_modalities.other_tokens, Some(3));
        assert_eq!(usage.output_modalities.other_tokens, None);
        assert_eq!(response.evidence.served_id.as_deref(), Some("served"));
        observed.push(call);
    }
    assert_ne!(observed[0], observed[1]);
    assert_eq!(
        *admission.reasons.lock().unwrap(),
        [NewGenerationReason::Realtime; 2]
    );
    assert!(admission.log().iter().all(|log| matches!(log, BudgetLog::Finished(_, d) if matches!(**d, BudgetDisposition::Settle(_)))));
    assert!(session.close().await.failure.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn interrupt_drains_full_queue_retains_late_usage_and_native_effects() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let (frames_sent, wait_for_frames) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        created(&mut ws, "provider").await;
        for _ in 0..24 {
            emit(&mut ws, json!({"type":"response.output_audio.delta","response_id":"provider","item_id":"speaker","content_index":1,"delta":"AAA="})).await;
        }
        frames_sent.send(()).unwrap();
        assert_eq!(
            recv(&mut ws, "conversation.item.create").await["item"]["content"][0]["text"],
            "still sending"
        );
        let cancel = recv(&mut ws, "response.cancel").await;
        assert_eq!(cancel["response_id"], "provider");
        let truncate = recv(&mut ws, "conversation.item.truncate").await;
        assert_eq!(truncate["item_id"], "speaker");
        assert_eq!(truncate["content_index"], 1);
        assert_eq!(truncate["audio_end_ms"], 0);
        emit(&mut ws, json!({"type":"response.output_item.added","response_id":"provider","item":{"type":"web_search_call","id":"native","status":"in_progress"}})).await;
        emit(&mut ws, json!({"type":"response.done","response":{"id":"provider","status":"cancelled","usage":usage(),"output":[{"type":"web_search_call","id":"native","status":"completed"}]}})).await;
        emit(&mut ws, json!({"type":"conversation.item.truncated","item_id":"speaker","content_index":1,"audio_end_ms":0})).await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let admission = Arc::new(Admission::default());
    let mut config = config();
    config.output = OutputMode::Audio;
    config.tools.push(ToolDefinition::Native {
        name: "search".into(),
        options: Value::Null,
        kind: "web_search".into(),
    });
    let mut session = connect(&model, config, admission.clone(), CancellationToken::new()).await;
    let handle = session.handle();
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::ResponseStarted { .. }
    ));
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::AudioDelta { audio, .. } if audio == [0, 0][..])
    );
    wait_for_frames.await.unwrap();
    timeout(
        Duration::from_secs(1),
        handle.send(RealtimeInput::Text("still sending".into())),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(
        Duration::from_secs(1),
        handle.interrupt(
            binding(1).response,
            Some(Playback {
                item_id: "speaker".into(),
                content_index: 1,
                audio_end_ms: 0,
            }),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let RealtimeEvent::ResponseDone(response) = event(&mut session).await else {
        panic!("queued playback must be suppressed")
    };
    assert_eq!(response.end, ResponseEnd::Interrupted);
    assert_eq!(
        response.evidence.usage.usage.counts.total_tokens(),
        Some(26)
    );
    assert!(response.evidence.native_effects[0].result_observed);
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, d)] if matches!(**d, BudgetDisposition::Settle(_)))
    );
    session.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn close_bypasses_backpressure_and_waits_for_created_identity() {
    for filled in [false, true] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let (gate, gated) = oneshot::channel();
        let (sent, seen) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            let event = recv(&mut ws, "response.create").await;
            let mut sent = Some(sent);
            if !filled {
                sent.take().unwrap().send(()).unwrap();
                gated.await.unwrap();
            }
            emit(&mut ws, json!({"type":"response.created","response":{"id":"provider","metadata":event["response"]["metadata"]}})).await;
            if filled {
                for _ in 0..24 {
                    emit(&mut ws, json!({"type":"response.output_text.delta","response_id":"provider","item_id":"msg","content_index":0,"delta":"queued"})).await;
                }
            }
            if filled {
                sent.take().unwrap().send(()).unwrap();
            }
            assert_eq!(
                recv(&mut ws, "response.cancel").await["response_id"],
                "provider"
            );
            done(&mut ws, "provider", "completed").await; // normal completion wins the race
            assert!(next_text(&mut ws).await.is_none());
        });
        let session = connect(
            &model,
            config(),
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        handle
            .create_response(binding(3), GenerationLimits::default())
            .await
            .unwrap();
        seen.await.unwrap();
        if !filled {
            gate.send(()).unwrap();
        }
        let close = timeout(Duration::from_secs(1), session.close())
            .await
            .unwrap();
        assert!(close.failure.is_none());
        assert_eq!(close.response.as_ref().unwrap().end, ResponseEnd::Completed);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn unexpected_response_later_auto_mode_and_wrong_correlation_fence() {
    for scenario in ["unadmitted", "created", "delta", "auto"] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let (release, gate) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            gate.await.unwrap();
            match scenario {
                "unadmitted" => emit(&mut ws, json!({"type":"response.created","response":{"id":"intruder"}})).await,
                "created" => {
                    recv(&mut ws, "response.create").await;
                    emit(&mut ws, json!({"type":"response.created","response":{"id":"intruder","metadata":{"owlagent_call_id":"wrong"}}})).await;
                }
                "delta" => {
                    created(&mut ws, "provider").await;
                    emit(&mut ws, json!({"type":"response.output_text.delta","response_id":"intruder","item_id":"message","content_index":0,"delta":"bad","usage":{"input_tokens":1000}})).await;
                }
                _ => emit(&mut ws, json!({"type":"session.updated","session":{"audio":{"input":{"turn_detection":{"type":"server_vad","create_response":true}}}}})).await,
            }
            assert!(next_text(&mut ws).await.is_none());
        });
        let admission = Arc::new(Admission::default());
        let session = connect(
            &model,
            config(),
            admission.clone(),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        release.send(()).unwrap();
        if matches!(scenario, "created" | "delta") {
            handle
                .create_response(binding(1), GenerationLimits::default())
                .await
                .unwrap();
        }
        let close = handle.closed().await;
        assert_eq!(
            close.failure.as_ref().unwrap().code,
            match scenario {
                "unadmitted" => "realtime_unadmitted_response",
                "auto" => "realtime_manual_mode_unconfirmed",
                _ => "realtime_response_mismatch",
            }
        );
        if let Some(unresolved) = &close.unresolved_generation {
            assert_eq!(unresolved.usage.usage.counts.input_tokens, None);
        }
        assert_eq!(
            admission.calls(),
            u64::from(matches!(scenario, "created" | "delta"))
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn drain_timeout_and_ack_loss_preserve_unresolved_generation() {
    for budget_fails in [false, true] {
        let listener = listen().await;
        let model = model(
            &listener,
            TransportLimits {
                deadline: Duration::from_millis(350),
                ..limits()
            },
        );
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            created(&mut ws, "provider").await;
            recv(&mut ws, "response.cancel").await;
            if budget_fails {
                done(&mut ws, "provider", "cancelled").await;
            }
            assert!(next_text(&mut ws).await.is_none());
        });
        let admission = Arc::new(Admission {
            fail_finalization: true,
            ..Default::default()
        });
        let mut session = connect(
            &model,
            config(),
            admission.clone(),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        handle
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        event(&mut session).await;
        let error = handle
            .interrupt(binding(1).response, None)
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            if budget_fails {
                "realtime_budget_unconfirmed"
            } else {
                "realtime_drain_timeout"
            }
        );
        let close = handle.closed().await;
        assert!(close.unresolved_generation.is_some());
        assert_eq!(
            close.cleanup_failure.as_ref().unwrap().code,
            "budget_ack_lost"
        );
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, _), BudgetLog::Abandoned(pending)] if
            matches!((&pending.disposition, budget_fails), (BudgetDisposition::Settle(_), true) | (BudgetDisposition::Reconcile(_), false)))
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn drop_hands_off_partial_observations_before_protocol_failure_or_cancellation() {
    for drop_session in [false, true] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            created(&mut ws, "provider").await;
            let delta = if drop_session { "AAA=" } else { "not-base64!" };
            emit(&mut ws, json!({"type":"response.output_audio.delta","response_id":"provider","item_id":"audio","content_index":0,"delta":delta,
                "model":"served","usage":usage(),"item":{"type":"web_search_call","id":"native","status":"in_progress"}})).await;
            assert!(next_text(&mut ws).await.is_none());
        });
        let admission = Arc::new(Admission {
            fail_finalization: true,
            ..Default::default()
        });
        let (send, report) = oneshot::channel();
        let mut session = connect(
            &model,
            config().on_close(move |report| {
                let _ = send.send(report.clone());
            }),
            admission.clone(),
            CancellationToken::new(),
        )
        .await;
        session
            .handle()
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        if drop_session {
            assert!(matches!(
                event(&mut session).await,
                RealtimeEvent::ResponseStarted { .. }
            ));
            assert!(matches!(
                event(&mut session).await,
                RealtimeEvent::Usage { .. }
            ));
            drop(session);
        }
        let close = timeout(TEST_DEADLINE, report).await.unwrap().unwrap();
        assert_eq!(
            close.failure.unwrap().code,
            if drop_session {
                "model_cancelled"
            } else {
                "realtime_invalid_event"
            }
        );
        let evidence = close.unresolved_generation.unwrap();
        assert_eq!(evidence.usage.usage.counts.total_tokens(), Some(26));
        assert_eq!(evidence.served_id.as_deref(), Some("served"));
        assert!(!evidence.native_effects[0].result_observed);
        assert!(
            matches!(admission.log().last(), Some(BudgetLog::Abandoned(pending)) if matches!(pending.disposition, BudgetDisposition::Reconcile(_)))
        );
        server.await.unwrap();
    }
}

async fn assert_audio(ws: &mut Peer, expected: &[u8]) {
    let mut collected = Vec::new();
    while collected.len() < expected.len() {
        let raw = next_text(ws).await.unwrap();
        assert!(raw.len() <= 450);
        let audio: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(audio["type"], "input_audio_buffer.append");
        let chunk = STANDARD.decode(audio["audio"].as_str().unwrap()).unwrap();
        assert_eq!(chunk.len() % 2, 0);
        collected.extend(chunk);
    }
    assert_eq!(collected, expected);
}

async fn assert_image_commit_clear(ws: &mut Peer) {
    let image = recv(ws, "conversation.item.create").await;
    assert_eq!(
        image["item"]["content"][0]["image_url"],
        "data:image/png;base64,AQID"
    );
    emit(ws, json!({"type":"conversation.item.added","item":{"id":image["item"]["id"],"type":"message","role":"user"}})).await;
    recv(ws, "input_audio_buffer.commit").await;
    emit(ws, json!({"type":"input_audio_buffer.committed"})).await;
    recv(ws, "input_audio_buffer.clear").await;
    emit(ws, json!({"type":"input_audio_buffer.cleared"})).await;
}

#[tokio::test]
async fn media_framing_bounds_and_transcript_is_not_playback_or_text() {
    let listener = listen().await;
    let model = model(
        &listener,
        TransportLimits {
            event_bytes: 450,
            ..limits()
        },
    );
    let pcm = Bytes::from((0_u8..=255).cycle().take(700).collect::<Vec<_>>());
    let expected = pcm.clone();
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        assert_audio(&mut ws, &expected).await;
        assert_image_commit_clear(&mut ws).await;
        created(&mut ws, "p").await;
        emit(&mut ws, json!({"type":"response.output_audio.delta","response_id":"p","item_id":"a","content_index":0,"delta":"AAA="})).await;
        emit(&mut ws, json!({"type":"response.output_audio_transcript.delta","response_id":"p","item_id":"a","content_index":0,"delta":"spoken"})).await;
        emit(&mut ws, json!({"type":"response.output_audio.done","response_id":"p","item_id":"a","content_index":0})).await;
        emit(&mut ws, json!({"type":"response.output_audio_transcript.done","response_id":"p","item_id":"a","content_index":0,"transcript":"spoken"})).await;
        done(&mut ws, "p", "completed").await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut config = config();
    config.output = OutputMode::Audio;
    let mut session = connect(
        &model,
        config,
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    assert!(
        handle
            .send(RealtimeInput::Audio(Bytes::from_static(&[1])))
            .await
            .is_err()
    );
    assert!(
        handle
            .send(RealtimeInput::Image {
                mime: "image/png".into(),
                bytes: pcm.clone()
            })
            .await
            .is_err()
    );
    assert_eq!(
        handle.send(RealtimeInput::Audio(pcm)).await.unwrap(),
        InputReceipt::Audio
    );
    let receipt = handle
        .send(RealtimeInput::Image {
            mime: "image/png".into(),
            bytes: Bytes::from_static(&[1, 2, 3]),
        })
        .await
        .unwrap();
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::InputAcknowledged(ack) if ack == receipt)
    );
    handle.send(RealtimeInput::Commit).await.unwrap();
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::InputAcknowledged(InputReceipt::Commit)
    ));
    handle.send(RealtimeInput::Clear).await.unwrap();
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::InputAcknowledged(InputReceipt::Clear)
    ));
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::ResponseStarted { .. }
    ));
    let RealtimeEvent::AudioDelta { part, audio } = event(&mut session).await else {
        panic!("audio delta")
    };
    assert_eq!(&audio[..], &[0, 0]);
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::TranscriptDelta {part: p, text} if p == part && text == "spoken")
    );
    assert!(matches!(event(&mut session).await, RealtimeEvent::AudioDone(p) if p == part));
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::TranscriptDone {part: p, text} if p == part && text == "spoken")
    );
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    session.close().await;
    server.await.unwrap();
}

async fn call_event(session: &mut RealtimeSession) -> LiveCall {
    loop {
        if let RealtimeEvent::FunctionCall {
            call,
            name,
            arguments,
        } = event(session).await
        {
            assert_eq!(name, "tool");
            assert_eq!(arguments, "{\"x\":42}");
            return call;
        }
    }
}

#[tokio::test]
async fn result_requires_both_ack_identifiers_and_reconnect_never_replays() {
    for ack in ["matched", "wrong-call", "wrong-item", "missing"] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            created(&mut ws, "provider").await;
            emit(&mut ws, json!({"type":"response.output_item.done","response_id":"provider","item":{"id":"function","type":"function_call","status":"completed","call_id":"call","name":"tool","arguments":"{\"x\":42}"}})).await;
            done(&mut ws, "provider", "completed").await;
            let request = recv(&mut ws, "conversation.item.create").await;
            assert_eq!(request["item"]["output"], "fixture result");
            assert_eq!(request["item"]["type"], "function_call_output");
            assert_eq!(request["item"]["call_id"], "call");
            if ack == "missing" {
                drop(ws);
            } else {
                let mut item = request["item"].clone();
                if ack == "wrong-call" {
                    item["call_id"] = json!("other");
                }
                if ack == "wrong-item" {
                    item["id"] = json!("other");
                }
                emit(
                    &mut ws,
                    json!({"type":"conversation.item.added","item":item}),
                )
                .await;
                if ack == "matched" {
                    emit(
                        &mut ws,
                        json!({"type":"conversation.item.done","item":item}),
                    )
                    .await;
                }
                assert!(next_text(&mut ws).await.is_none());
            }
            let mut new = accept(&listener).await;
            ready(&mut new).await;
            assert!(next_text(&mut new).await.is_none());
        });
        let mut config = tools_config();
        config.reconnect.max_per_drop = 0;
        let mut session = connect(
            &model,
            config,
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        handle
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        let call = call_event(&mut session).await;
        assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
        let result = handle
            .send_result(call.clone(), "fixture result".into())
            .await;
        match result {
            ResultDelivery::Confirmed(evidence) if ack == "matched" => {
                assert_eq!(evidence.call, call);
            }
            ResultDelivery::Unconfirmed(evidence) if ack != "matched" => {
                assert_eq!(evidence.call, call);
                assert_eq!(handle.closed().await.unresolved_results, [evidence]);
            }
            other => panic!("unexpected result disposition {other:?}"),
        }
        session.close().await;
        let reconnected = connect(
            &model,
            tools_config(),
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await;
        assert!(matches!(
            reconnected
                .handle()
                .send_result(call, "never replay".into())
                .await,
            ResultDelivery::NotSent(_)
        ));
        reconnected.close().await;
        server.await.unwrap();
    }
}

#[tokio::test]
async fn automatic_reconnect_seeds_history_but_does_not_repeat_an_unconfirmed_result() {
    use owlagent_model::realtime::{RealtimeHistoryRole, RealtimeHistoryTurn};

    let listener = listen().await;
    let model = model(&listener, limits());
    let server = tokio::spawn(async move {
        let mut old = accept(&listener).await;
        ready(&mut old).await;
        let seed = recv(&mut old, "conversation.item.create").await;
        assert_eq!(seed["item"]["content"][0]["text"], "known history");
        emit(
            &mut old,
            json!({"type":"conversation.item.added","item":seed["item"]}),
        )
        .await;
        created(&mut old, "provider").await;
        emit(&mut old, json!({"type":"response.output_item.done","response_id":"provider","item":{"id":"function","type":"function_call","status":"completed","call_id":"call","name":"tool","arguments":"{\"x\":42}"}})).await;
        done(&mut old, "provider", "completed").await;
        let output = recv(&mut old, "conversation.item.create").await;
        assert_eq!(output["item"]["type"], "function_call_output");
        drop(old);

        let mut new = accept(&listener).await;
        ready(&mut new).await;
        assert_eq!(recv(&mut new, "conversation.item.create").await, seed);
        emit(
            &mut new,
            json!({"type":"conversation.item.added","item":seed["item"]}),
        )
        .await;
        assert!(next_text(&mut new).await.is_none());
    });
    let mut config = tools_config();
    config.history.push(RealtimeHistoryTurn {
        role: RealtimeHistoryRole::User,
        text: "known history".into(),
    });
    let admission = Arc::new(Admission::default());
    let mut session = connect(&model, config, admission.clone(), CancellationToken::new()).await;
    let handle = session.handle();
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    let call = call_event(&mut session).await;
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    let ResultDelivery::Unconfirmed(evidence) =
        handle.send_result(call.clone(), "uncertain".into()).await
    else {
        panic!("the server disconnected without acknowledging the tool result");
    };
    assert_eq!(evidence.call, call);
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::ToolCallsCancelled { calls } if calls == [call.clone()]
    ));
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: false
        }
    ));
    assert!(matches!(
        handle.send_result(call, "not repeated".into()).await,
        ResultDelivery::NotSent(_)
    ));
    assert_eq!(admission.calls(), 1);
    assert_eq!(session.close().await.unresolved_results, [evidence]);
    server.await.unwrap();
}

#[tokio::test]
async fn tool_result_authority_is_checked_at_each_write() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    for allowed_writes in [0, 1] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            created(&mut ws, "provider").await;
            emit(
                &mut ws,
                json!({"type":"response.output_item.done","response_id":"provider","item":{
                    "id":"function","type":"function_call","status":"completed","call_id":"call",
                    "name":"tool","arguments":"{\"x\":42}"
                }}),
            )
            .await;
            done(&mut ws, "provider", "completed").await;
            if allowed_writes == 1 {
                let output = recv(&mut ws, "conversation.item.create").await;
                assert_eq!(output["item"]["type"], "function_call_output");
            }
            assert!(next_text(&mut ws).await.is_none());
        });
        let mut session = connect(
            &model,
            tools_config(),
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        handle
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        let call = call_event(&mut session).await;
        assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
        let checks = Arc::new(AtomicUsize::new(0));
        let current = checks.clone();
        let result = handle
            .send_guarded_result(
                call,
                RealtimeToolResult {
                    output: "one output".into(),
                    images: vec![RealtimeResultImage {
                        id: "s1".into(),
                        mime: "image/jpeg".into(),
                        bytes: Bytes::from_static(b"\x01\x02\x03"),
                    }],
                },
                move || current.fetch_add(1, SeqCst) < allowed_writes,
            )
            .await;
        if allowed_writes == 0 {
            assert!(
                matches!(result, ResultDelivery::NotSent(error) if error.code == "realtime_result_revoked")
            );
        } else {
            assert!(
                matches!(result, ResultDelivery::Unconfirmed(evidence) if evidence.supplement_item_id.is_none())
            );
        }
        assert_eq!(checks.load(SeqCst), allowed_writes + 1);
        session.close().await;
        server.await.unwrap();
    }
}

#[tokio::test]
async fn tool_images_follow_their_result_and_require_a_separate_ack_without_user_input() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let (seen, output_ack) = oneshot::channel();
    let (send_media_ack, media_ack) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        created(&mut ws, "provider").await;
        emit(&mut ws, json!({"type":"response.output_item.done","response_id":"provider","item":{"id":"function","type":"function_call","status":"completed","call_id":"call","name":"tool","arguments":"{\"x\":42}"}})).await;
        done(&mut ws, "provider", "completed").await;
        let output = recv(&mut ws, "conversation.item.create").await;
        assert_eq!(output["item"]["type"], "function_call_output");
        assert_eq!(output["item"]["output"], r#"{"image":"s1"}"#);
        let supplement = recv(&mut ws, "conversation.item.create").await;
        assert_eq!(supplement["previous_item_id"], output["item"]["id"]);
        assert_eq!(supplement["item"]["role"], "user");
        let content = &supplement["item"]["content"];
        assert!(
            content[0]["text"]
                .as_str()
                .unwrap()
                .contains("function call call")
        );
        assert_eq!(content[1]["text"], "Tool image ID: s1");
        assert_eq!(content[2]["image_url"], "data:image/jpeg;base64,AQID");
        assert_eq!(content[3]["text"], "Tool image ID: s2");
        assert_eq!(content[4]["image_url"], "data:image/jpeg;base64,BAUG");
        emit(
            &mut ws,
            json!({"type":"conversation.item.added","item":output["item"]}),
        )
        .await;
        seen.send(()).unwrap();
        media_ack.await.unwrap();
        let ack = json!({"id":supplement["item"]["id"],"type":"message","role":"user"});
        emit(
            &mut ws,
            json!({"type":"conversation.item.added","item":ack}),
        )
        .await;
        emit(&mut ws, json!({"type":"conversation.item.done","item":ack})).await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut session = connect(
        &model,
        tools_config(),
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    let call = call_event(&mut session).await;
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    let reply = RealtimeToolResult {
        output: r#"{"image":"s1"}"#.into(),
        images: [("s1", b"\x01\x02\x03"), ("s2", b"\x04\x05\x06")]
            .into_iter()
            .map(|(id, bytes)| RealtimeResultImage {
                id: id.into(),
                mime: "image/jpeg".into(),
                bytes: Bytes::from_static(bytes),
            })
            .collect(),
    };
    let mut sending = Box::pin(handle.send_result(call.clone(), reply));
    tokio::select! {
        result = &mut sending => panic!("tool result settled before image: {result:?}"),
        ack = output_ack => ack.unwrap(),
    }
    assert!(
        timeout(Duration::from_millis(30), &mut sending)
            .await
            .is_err()
    );
    send_media_ack.send(()).unwrap();
    let ResultDelivery::Confirmed(evidence) = sending.await else {
        panic!("tool image was not confirmed")
    };
    assert!(evidence.supplement_item_id.is_some());
    assert!(matches!(
        handle.send_result(call, "do not replay".into()).await,
        ResultDelivery::NotSent(_)
    ));
    assert!(
        timeout(Duration::from_millis(30), session.next())
            .await
            .is_err()
    );
    session.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn interrupt_checks_local_identity_before_provider_response_created() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let (release, gate) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        let create = recv(&mut ws, "response.create").await;
        tokio::select! {
            frame = ws.next() => panic!("premature cancel: {frame:?}"),
            _ = gate => (),
        }
        emit(&mut ws, json!({"type":"response.created","response":{"id":"bound","metadata":create["response"]["metadata"]}})).await;
        assert_eq!(
            recv(&mut ws, "response.cancel").await["response_id"],
            "bound"
        );
        done(&mut ws, "bound", "cancelled").await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut session = connect(
        &model,
        config(),
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    let call_id = handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    assert_eq!(call_id, ModelCallId::new("call-0").unwrap());
    assert!(
        handle
            .interrupt(ResponseId::new("other"), None)
            .await
            .is_err()
    );
    let mut cutoff = Box::pin(handle.interrupt(binding(1).response, None));
    assert!(futures_util::poll!(cutoff.as_mut()).is_pending());
    release.send(()).unwrap();
    cutoff.await.unwrap();
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Interrupted);
    session.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn unresolved_result_is_unknown_after_interrupt_or_ack_deadline() {
    for interrupt in [true, false] {
        let listener = listen().await;
        let model = model(
            &listener,
            TransportLimits {
                deadline: Duration::from_millis(400),
                ..limits()
            },
        );
        let (written, wait_for_write) = oneshot::channel();
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            created(&mut ws, "provider").await;
            emit(&mut ws, json!({"type":"response.output_item.done","response_id":"provider","item":{"id":"function","type":"function_call","status":"completed","call_id":"call","name":"tool","arguments":"{\"x\":42}"}})).await;
            if !interrupt {
                done(&mut ws, "provider", "completed").await;
            }
            let output = recv(&mut ws, "conversation.item.create").await;
            written.send(()).unwrap();
            if interrupt {
                recv(&mut ws, "response.cancel").await;
                emit(
                    &mut ws,
                    json!({"type":"conversation.item.added","item":output["item"]}),
                )
                .await;
                done(&mut ws, "provider", "cancelled").await;
            }
            assert!(next_text(&mut ws).await.is_none());
        });
        let mut session = connect(
            &model,
            tools_config(),
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        let response = binding(1).response;
        handle
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        let call = call_event(&mut session).await;
        if !interrupt {
            outcome(&mut session).await;
        }
        let send = tokio::spawn({
            let handle = handle.clone();
            async move { handle.send_result(call, "effect".into()).await }
        });
        wait_for_write.await.unwrap();
        if interrupt {
            handle.interrupt(response, None).await.unwrap();
        }
        let ResultDelivery::Unconfirmed(evidence) = send.await.unwrap() else {
            panic!("provider acceptance was not established")
        };
        let close = handle.closed().await;
        assert_eq!(close.unresolved_results, [evidence]);
        assert_eq!(
            close.failure.as_ref().unwrap().code,
            if interrupt {
                "realtime_result_interrupted"
            } else {
                "realtime_result_ack_timeout"
            }
        );
        server.await.unwrap();
    }
}

#[tokio::test]
async fn drain_over_byte_limit_reconciles_only_associated_terminal_evidence() {
    for correlated in [true, false] {
        let listener = listen().await;
        let model = model(
            &listener,
            TransportLimits {
                total_bytes: 450,
                ..limits()
            },
        );
        let server =
            tokio::spawn(async move {
                let mut ws = accept(&listener).await;
                ready(&mut ws).await;
                created(&mut ws, "provider").await;
                recv(&mut ws, "response.cancel").await;
                emit(&mut ws, json!({"type":"response.done","response":{
                "id":if correlated { "provider" } else { "unrelated" }, "status":"cancelled",
                "model":"served", "usage":usage(), "padding":"a".repeat(400),
                "output":[{"type":"web_search_call","id":"native","status":"completed"}]
            }})).await;
                assert!(next_text(&mut ws).await.is_none());
            });
        let admission = Arc::new(Admission::default());
        let mut session = connect(
            &model,
            config(),
            admission.clone(),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        handle
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        event(&mut session).await;
        assert_eq!(
            handle
                .interrupt(binding(1).response, None)
                .await
                .unwrap_err()
                .code,
            "realtime_byte_limit"
        );
        let close = handle.closed().await;
        assert!(close.response.is_none());
        assert!(session.next().await.is_none());
        let evidence = close.unresolved_generation.as_deref().unwrap();
        assert_eq!(
            evidence.usage.usage.counts.total_tokens(),
            correlated.then_some(26)
        );
        assert_eq!(
            evidence.served_id.as_deref(),
            correlated.then_some("served")
        );
        if correlated {
            let [effect] = evidence.native_effects.as_slice() else {
                panic!("one native effect")
            };
            assert_eq!(effect.provider_call_id, "native");
            assert!(effect.result_observed);
        } else {
            assert_eq!(evidence.native_effects, []);
        }
        assert!(
            matches!(admission.log().as_slice(), [BudgetLog::Finished(_, d)] if matches!(&**d, BudgetDisposition::Reconcile(observed) if observed == evidence))
        );
        server.await.unwrap();
    }
}

fn function_item(id: &str, status: &str) -> Value {
    json!({"id":id,"type":"function_call","status":status,"call_id":"c1","name":"tool","arguments":"{\"x\":42}"})
}

#[tokio::test]
async fn native_and_function_calls_share_first_emission_ordinals() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        created(&mut ws, "provider").await;
        emit(&mut ws, json!({"type":"response.output_item.added","response_id":"provider","item":function_item("f", "in_progress")})).await;
        let native = json!({"type":"mcp_call","id":"native","status":"in_progress"});
        emit(
            &mut ws,
            json!({"type":"response.output_item.added","response_id":"provider","item":native}),
        )
        .await;
        emit(&mut ws, json!({"type":"response.output_item.done","response_id":"provider","item":function_item("f", "completed")})).await;
        emit(
            &mut ws,
            json!({"type":"response.mcp_call.completed","item_id":"native"}),
        )
        .await;
        emit(&mut ws, json!({"type":"response.done","response":{"id":"provider","status":"completed","usage":usage(),"output":[function_item("f", "completed"),native]}})).await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut session = connect(
        &model,
        tools_config(),
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    session
        .handle()
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    call_event(&mut session).await;
    let response = outcome(&mut session).await;
    let [effect] = response.evidence.native_effects.as_slice() else {
        panic!("one native effect")
    };
    assert_eq!(effect.key.response_id, binding(1).response);
    assert_eq!(effect.key.ordinal, 1);
    assert!(effect.result_observed);
    session.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn late_cancel_race_does_not_close_or_contaminate_the_next_response() {
    let listener = listen().await;
    let model = model(
        &listener,
        TransportLimits {
            total_bytes: 900,
            ..limits()
        },
    );
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        created(&mut ws, "provider-a").await;
        let cancel = recv(&mut ws, "response.cancel").await;
        done(&mut ws, "provider-a", "completed").await;
        let late = json!({"type":"error","error":{"event_id":cancel["event_id"],"code":"response_cancel_not_active"},"usage":{"input_tokens":999},"model":"unrelated", "padding":"a".repeat(1_200)});
        emit(&mut ws, late.clone()).await;
        created(&mut ws, "provider-b").await;
        emit(&mut ws, late).await;
        emit(&mut ws, json!({"type":"response.output_text.delta","response_id":"provider-b","item_id":"message","content_index":0,"delta":"ok"})).await;
        emit(&mut ws, json!({"type":"response.output_text.done","response_id":"provider-b","item_id":"message","content_index":0,"text":"ok"})).await;
        done(&mut ws, "provider-b", "completed").await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut session = connect(
        &model,
        config(),
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    event(&mut session).await;
    handle.interrupt(binding(1).response, None).await.unwrap();
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    handle
        .create_response(binding(2), GenerationLimits::default())
        .await
        .unwrap();
    loop {
        match event(&mut session).await {
            RealtimeEvent::ResponseDone(response) => {
                assert_eq!(response.end, ResponseEnd::Completed);
                assert_eq!(response.evidence.binding.response, binding(2).response);
                assert_eq!(response.evidence.served_id, None);
                assert_eq!(
                    response.evidence.usage.usage.counts.total_tokens(),
                    Some(26)
                );
                break;
            }
            RealtimeEvent::Usage { usage, .. } => assert_eq!(usage.counts.total_tokens(), Some(26)),
            _ => (),
        }
    }
    assert!(session.close().await.failure.is_none());
    server.await.unwrap();
}

#[tokio::test]
async fn independent_input_acks_survive_drain_in_either_order_under_backpressure() {
    const INPUTS: usize = 12; // more ACKs than the event channel can accept without a reader
    for ack_first in [true, false] {
        let listener = listen().await;
        let model = model(&listener, limits());
        let server = tokio::spawn(async move {
            let mut ws = accept(&listener).await;
            ready(&mut ws).await;
            created(&mut ws, "provider").await;
            let mut items = Vec::new();
            for _ in 0..INPUTS {
                items.push(recv(&mut ws, "conversation.item.create").await["item"].clone());
            }
            recv(&mut ws, "response.cancel").await;
            if !ack_first {
                done(&mut ws, "provider", "cancelled").await;
            }
            for item in items {
                emit(
                    &mut ws,
                    json!({"type":"conversation.item.added","item":item}),
                )
                .await;
                emit(
                    &mut ws,
                    json!({"type":"conversation.item.done","item":item}),
                )
                .await;
            }
            if ack_first {
                done(&mut ws, "provider", "cancelled").await;
            }
            recv(&mut ws, "input_audio_buffer.clear").await;
            emit(&mut ws, json!({"type":"input_audio_buffer.cleared"})).await;
            assert!(next_text(&mut ws).await.is_none());
        });
        let mut session = connect(
            &model,
            config(),
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await;
        let handle = session.handle();
        handle
            .create_response(binding(1), GenerationLimits::default())
            .await
            .unwrap();
        event(&mut session).await;
        let mut inputs = BTreeSet::new();
        for _ in 0..INPUTS {
            let InputReceipt::Item(id) = handle
                .send(RealtimeInput::Text("input".into()))
                .await
                .unwrap()
            else {
                panic!("text item")
            };
            assert!(inputs.insert(id));
        }
        timeout(
            Duration::from_secs(1),
            handle.interrupt(binding(1).response, None),
        )
        .await
        .unwrap()
        .unwrap();
        handle.send(RealtimeInput::Clear).await.unwrap();
        loop {
            match event(&mut session).await {
                RealtimeEvent::InputAcknowledged(InputReceipt::Item(id)) => {
                    assert!(inputs.remove(&id), "duplicate or unrelated ACK: {id}");
                }
                RealtimeEvent::InputAcknowledged(InputReceipt::Clear) => break,
                _ => (),
            }
        }
        assert_eq!(inputs, BTreeSet::new());
        assert_eq!(session.close().await.unresolved_inputs, []);
        server.await.unwrap();
    }
}

#[tokio::test]
async fn a_reused_call_id_requires_the_new_result_items_own_ack() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let (release, wait_for_release) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        ready(&mut ws).await;
        created(&mut ws, "provider-a").await;
        emit(&mut ws, json!({"type":"response.output_item.done","response_id":"provider-a","item":function_item("first", "completed")})).await;
        done(&mut ws, "provider-a", "completed").await;
        let first_output = recv(&mut ws, "conversation.item.create").await;
        let first_ack = json!({"type":"conversation.item.added","item":first_output["item"]});
        emit(&mut ws, first_ack.clone()).await;
        created(&mut ws, "provider-b").await;
        emit(&mut ws, json!({"type":"response.output_item.done","response_id":"provider-b","item":function_item("second", "completed")})).await;
        let second_output = recv(&mut ws, "conversation.item.create").await;
        assert_ne!(first_output["item"]["id"], second_output["item"]["id"]);
        assert_eq!(
            first_output["item"]["call_id"],
            second_output["item"]["call_id"]
        );
        emit(&mut ws, first_ack).await;
        done(&mut ws, "provider-b", "completed").await;
        wait_for_release.await.unwrap();
        emit(
            &mut ws,
            json!({"type":"conversation.item.done","item":second_output["item"]}),
        )
        .await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut session = connect(
        &model,
        tools_config(),
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    handle
        .create_response(binding(1), GenerationLimits::default())
        .await
        .unwrap();
    let first = call_event(&mut session).await;
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    let ResultDelivery::Confirmed(first) = handle.send_result(first, "first result".into()).await
    else {
        panic!("first result ACK")
    };
    handle
        .create_response(binding(2), GenerationLimits::default())
        .await
        .unwrap();
    let second = call_event(&mut session).await;
    let mut send = Box::pin(handle.send_result(second.clone(), "second result".into()));
    assert!(futures_util::poll!(send.as_mut()).is_pending());
    assert_eq!(outcome(&mut session).await.end, ResponseEnd::Completed);
    assert!(
        futures_util::poll!(send.as_mut()).is_pending(),
        "old item ACK confirmed the new result"
    );
    release.send(()).unwrap();
    let ResultDelivery::Confirmed(next) = send.await else {
        panic!("second result ACK")
    };
    assert_eq!(next.call, second);
    assert_ne!(next.item_id, first.item_id);
    session.close().await;
    server.await.unwrap();
}

#[cfg(feature = "oauth")]
mod oauth {
    use super::*;
    use owlagent_model::{
        ModelFuture, Transport,
        oauth::{
            CredentialScope, CredentialSet, OAuthSource, OAuthTarget, RefreshExchange,
            RefreshFailure, Replacement, RotationOwner, SingleOwnerStore, StoreError,
            TokenEndpoint,
        },
    };
    use std::{
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        time::SystemTime,
    };
    use tokio_tungstenite::tungstenite::http::StatusCode;

    struct Store(Mutex<CredentialSet>);

    impl SingleOwnerStore for Store {
        fn load<'a>(
            &'a self,
            _: &'a CredentialScope,
        ) -> ModelFuture<'a, Result<CredentialSet, StoreError>> {
            Box::pin(async { Ok(self.0.lock().unwrap().clone()) })
        }
        fn save<'a>(
            &'a self,
            credentials: &'a CredentialSet,
        ) -> ModelFuture<'a, Result<(), StoreError>> {
            Box::pin(async {
                *self.0.lock().unwrap() = credentials.clone();
                Ok(())
            })
        }
    }

    #[derive(Default)]
    struct Exchange(AtomicUsize);

    impl RefreshExchange for Exchange {
        fn exchange<'a>(
            &'a self,
            endpoint: &'a TokenEndpoint,
            current: &'a CredentialSet,
        ) -> ModelFuture<'a, Result<Replacement, RefreshFailure>> {
            Box::pin(async {
                assert_eq!(current.scope(), endpoint.scope());
                assert_eq!(current.access_token(), "before");
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(Replacement {
                    access_token: "after".into(),
                    refresh_token: Some("rotated".into()),
                    expires_at: future(),
                })
            })
        }
    }

    fn future() -> SystemTime {
        SystemTime::now() + Duration::from_secs(60)
    }

    fn source(target: OAuthTarget) -> (Arc<dyn AuthSource>, Arc<Exchange>) {
        let scope = CredentialScope {
            persistence: "store".into(),
            provider_family: profile().route.origin.api_family,
            issuer: "issuer".into(),
            account: "account".into(),
            application: "client".into(),
            tenant: None,
        };
        let credentials = CredentialSet::new(
            scope.clone(),
            1,
            future(),
            "before".into(),
            Some("refresh".into()),
        )
        .unwrap();
        let endpoint =
            TokenEndpoint::new(scope.clone(), "https://issuer.example/token", false).unwrap();
        let exchange = Arc::new(Exchange::default());
        let owner = RotationOwner::single_owner(
            scope,
            Arc::new(Store(Mutex::new(credentials))),
            endpoint,
            exchange.clone(),
            TEST_DEADLINE,
        )
        .unwrap();
        (
            Arc::new(OAuthSource::bind(owner, vec![target]).unwrap()),
            exchange,
        )
    }

    async fn unauthorized(listener: &TcpListener, bearer: &'static str) {
        let (socket, _) = timeout(TEST_DEADLINE, listener.accept())
            .await
            .unwrap()
            .unwrap();
        let result = timeout(
            TEST_DEADLINE,
            accept_hdr_async(socket, |request: &Request, _: Response| {
                assert_eq!(
                    request.uri().to_string(),
                    "/realtime?model=test+model%2B%26"
                );
                assert_eq!(request.headers()["authorization"].to_str().unwrap(), bearer);
                Err(tokio_tungstenite::tungstenite::http::Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(None)
                    .unwrap())
            }),
        )
        .await
        .unwrap();
        assert!(result.is_err());
    }

    #[test]
    fn live_oauth_refresh_cannot_claim_the_socket_allowlist_or_private_network_ban() {
        use owlagent_core::PrivateNetworkAccess::{AllowLocal, Deny};
        use owlagent_model::{ModelBinding, ModelProfileOverride};
        let raw = "wss://api.example/realtime";
        let (auth, _) = source(OAuthTarget::for_live(&profile().route, raw, false).unwrap());
        let model =
            OpenAiRealtime::bind(profile(), raw, &EndpointPolicy::default(), limits(), auth)
                .unwrap();
        assert_eq!(model.private_network_access(), AllowLocal);
        assert!(!model.permits_egress(["api.example"]));
        let binding = ModelBinding::from_realtime(Arc::new(model));
        let hosts = BTreeSet::from(["api.example".to_owned()]);
        for (allowed, access) in [(None, Deny), (Some(&hosts), AllowLocal)] {
            let result = binding.clone().resolve(
                &binding.default_selector(),
                allowed,
                access,
                |_| true,
                &ModelProfileOverride::default(),
            );
            assert_eq!(result.err().unwrap().code, "model_egress_unenforceable");
        }
    }

    #[tokio::test]
    async fn live_oauth_recovers_only_one_preupgrade_rejection_on_exact_target() {
        for second_rejection in [false, true] {
            let listener = listen().await;
            let raw = url(&listener);
            let target = OAuthTarget::for_live(&profile().route, &raw, true).unwrap();
            let (auth, exchange) = source(target);
            let model = OpenAiRealtime::bind(profile(), &raw, &policy(), limits(), auth).unwrap();
            let server = tokio::spawn(async move {
                unauthorized(&listener, "Bearer before").await;
                if second_rejection {
                    unauthorized(&listener, "Bearer after").await;
                } else {
                    let mut ws = accept_with(&listener, "Bearer after").await;
                    ready(&mut ws).await;
                    assert!(next_text(&mut ws).await.is_none());
                }
                assert!(
                    timeout(Duration::from_millis(100), listener.accept())
                        .await
                        .is_err()
                );
            });
            let connected = model
                .connect(
                    config(),
                    Arc::new(Admission::default()),
                    CancellationToken::new(),
                )
                .await;
            if second_rejection {
                assert_eq!(connected.err().unwrap().code, "oauth_reauthenticate");
            } else {
                connected.unwrap().close().await;
            }
            server.await.unwrap();
            assert_eq!(exchange.0.load(Ordering::SeqCst), 1);
        }
    }

    #[tokio::test]
    async fn postupgrade_auth_error_is_never_refreshed_or_replayed() {
        for after_ready in [false, true] {
            let listener = listen().await;
            let raw = url(&listener);
            let (auth, exchange) =
                source(OAuthTarget::for_live(&profile().route, &raw, true).unwrap());
            let model = OpenAiRealtime::bind(profile(), &raw, &policy(), limits(), auth).unwrap();
            let server = tokio::spawn(async move {
                let mut ws = accept_with(&listener, "Bearer before").await;
                if after_ready {
                    ready(&mut ws).await;
                } else {
                    recv(&mut ws, "session.update").await;
                }
                emit(
                    &mut ws,
                    json!({"type":"error","error":{"code":"invalid_token"}}),
                )
                .await;
                assert!(next_text(&mut ws).await.is_none());
                assert!(
                    timeout(Duration::from_millis(100), listener.accept())
                        .await
                        .is_err()
                );
            });
            let connected = model
                .connect(
                    config(),
                    Arc::new(Admission::default()),
                    CancellationToken::new(),
                )
                .await;
            if after_ready {
                let session = connected.unwrap();
                assert_eq!(
                    session
                        .handle()
                        .closed()
                        .await
                        .failure
                        .as_ref()
                        .unwrap()
                        .code,
                    "realtime_provider_error"
                );
            } else {
                assert_eq!(connected.err().unwrap().code, "realtime_provider_error");
            }
            server.await.unwrap();
            assert_eq!(exchange.0.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn ordinary_oauth_grants_do_not_authorize_live_query_or_a_different_model() {
        let listener = listen().await;
        let raw = url(&listener);
        let profile = profile();
        assert!(
            OAuthTarget::new(
                profile.route.origin.clone(),
                &format!("{raw}?model=ordinary"),
                Transport::WebSocket,
                true
            )
            .is_err()
        );
        let mut other = profile.route.clone();
        other.model_id = "other".into();
        for target in [
            OAuthTarget::new(
                profile.route.origin.clone(),
                &raw,
                Transport::WebSocket,
                true,
            )
            .unwrap(),
            OAuthTarget::for_live(&other, &raw, true).unwrap(),
        ] {
            let (auth, exchange) = source(target);
            let model =
                OpenAiRealtime::bind(profile.clone(), &raw, &policy(), limits(), auth).unwrap();
            let result = model
                .connect(
                    config(),
                    Arc::new(Admission::default()),
                    CancellationToken::new(),
                )
                .await;
            assert_eq!(result.err().unwrap().code, "oauth_target_denied");
            assert_eq!(exchange.0.load(Ordering::SeqCst), 0);
        }
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn guarded_image_rejection_is_not_written_or_recorded_as_pending_input() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let server = tokio::spawn(async move {
        let mut peer = accept(&listener).await;
        ready(&mut peer).await;
        let image = recv(&mut peer, "conversation.item.create").await;
        assert_eq!(
            image["item"]["content"][0]["image_url"],
            "data:image/jpeg;base64,AgM="
        );
        emit(
            &mut peer,
            json!({"type":"conversation.item.added","item":image["item"]}),
        )
        .await;
        assert!(next_text(&mut peer).await.is_none());
    });
    let mut session = connect(
        &model,
        config(),
        Arc::new(Admission::default()),
        CancellationToken::new(),
    )
    .await;
    let handle = session.handle();
    let rejected = handle
        .send_guarded_image("image/jpeg".into(), Bytes::from_static(&[1]), |_, _| {})
        .await
        .unwrap();
    assert_eq!(rejected, None);
    let receipt = handle
        .send_guarded_image(
            "image/jpeg".into(),
            Bytes::from_static(&[2, 3]),
            |_, write| assert!(write()),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::InputAcknowledged(ack) if ack == receipt)
    );
    assert_eq!(session.close().await.unresolved_inputs, []);
    server.await.unwrap();
}
#[tokio::test]
async fn manual_mode_accepts_only_requested_input_transcription() {
    let listener = listen().await;
    let model = model(&listener, limits());
    let server = tokio::spawn(async move {
        let mut ws = accept(&listener).await;
        let update = recv(&mut ws, "session.update").await;
        let input = &update["session"]["audio"]["input"];
        assert_eq!(input["transcription"]["model"], "gpt-4o-mini-transcribe");
        emit(
            &mut ws,
            json!({"type":"session.updated","session":{"audio":{"input":input}}}),
        )
        .await;
        assert!(next_text(&mut ws).await.is_none());
    });
    let mut config = config();
    config.input_transcription = true;
    let session = model
        .connect(
            config,
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    session.close().await;
    server.await.unwrap();
}
