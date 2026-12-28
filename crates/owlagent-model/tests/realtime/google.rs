use super::{
    Admission, BudgetLog, Peer, TEST_DEADLINE, common, emit, event, limits, listen, next_text,
    policy, profile, tools_config,
};
use bytes::Bytes;
use owlagent_model::{
    BudgetDisposition, CancellationToken, GenerationLimits, ModelProfile,
    adapters::{
        StaticApiKey,
        google::{
            GoogleDeployment,
            realtime::{GoogleRealtime, GoogleRealtimeOptions},
        },
    },
    realtime::{
        OutputMode, RealtimeAudioFormat, RealtimeBinding, RealtimeEvent, RealtimeHistoryRole,
        RealtimeHistoryTurn, RealtimeInput, RealtimeResultImage, RealtimeToolResult, ResponseEnd,
        ResultDelivery,
    },
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{Request, Response},
};

fn bound(
    listener: &TcpListener,
    dialect: &str,
    options: GoogleRealtimeOptions,
) -> (GoogleRealtime, ModelProfile) {
    let mut profile = profile();
    profile.route.model_id = "gemini-fixture".into();
    profile.route.dialect = dialect.into();
    profile.route.origin.adapter = "google".into();
    profile.route.origin.api_family = dialect.into();
    let (deployment, header, secret) = if dialect == "google-vertex" {
        (
            GoogleDeployment::Vertex {
                project: "project".into(),
                location: "us-central1".into(),
            },
            "authorization",
            "Bearer [REDACTED]",
        )
    } else {
        (
            GoogleDeployment::GenerativeLanguage,
            "x-goog-api-key",
            "[REDACTED]",
        )
    };
    let model = GoogleRealtime::bind(
        profile.clone(),
        deployment,
        Some(&format!("ws://{}", listener.local_addr().unwrap())),
        options,
        &policy(),
        limits(),
        Arc::new(
            StaticApiKey::header(header, secret)
                .unwrap()
                .with_account("account"),
        ),
    )
    .unwrap();
    (model, profile)
}

fn binding(profile: &ModelProfile, n: u32) -> RealtimeBinding {
    let binding = common::request(profile, n).binding;
    RealtimeBinding {
        run: binding.run,
        response: binding.response,
        route: binding.route,
        contribution: binding.contribution,
    }
}

async fn accept(listener: &TcpListener, expected_path: &str, credential: &str) -> Peer {
    let (socket, _) = timeout(TEST_DEADLINE, listener.accept())
        .await
        .unwrap()
        .unwrap();
    accept_hdr_async(socket, |request: &Request, response: Response| {
        assert_eq!(request.uri().to_string(), expected_path);
        assert!(request.headers().contains_key(credential));
        Ok(response)
    })
    .await
    .unwrap()
}

async fn receive(peer: &mut Peer) -> Value {
    serde_json::from_str(&next_text(peer).await.expect("expected Live client frame")).unwrap()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "track wire order across admission, media and result delivery"
)]
async fn vertex_manual_turn_fences_writes_and_reports_unconfirmed_multimodal_result() {
    let listener = listen().await;
    let (model, profile) = bound(
        &listener,
        "google-vertex",
        GoogleRealtimeOptions {
            thinking_budget: Some(128),
            non_blocking_tools: true,
            ..Default::default()
        },
    );
    let admission = Arc::new(Admission::default());
    let gate = admission.clone();
    let (staged, staged_rx) = oneshot::channel();
    let (no_write, no_write_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut peer = accept(
            &listener,
            "/ws/google.cloud.aiplatform.v1beta1.LlmBidiService/BidiGenerateContent",
            "authorization",
        )
        .await;
        let setup = receive(&mut peer).await;
        assert_eq!(
            setup["setup"]["model"],
            "projects/project/locations/us-central1/publishers/google/models/gemini-fixture"
        );
        assert_eq!(
            setup["setup"]["generationConfig"],
            json!({"responseModalities":["AUDIO"],"thinkingConfig":{"thinkingBudget":128},"maxOutputTokens":100})
        );
        assert_eq!(
            setup["setup"]["tools"][0]["functionDeclarations"][0]["behavior"],
            "NON_BLOCKING"
        );
        assert_eq!(setup["setup"]["inputAudioTranscription"], json!({}));
        assert_eq!(setup["setup"]["outputAudioTranscription"], json!({}));
        assert_eq!(
            setup["setup"]["realtimeInputConfig"]["automaticActivityDetection"]["disabled"],
            true
        );
        emit(&mut peer, json!({"setupComplete":{}})).await;
        assert_eq!(
            receive(&mut peer).await["clientContent"],
            json!({"turnComplete":false,"turns":[{"role":"model","parts":[{"text":"earlier"}]}]})
        );
        staged_rx.await.unwrap();
        assert_eq!(gate.calls(), 0);
        assert!(
            timeout(Duration::from_millis(30), next_text(&mut peer))
                .await
                .is_err()
        );
        no_write.send(()).unwrap();
        assert_eq!(
            receive(&mut peer).await,
            json!({"realtimeInput":{"activityStart":{}}})
        );
        assert_eq!(gate.calls(), 1);
        assert_eq!(receive(&mut peer).await["realtimeInput"]["text"], "look");
        assert_eq!(
            receive(&mut peer).await["realtimeInput"]["audio"]["mimeType"],
            "audio/pcm;rate=16000"
        );
        assert_eq!(
            receive(&mut peer).await["realtimeInput"]["video"]["mimeType"],
            "image/jpeg"
        );
        assert_eq!(
            receive(&mut peer).await,
            json!({"realtimeInput":{"activityEnd":{}}})
        );
        emit(
            &mut peer,
            json!({"toolCall":{"functionCalls":[
                {"id":"tool-id","name":"tool","args":{"n":1}},
                {"id":"late-tool-id","name":"tool","args":{"n":2}},
            ]}}),
        )
        .await;
        let response = receive(&mut peer).await;
        let result = &response["toolResponse"]["functionResponses"][0];
        assert_eq!(result["id"], "tool-id");
        assert_eq!(result["scheduling"], "INTERRUPT");
        assert_eq!(
            result["parts"][0]["inlineData"],
            json!({"mimeType":"image/png","data":"AQID"})
        );
        emit(&mut peer, json!({"serverContent":{"modelTurn":{"parts":[{"inlineData":{"mimeType":"audio/pcm;rate=24000","data":"AAA="}}]},"inputTranscription":{"text":"look"},"outputTranscription":{"text":"seen"}}})).await;
        emit(&mut peer, json!({"serverContent":{"turnComplete":true},"usageMetadata":{"promptTokenCount":4,"responseTokenCount":3,"totalTokenCount":7,"responseTokensDetails":[{"modality":"AUDIO","tokenCount":3}]}})).await;
        assert!(next_text(&mut peer).await.is_none());
    });
    let mut config = tools_config();
    config.output = OutputMode::Audio;
    let history = owlagent_model::realtime::RealtimeHistory::default();
    config.history_cursor = Some(history.clone());
    config.input_transcription = true;
    config.input_audio = Some(RealtimeAudioFormat::Pcm16Mono {
        sample_rate_hz: 16_000,
    });
    config.history.push(RealtimeHistoryTurn {
        role: RealtimeHistoryRole::Assistant,
        text: "earlier".into(),
    });
    let mut session = model
        .connect(config, admission.clone(), CancellationToken::new())
        .await
        .unwrap();
    let handle = session.handle();
    handle
        .send(RealtimeInput::Text("look".into()))
        .await
        .unwrap();
    handle
        .send(RealtimeInput::Audio(Bytes::from_static(&[0, 0])))
        .await
        .unwrap();
    handle
        .send(RealtimeInput::Image {
            mime: "image/jpeg".into(),
            bytes: Bytes::from_static(&[255, 216, 255, 217]),
        })
        .await
        .unwrap();
    assert!(
        handle
            .create_response(
                binding(&profile, 1),
                GenerationLimits {
                    usage_exhausted: true,
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    staged.send(()).unwrap();
    no_write_rx.await.unwrap();
    handle
        .create_response(binding(&profile, 1), GenerationLimits::default())
        .await
        .unwrap();
    let call = loop {
        if let RealtimeEvent::FunctionCall { call, .. } = event(&mut session).await {
            break call;
        }
    };
    let output = RealtimeToolResult {
        output: "tool output".into(),
        images: vec![RealtimeResultImage {
            id: "image".into(),
            mime: "image/png".into(),
            bytes: Bytes::from_static(&[1, 2, 3]),
        }],
    };
    let ResultDelivery::Unconfirmed(delivery) = handle.send_result(call.clone(), output).await
    else {
        panic!("Live has no result acknowledgement");
    };
    assert_eq!(delivery.call, call);
    let (mut audio, mut transcript) = (false, false);
    let mut cancelled = None;
    loop {
        match event(&mut session).await {
            RealtimeEvent::AudioDelta { audio: bytes, .. } => audio = bytes.as_ref() == [0, 0],
            RealtimeEvent::InputTranscriptDone { text, .. } => transcript = text == "look",
            RealtimeEvent::ToolCallsCancelled { calls } => {
                let [call] = calls.try_into().expect("one late tool");
                cancelled = Some(call);
            }
            RealtimeEvent::ResponseDone(outcome) => {
                assert_eq!(outcome.end, ResponseEnd::Completed);
                assert_eq!(outcome.evidence.usage.usage.counts.total_tokens(), Some(7));
                break;
            }
            _ => (),
        }
    }
    assert!(audio && transcript);
    assert_eq!(history.take_input(), (2, vec!["look".into()]));
    assert!(matches!(
        handle
            .send_result(
                cancelled.expect("late tool cancelled"),
                "must not trigger another turn".into()
            )
            .await,
        ResultDelivery::NotSent(_)
    ));
    assert_eq!(admission.calls(), 1);
    assert_eq!(session.close().await.unresolved_results, [delivery]);
    assert!(
        matches!(admission.log().as_slice(), [BudgetLog::Finished(_, disposition)] if matches!(disposition.as_ref(), BudgetDisposition::Settle(_)))
    );
    server.await.unwrap();
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "exercise rotation, reconnect repair and stale call fencing together"
)]
async fn proactive_gla_resumes_by_handle_and_repairs_lost_call_inside_original_admission() {
    let listener = listen().await;
    let (model, profile) = bound(
        &listener,
        "google-gla",
        GoogleRealtimeOptions {
            proactive_audio: true,
            ..Default::default()
        },
    );
    let admission = Arc::new(Admission::default());
    let gate = admission.clone();
    let (received_call, received_call_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let path = "/ws/google.ai.generativelanguage.v1alpha.GenerativeService.BidiGenerateContent";
        let mut peer = accept(&listener, path, "x-goog-api-key").await;
        let setup = receive(&mut peer).await;
        assert_eq!(
            setup["setup"]["proactivity"],
            json!({"proactiveAudio":true})
        );
        assert_eq!(
            setup["setup"]["tools"][0]["functionDeclarations"][0]["behavior"],
            "BLOCKING"
        );
        emit(&mut peer, json!({"setupComplete":{}})).await;
        emit(
            &mut peer,
            json!({"sessionResumptionUpdate":{"resumable":true,"newHandle":"resume-fixture"}}),
        )
        .await;
        emit(&mut peer, json!({"goAway":{"timeLeft":"1s"}})).await;
        let mut peer = accept(&listener, path, "x-goog-api-key").await;
        assert_eq!(
            receive(&mut peer).await["setup"]["sessionResumption"]["handle"],
            "resume-fixture"
        );
        emit(&mut peer, json!({"setupComplete":{}})).await;
        assert_eq!(
            receive(&mut peer).await,
            json!({"realtimeInput":{"activityStart":{}}})
        );
        assert_eq!(receive(&mut peer).await["realtimeInput"]["text"], "first");
        assert_eq!(
            receive(&mut peer).await,
            json!({"realtimeInput":{"activityEnd":{}}})
        );
        emit(
            &mut peer,
            json!({"toolCall":{"functionCalls":[{"id":"lost","name":"tool","args":{}}]}}),
        )
        .await;
        received_call_rx.await.unwrap();
        emit(
            &mut peer,
            json!({"sessionResumptionUpdate":{"resumable":true,"newHandle":"repair-fixture"}}),
        )
        .await;
        drop(peer);
        let mut peer = accept(&listener, path, "x-goog-api-key").await;
        assert_eq!(
            receive(&mut peer).await["setup"]["sessionResumption"]["handle"],
            "repair-fixture"
        );
        emit(&mut peer, json!({"setupComplete":{}})).await;
        let frame = receive(&mut peer).await;
        assert_eq!(frame["toolResponse"]["functionResponses"][0]["id"], "lost");
        assert!(frame["toolResponse"]["functionResponses"][0]["response"]["error"].is_string());
        assert_eq!(gate.calls(), 1);
        assert_eq!(gate.log(), []);
        emit(&mut peer, json!({"serverContent":{"turnComplete":true}})).await;
        assert!(next_text(&mut peer).await.is_none());
    });
    let mut config = tools_config();
    config.output = OutputMode::Audio;
    let mut session = model
        .connect(config, admission.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: true
        }
    ));
    let handle = session.handle();
    handle
        .send(RealtimeInput::Text("first".into()))
        .await
        .unwrap();
    handle
        .create_response(binding(&profile, 1), GenerationLimits::default())
        .await
        .unwrap();
    let call = loop {
        if let RealtimeEvent::FunctionCall { call, .. } = event(&mut session).await {
            break call;
        }
    };
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::FunctionBatchReady { .. }
    ));
    received_call.send(()).unwrap();
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::ToolCallsCancelled { calls } if calls == [call.clone()])
    );
    assert!(
        matches!(event(&mut session).await, RealtimeEvent::ResponseDone(outcome) if outcome.end == ResponseEnd::Interrupted)
    );
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: false
        }
    ));
    assert!(matches!(
        handle.send_result(call, "must not replay".into()).await,
        ResultDelivery::NotSent(_)
    ));
    session.close().await;
    server.await.unwrap();
}

async fn expect_text_turn(peer: &mut Peer, expected: &str) {
    assert_eq!(
        receive(peer).await,
        json!({"realtimeInput":{"activityStart":{}}})
    );
    assert_eq!(receive(peer).await["realtimeInput"]["text"], expected);
    assert_eq!(
        receive(peer).await,
        json!({"realtimeInput":{"activityEnd":{}}})
    );
}

#[tokio::test]
async fn spoken_input_precedes_the_answer_in_history_and_cold_reconnect() {
    let listener = listen().await;
    let (model, profile) = bound(&listener, "google-gla", GoogleRealtimeOptions::default());
    let server = tokio::spawn(async move {
        let path = "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
        let mut old = accept(&listener, path, "x-goog-api-key").await;
        assert_eq!(
            receive(&mut old).await["setup"]["inputAudioTranscription"],
            json!({})
        );
        emit(&mut old, json!({"setupComplete":{}})).await;
        assert!(receive(&mut old).await["realtimeInput"]["activityStart"].is_object());
        assert_eq!(
            receive(&mut old).await["realtimeInput"]["audio"]["mimeType"],
            "audio/pcm;rate=16000"
        );
        assert!(receive(&mut old).await["realtimeInput"]["activityEnd"].is_object());
        for text in ["spoken ", "question"] {
            emit(
                &mut old,
                json!({"serverContent":{"inputTranscription":{"text":text}}}),
            )
            .await;
        }
        emit(&mut old, json!({"serverContent":{"modelTurn":{"parts":[{"text":"answer"}]},"turnComplete":true}})).await;
        emit(&mut old, json!({"goAway":{"timeLeft":"1s"}})).await;
        let mut new = accept(&listener, path, "x-goog-api-key").await;
        assert_eq!(
            receive(&mut new).await["setup"]["sessionResumption"],
            json!({})
        );
        emit(&mut new, json!({"setupComplete":{}})).await;
        assert_eq!(
            receive(&mut new).await["clientContent"],
            json!({"turnComplete":false,"turns":[
                {"role":"user","parts":[{"text":"spoken question"}]},
                {"role":"model","parts":[{"text":"answer"}]}
            ]})
        );
        assert!(next_text(&mut new).await.is_none());
    });
    let history = owlagent_model::realtime::RealtimeHistory::default();
    let mut config = tools_config();
    config.history_cursor = Some(history.clone());
    config.input_transcription = true;
    config.input_audio = Some(RealtimeAudioFormat::Pcm16Mono {
        sample_rate_hz: 16_000,
    });
    let mut session = model
        .connect(
            config,
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let handle = session.handle();
    handle
        .send(RealtimeInput::Audio(Bytes::from_static(&[0, 0])))
        .await
        .unwrap();
    handle
        .create_response(binding(&profile, 1), GenerationLimits::default())
        .await
        .unwrap();
    assert_eq!(
        super::outcome(&mut session).await.end,
        ResponseEnd::Completed
    );
    assert_eq!(history.take_input(), (2, vec!["spoken question".into()]));
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: false
        }
    ));
    session.close().await;
    server.await.unwrap();
}

#[tokio::test]
async fn stale_live_handle_uses_confirmed_seed_and_preserves_uncertain_input() {
    let listener = listen().await;
    let (model, profile) = bound(&listener, "google-gla", GoogleRealtimeOptions::default());
    let server = tokio::spawn(async move {
        let path = "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
        let mut old = accept(&listener, path, "x-goog-api-key").await;
        receive(&mut old).await;
        emit(&mut old, json!({"setupComplete":{}})).await;
        let seed = receive(&mut old).await;
        emit(
            &mut old,
            json!({"sessionResumptionUpdate":{"resumable":true,"newHandle":"stale"}}),
        )
        .await;
        expect_text_turn(&mut old, "uncertain input").await;
        drop(old);

        let mut new = accept(&listener, path, "x-goog-api-key").await;
        assert_eq!(
            receive(&mut new).await["setup"]["sessionResumption"],
            json!({})
        );
        emit(&mut new, json!({"setupComplete":{}})).await;
        assert_eq!(receive(&mut new).await, seed);
        expect_text_turn(&mut new, "next input").await;
        emit(&mut new, json!({"serverContent":{"turnComplete":true}})).await;
        emit(
            &mut new,
            json!({"sessionResumptionUpdate":{"resumable":true,"newHandle":"fresh"}}),
        )
        .await;
        for _ in 0..2 {
            emit(&mut new, json!({"goAway":{"timeLeft":"1s"}})).await;
            new = accept(&listener, path, "x-goog-api-key").await;
            assert_eq!(
                receive(&mut new).await["setup"]["sessionResumption"]["handle"],
                "fresh"
            );
            emit(&mut new, json!({"setupComplete":{}})).await;
        }
        assert!(next_text(&mut new).await.is_none());
    });
    let mut config = tools_config();
    config.output = OutputMode::Audio;
    config.history.push(RealtimeHistoryTurn {
        role: RealtimeHistoryRole::User,
        text: "confirmed seed".into(),
    });
    let admission = Arc::new(Admission::default());
    let mut session = model
        .connect(config, admission.clone(), CancellationToken::new())
        .await
        .unwrap();
    let handle = session.handle();
    let receipt = handle
        .send(RealtimeInput::Text("uncertain input".into()))
        .await
        .unwrap();
    handle
        .create_response(binding(&profile, 1), GenerationLimits::default())
        .await
        .unwrap();
    assert_eq!(
        super::outcome(&mut session).await.end,
        ResponseEnd::Interrupted
    );
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: false
        }
    ));
    handle
        .send(RealtimeInput::Text("next input".into()))
        .await
        .unwrap();
    handle
        .create_response(binding(&profile, 2), GenerationLimits::default())
        .await
        .unwrap();
    assert_eq!(
        super::outcome(&mut session).await.end,
        ResponseEnd::Completed
    );
    for _ in 0..2 {
        assert!(matches!(
            event(&mut session).await,
            RealtimeEvent::Reconnected {
                state_restored: true
            }
        ));
    }
    assert_eq!(admission.calls(), 2);
    assert_eq!(session.close().await.unresolved_inputs, [receipt]);
    server.await.unwrap();
}
#[tokio::test]
async fn flushed_desktop_frames_advance_delivery_and_allow_confirmed_rotation() {
    let listener = listen().await;
    let (model, _) = bound(&listener, "google-gla", GoogleRealtimeOptions::default());
    let server = tokio::spawn(async move {
        let path = "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
        let mut old = accept(&listener, path, "x-goog-api-key").await;
        receive(&mut old).await;
        emit(&mut old, json!({"setupComplete":{}})).await;
        for _ in 0..2 {
            assert!(receive(&mut old).await["realtimeInput"]["video"].is_object());
        }
        emit(
            &mut old,
            json!({"sessionResumptionUpdate":{"resumable":true,"newHandle":"current"}}),
        )
        .await;
        emit(&mut old, json!({"goAway":{"timeLeft":"1s"}})).await;
        let mut new = accept(&listener, path, "x-goog-api-key").await;
        assert_eq!(
            receive(&mut new).await["setup"]["sessionResumption"]["handle"],
            "current"
        );
        emit(&mut new, json!({"setupComplete":{}})).await;
        let _ = next_text(&mut new).await;
    });
    let mut session = model
        .connect(
            tools_config(),
            Arc::new(Admission::default()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        let receipt = session
            .handle()
            .send_guarded_image(
                "image/jpeg".into(),
                Bytes::from_static(&[255, 216, 255, 217]),
                |_, write| assert!(write()),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(event(&mut session).await,RealtimeEvent::InputAcknowledged(r) if r==receipt)
        );
    }
    assert!(matches!(
        event(&mut session).await,
        RealtimeEvent::Reconnected {
            state_restored: true
        }
    ));
    assert_eq!(session.close().await.unresolved_inputs, []);
    server.await.unwrap();
}

#[tokio::test]
async fn failed_manual_turn_retains_all_receipts_and_never_finishes_twice() {
    // activityStart, first text, activityEnd (after both texts).
    for failed in [0, 1, 3] {
        let listener = listen().await;
        let (model, profile) = bound(&listener, "google-gla", GoogleRealtimeOptions::default());
        let server = tokio::spawn(async move {
            let path =
                "/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent";
            let mut old = accept(&listener, path, "x-goog-api-key").await;
            receive(&mut old).await;
            emit(&mut old, json!({"setupComplete":{}})).await;
            for _ in 0..failed {
                receive(&mut old).await;
            }
            let mut new = accept(&listener, path, "x-goog-api-key").await;
            receive(&mut new).await;
            emit(&mut new, json!({"setupComplete":{}})).await;
            assert!(receive(&mut new).await["realtimeInput"]["activityStart"].is_object());
            assert_eq!(receive(&mut new).await["realtimeInput"]["text"], "next");
            assert!(receive(&mut new).await["realtimeInput"]["activityEnd"].is_object());
            emit(&mut new, json!({"serverContent":{"turnComplete":true}, "usageMetadata":{"promptTokenCount":1,"responseTokenCount":2,"totalTokenCount":3}})).await;
            assert!(next_text(&mut new).await.is_none());
        });
        let admission = Arc::new(Admission::default());
        let mut session = model
            .fail_turn_write(failed)
            .connect(tools_config(), admission.clone(), CancellationToken::new())
            .await
            .unwrap();
        let handle = session.handle();
        let a = handle.send(RealtimeInput::Text("a".into())).await.unwrap();
        let b = handle.send(RealtimeInput::Text("b".into())).await.unwrap();
        let error = handle
            .create_response(binding(&profile, 1), GenerationLimits::default())
            .await
            .unwrap_err();
        let evidence = error.evidence.unwrap();
        assert_eq!(evidence.binding.response, binding(&profile, 1).response);
        assert!(matches!(
            event(&mut session).await,
            RealtimeEvent::Reconnected {
                state_restored: false
            }
        ));
        handle
            .send(RealtimeInput::Text("next".into()))
            .await
            .unwrap();
        handle
            .create_response(binding(&profile, 2), GenerationLimits::default())
            .await
            .unwrap();
        let outcome = super::outcome(&mut session).await;
        assert_eq!(
            outcome.evidence.binding.response,
            binding(&profile, 2).response
        );
        assert_eq!(outcome.end, ResponseEnd::Completed);
        let close = session.close().await;
        assert_eq!(close.unresolved_inputs, [a, b]);
        assert_eq!(
            close.unresolved_generation.as_deref(),
            Some(evidence.as_ref())
        );
        assert_eq!(admission.calls(), 2);
        server.await.unwrap();
    }
}
