mod common;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use futures_util::StreamExt;
use owlagent_core::{
    Annotations, BytesValue, CallArguments, CallDisposition, CanonicalHistory, Content, InputId,
    InputKey, InputSource, MediaSource, Message, ModelRequest, ModelResponse, NativeToolCallPart,
    NativeToolResultPart, OutputSettlement, ProviderOrigin, RequestPart, ResponseId, ResponsePart,
    ResponseStatus, ToolReturnPart,
};
use owlagent_model::{
    BudgetDisposition, CacheTtl, CancellationToken, EstablishError, FinishReason, Model,
    ModelCapabilities, ModelProfile, ModelStreamEvent, ModelStreamOutcome, OutputRequirement,
    PrimaryFailureCause, PrimaryFailureKind as FailureKind, ProjectionOptions, PromptCacheConfig,
    ReplayRequirements, ResponseCandidate, StreamDisposition, Support, ToolDefinition,
    TransientInstruction,
    adapters::{
        AuthSource, CallbackAuth, EndpointPolicy, ScopedHeaders, StaticApiKey, TransportLimits,
        anthropic::{AnthropicMessages, MessagesOptions, PublicEncryptedBlock},
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent, GoogleSchema},
    },
    prepare,
};
use serde_json::{Value, json};

use common::{
    Admission, BudgetLog, failure, history, options, request_with,
    wire::{Action, HttpRequest, Observed, Segment, Wire, sse},
};

fn profile() -> ModelProfile {
    ModelProfile {
        route: owlagent_model::ModelRoute {
            scope: "fixture".into(),
            dialect: "fixture".into(),
            model_id: "model-a".into(),
            origin: ProviderOrigin {
                adapter: String::new(),
                api_family: String::new(),
                endpoint_or_deployment: String::new(),
                account: Some("test-account".into()),
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities {
            http: Support::Yes,
            function_tools: Support::Yes,
            strict_tools: Support::Yes,
            native_tools: Support::Yes,
            tool_choice: Support::Yes,
            parallel_tools: Support::Yes,
            output_tool: Support::Yes,
            native_json_schema: Support::Yes,
            native_json_object: Support::Yes,
            forced_output_choice: Support::Yes,
            thinking_control: Support::Yes,
            reasoning_replay: Support::Yes,
            cache_breakpoints: Support::Yes,
            media_bytes: Support::Yes,
            media_url: Support::Yes,
            provider_file: Support::Yes,
            output_limit: Some(2048),
            max_cache_breakpoints: Some(9),
            instruction_roles: Some(BTreeSet::from(["system".into()])),
            image_mime: Some(BTreeSet::from(["image/png".into(), "image/svg+xml".into()])),
            document_mime: Some(BTreeSet::from(["application/pdf".into()])),
            native_tool_kinds: Some(BTreeSet::from([
                "web_search".into(),
                "code_execution".into(),
            ])),
            ..ModelCapabilities::default()
        },
    }
}

fn policy(wire: &Wire) -> EndpointPolicy {
    EndpointPolicy {
        allowed_hosts: Some(vec![format!("127.0.0.1:{}", wire.port())]),
        allow_loopback_cleartext: true,
        private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
        ..EndpointPolicy::default()
    }
}

fn auth(name: &str, value: &str) -> Arc<dyn AuthSource> {
    Arc::new(
        StaticApiKey::header(name, value)
            .unwrap()
            .with_account("test-account"),
    )
}

fn anthropic(wire: &Wire, options: MessagesOptions) -> AnthropicMessages {
    AnthropicMessages::bind(
        profile(),
        Some(&wire.http("")),
        options,
        &policy(wire),
        TransportLimits::default(),
        auth("x-api-key", "anthropic-test-secret"),
    )
    .unwrap()
}

fn vertex(location: &str) -> GoogleDeployment {
    GoogleDeployment::Vertex {
        project: "example-project".into(),
        location: location.into(),
    }
}

fn google(
    wire: &Wire,
    deployment: GoogleDeployment,
    options: GenerateContentOptions,
) -> GoogleGenerateContent {
    let auth = match &deployment {
        GoogleDeployment::Vertex { .. } => auth("authorization", "Bearer vertex-test-secret"),
        GoogleDeployment::GenerativeLanguage => auth("x-goog-api-key", "google-test-secret"),
    };
    GoogleGenerateContent::bind(
        profile(),
        deployment,
        Some(&wire.http("")),
        options,
        &policy(wire),
        TransportLimits::default(),
        auth,
    )
    .unwrap()
}

fn tool(name: &str) -> ToolDefinition {
    ToolDefinition::Function {
        name: name.into(),
        input_schema: json!({"type":"object","properties":{}}),
        description: None,
        strict: owlagent_model::Strictness::Auto,
        defer_loading: false,
    }
}

fn user(number: u32, content: Vec<Content>) -> RequestPart {
    RequestPart::UserInput {
        input: InputKey {
            source: InputSource::new("user"),
            input_id: InputId::new(format!("input-{number}")),
        },
        content,
        annotations: Annotations::new(),
    }
}

fn message(parts: Vec<RequestPart>) -> Message {
    Message::Request(ModelRequest {
        parts,
        annotations: Annotations::new(),
    })
}

fn dialog() -> CanonicalHistory {
    let mut h = history();
    h.messages
        .push(message(vec![user(1, vec![Content::Text("hello".into())])]));
    h
}

fn retain(history: &mut CanonicalHistory, candidate: &ResponseCandidate) -> ReplayRequirements {
    history.messages.push(Message::Response(ModelResponse {
        id: candidate.id.clone(),
        provider_response_id: candidate.metadata.provider_response_id.clone(),
        status: ResponseStatus::Accepted,
        parts: candidate.parts.clone(),
        annotations: Annotations::new(),
    }));
    ReplayRequirements {
        response_origins: BTreeMap::from([(
            candidate.id.clone(),
            candidate.metadata.origin.clone(),
        )]),
        ..ReplayRequirements::default()
    }
}

fn http(wire: &Wire, index: usize) -> HttpRequest {
    let Observed::Http(request) = wire.traffic().into_iter().nth(index).unwrap() else {
        panic!()
    };
    request
}

async fn run(
    model: &dyn Model,
    history: &CanonicalHistory,
    options: owlagent_model::ProjectionOptions,
) -> Result<ModelStreamOutcome, EstablishError> {
    let stream = model
        .stream(
            request_with(
                model.profile(),
                history.messages.len().try_into().unwrap(),
                history,
                options,
            ),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await?;
    Ok(stream.collect().await)
}

fn completed(outcome: ModelStreamOutcome) -> Box<ResponseCandidate> {
    let StreamDisposition::Completed(candidate) = outcome.disposition else {
        panic!("{outcome:?}");
    };
    candidate
}

fn anth_start(usage: Value) -> Value {
    let mut frame = json!({"type":"message_start","message":{"id":"msg_1","model":"claude-served","content":[]}});
    frame["message"]["usage"] = usage;
    frame
}

fn anth_block(index: usize, value: Value) -> Segment {
    let mut frame = json!({"type":"content_block_start","index":index});
    frame["content_block"] = value;
    sse(&frame)
}

fn anth_delta(index: usize, value: Value) -> Segment {
    let mut frame = json!({"type":"content_block_delta","index":index});
    frame["delta"] = value;
    sse(&frame)
}

fn anth_stop(index: usize) -> Segment {
    sse(&json!({"type":"content_block_stop","index":index}))
}

fn anth_end(reason: &str, usage: Value) -> [Segment; 2] {
    [
        {
            let mut frame = json!({"type":"message_delta","delta":{"stop_reason":reason}});
            frame["usage"] = usage;
            sse(&frame)
        },
        sse(&json!({"type":"message_stop"})),
    ]
}

fn anth_ok() -> Action {
    Action::sse(
        std::iter::once(sse(&anth_start(json!({}))))
            .chain(anth_end("end_turn", json!({})))
            .collect(),
    )
}

fn g_frame(parts: Value, finish: Value, usage: Value) -> Value {
    let mut frame = json!({"responseId":"google-response","modelVersion":"gemini-served","candidates":[{"index":0,"content":{"role":"model"}}]});
    frame["candidates"][0]["content"]["parts"] = parts;
    frame["candidates"][0]["finishReason"] = finish;
    frame["usageMetadata"] = usage;
    frame
}

fn g_ok() -> Action {
    Action::sse(vec![sse(&g_frame(json!([]), json!("STOP"), Value::Null))])
}

fn fragmented_anthropic_json() -> Action {
    let mut bytes = format!("\u{feff}: ignored\r\n\r\nevent: message_start\r\ndata: {{\"type\":\"message_start\",\r\ndata: \"message\":{}}}\r\n\r\n", anth_start(json!({"input_tokens":3,"cache_read_input_tokens":100,"cache_creation_input_tokens":20,"cache_creation":{"ephemeral_5m_input_tokens":16,"ephemeral_1h_input_tokens":4},"speed":"fast","output_tokens":1}))["message"]).into_bytes();
    bytes.extend_from_slice(b"data: {\"type\":\"ping\"}\n\n");
    let text =
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}});
    bytes.extend_from_slice(format!("data: {text}\r\n\r\n").as_bytes());
    Action::sse(
        bytes
            .into_iter()
            .map(|b| Segment::Data(vec![b]))
            .chain([
                anth_delta(
                    0,
                    json!({"type":"text_delta","text":r#"{"answer":"naïve "#}),
                ),
                anth_delta(
                    0,
                    json!({"type":"citations_delta","citation":{"type":"char_location"}}),
                ),
                sse(&json!({"type":"future_notification","detail":"progress"})),
                anth_delta(0, json!({"type":"text_delta","text":r#"café"}"#})),
                anth_stop(0),
            ])
            .chain(anth_end(
                "end_turn",
                json!({"output_tokens":9,"output_tokens_details":{"thinking_tokens":4}}),
            ))
            .collect(),
    )
}

#[tokio::test]
async fn anthropic_request_headers_cache_breakpoints_usage_and_fragmented_sse() {
    let wire = Wire::new([fragmented_anthropic_json(), anth_ok(), anth_ok()]).await;
    let model = anthropic(
        &wire,
        MessagesOptions {
            beta: Some("fixture-beta".into()),
            prompt_cache: PromptCacheConfig::all(CacheTtl::FiveMinutes),
            ..MessagesOptions::default()
        },
    );
    let mut h = history();
    h.messages.push(message(vec![user(
        1,
        vec![
            Content::Image {
                media_type: "image/png".into(),
                source: MediaSource::Bytes(BytesValue::Inline(vec![1, 2, 3].into())),
                detail: None,
            },
            Content::Document {
                media_type: "application/pdf".into(),
                source: MediaSource::Url("https://example.com/file.pdf".into()),
                display_name: Some("report".into()),
            },
            Content::Text("question".into()),
        ],
    )]));
    let mut plan = options();
    plan.instructions
        .push(TransientInstruction::text("instructions").with_role("system"));
    plan.tools.push(tool("lookup"));
    plan.output = OutputRequirement::Native {
        schema: Some(json!({"type":"object"})),
    };
    let candidate = completed(run(&model, &h, plan.clone()).await.unwrap());
    assert_eq!(
        candidate.parts,
        [ResponsePart::Content(Content::Structured {
            role: "output".into(),
            value: json!({"answer":"naïve café"})
        })]
    );
    assert_eq!(
        candidate.metadata.served_id.as_deref(),
        Some("claude-served")
    );
    assert_eq!(candidate.usage.counts.input_tokens, Some(123));
    assert_eq!(candidate.usage.counts.cache_read_tokens, Some(100));
    assert_eq!(candidate.usage.counts.cache_write_tokens, Some(20));
    assert_eq!(candidate.usage.counts.cache_write_5m_tokens, Some(16));
    assert_eq!(candidate.usage.counts.cache_write_1h_tokens, Some(4));
    assert_eq!(candidate.metadata.price_context.get("speed"), Some("fast"));
    assert_eq!(candidate.usage.counts.output_tokens, Some(9));
    assert_eq!(candidate.usage.counts.reasoning_tokens, Some(4));
    let request = http(&wire, 0);
    assert_eq!(request.line, "POST /v1/messages HTTP/1.1");
    assert_eq!(request.headers["x-api-key"], ["anthropic-test-secret"]);
    assert_eq!(request.headers["anthropic-version"], ["2023-06-01"]);
    assert_eq!(request.headers["anthropic-beta"], ["fixture-beta"]);
    let cache = json!({"type":"ephemeral"});
    assert_eq!(
        request.json(),
        json!({"model":"model-a","max_tokens":2048,"stream":true,
            "system":[{"type":"text","text":"instructions","cache_control":cache}],
            "messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AQID"}},
                {"type":"document","source":{"type":"url","url":"https://example.com/file.pdf"},"title":"report"},
                {"type":"text","text":"question","cache_control":cache}]}],
            "tools":[{"name":"lookup","input_schema":{"type":"object","properties":{}},"strict":true,"cache_control":cache}],
            "output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}}
        })
    );
    plan.settings.anthropic_cache = Some(PromptCacheConfig::OFF);
    run(&model, &h, plan.clone()).await.unwrap();
    assert!(!http(&wire, 1).json().to_string().contains("cache_control"));
    plan.settings.anthropic_cache = Some(PromptCacheConfig::all(CacheTtl::OneHour));
    run(&model, &h, plan).await.unwrap();
    assert_eq!(
        http(&wire, 2).json()["system"][0]["cache_control"]["ttl"],
        "1h"
    );
    assert_eq!(wire.accepts(), 3);
}

#[tokio::test]
async fn anthropic_tool_placeholders_invalid_raw_and_output_declarations() {
    let mut chunks = vec![
        sse(&anth_start(json!({}))),
        anth_block(
            0,
            json!({"type":"tool_use","name":"lookup","id":"one","input":{}}),
        ),
        anth_delta(
            0,
            json!({"type":"input_json_delta","partial_json":"{\"v\":"}),
        ),
        anth_delta(0, json!({"type":"input_json_delta","partial_json":"4}"})),
        anth_stop(0),
        anth_block(
            1,
            json!({"type":"tool_use","name":"answer","id":"two","input":{}}),
        ),
        anth_stop(1),
        anth_block(
            2,
            json!({"type":"tool_use","name":"lookup","id":"three","input":{}}),
        ),
        anth_delta(2, json!({"type":"input_json_delta","partial_json":"{oops"})),
        anth_stop(2),
    ];
    chunks.extend(anth_end("tool_use", json!({})));
    let wire = Wire::new([Action::sse(chunks)]).await;
    let model = anthropic(&wire, MessagesOptions::default());
    let mut plan = options();
    plan.tools.push(tool("lookup"));
    plan.output = OutputRequirement::OutputTool {
        declarations: vec![tool("answer")],
        forced_choice: Some("answer".into()),
    };
    let candidate = completed(run(&model, &dialog(), plan.clone()).await.unwrap());
    assert_eq!(candidate.finish_reason, FinishReason::ToolRequest);
    assert!(
        matches!(&candidate.parts[0], ResponsePart::ToolCall(call) if call.arguments == Some(CallArguments::Json(json!({"v":4}))))
    );
    assert!(
        matches!(&candidate.parts[1], ResponsePart::OutputCall(call) if call.arguments == Some(CallArguments::Json(json!({}))))
    );
    assert!(
        matches!(&candidate.parts[2], ResponsePart::ToolCall(call) if call.arguments == Some(CallArguments::InvalidRaw("{oops".into())))
    );
    let request = http(&wire, 0);
    assert!(!request.headers.contains_key("anthropic-beta"));
    let body = request.json();
    assert_eq!(body["tool_choice"], json!({"type":"tool","name":"answer"}));
    assert_eq!(body["tools"][0]["strict"], true);
    plan.settings.thinking = Some("adaptive".into());
    assert_eq!(
        run(&model, &dialog(), plan).await.unwrap_err().failure.code,
        "anthropic_thinking_tool_choice_conflict"
    );
    assert_eq!(wire.accepts(), 1);
}

fn anth_private() -> Action {
    let mut chunks = vec![
        sse(&anth_start(json!({}))),
        anth_block(0, json!({"type":"thinking","thinking":""})),
        anth_delta(
            0,
            json!({"type":"thinking_delta","thinking":"hidden reasoning"}),
        ),
        anth_delta(0, json!({"type":"signature_delta","signature":"sig"})),
        anth_delta(0, json!({"type":"signature_delta","signature":"-one"})),
        anth_stop(0),
        anth_block(
            1,
            json!({"type":"redacted_thinking","data":"opaque-ciphertext"}),
        ),
        anth_stop(1),
        anth_block(2, json!({"type":"thinking","thinking":""})),
        anth_delta(2, json!({"type":"signature_delta","signature":"sig-two"})),
        anth_stop(2),
        anth_block(3, json!({"type":"text","text":"public answer"})),
        anth_stop(3),
        anth_block(
            4,
            json!({"type":"tool_use","id":"tool-1","name":"lookup","input":{"x":1}}),
        ),
        anth_stop(4),
        anth_block(
            5,
            json!({"type":"tool_use","id":"tool-2","name":"answer","input":{"x":2}}),
        ),
        anth_stop(5),
    ];
    chunks.extend(anth_end("tool_use", json!({})));
    Action::sse(chunks)
}

fn response_mut(history: &mut CanonicalHistory) -> &mut ModelResponse {
    let Message::Response(response) = &mut history.messages[1] else {
        panic!()
    };
    response
}

fn assert_rejects_invalid_reply_batches(
    base: &CanonicalHistory,
    profile: &ModelProfile,
    plan: &owlagent_model::ProjectionOptions,
    call: &owlagent_core::CallKey,
    output: &owlagent_core::CallKey,
) {
    let reply_batch = |first: RequestPart, second: RequestPart| {
        let mut history = base.clone();
        history.messages.push(message(vec![
            first,
            second,
            user(2, vec![Content::Text("continue".into())]),
        ]));
        history
    };
    let retry_call = || RequestPart::RetryPrompt {
        call: Some(call.clone()),
        source: owlagent_core::RetryPromptSource::Validator,
        content: vec![Content::Text("correction".into())],
        annotations: Annotations::new(),
    };
    let output_reply = |settlement| {
        RequestPart::ToolReturn(ToolReturnPart {
            call: output.clone(),
            disposition: CallDisposition::Output(settlement),
            content: vec![],
            annotations: Annotations::new(),
        })
    };
    for invalid in [
        reply_batch(output_reply(OutputSettlement::Selected), retry_call()),
        reply_batch(retry_call(), output_reply(OutputSettlement::Selected)),
        reply_batch(output_reply(OutputSettlement::Suppressed), retry_call()),
    ] {
        assert_eq!(
            prepare(&invalid, profile, plan.clone()).unwrap_err().code,
            "invalid_canonical_history"
        );
    }
}

#[tokio::test]
async fn anthropic_private_group_round_trip_scope_integrity_and_tool_reply_order() {
    let wire = Wire::new([anth_private(), anth_ok(), anth_ok()]).await;
    let model = anthropic(&wire, MessagesOptions::default());
    let mut h = dialog();
    let mut plan = options();
    plan.tools.push(tool("lookup"));
    plan.output = OutputRequirement::OutputTool {
        declarations: vec![tool("answer")],
        forced_choice: None,
    };
    let candidate = completed(run(&model, &h, plan.clone()).await.unwrap());
    assert!(!format!("{candidate:?}").contains("opaque-ciphertext"));
    assert!(matches!(
        &candidate.parts[2],
        ResponsePart::PrivateReasoning(_)
    ));
    let (ResponsePart::ToolCall(call), ResponsePart::OutputCall(output)) =
        (&candidate.parts[6], &candidate.parts[7])
    else {
        panic!("{candidate:?}");
    };
    plan.replay = retain(&mut h, &candidate);
    assert_rejects_invalid_reply_batches(&h, model.profile(), &plan, &call.key, &output.key);
    h.messages.push(message(vec![
        RequestPart::RetryPrompt {
            call: Some(call.key.clone()),
            source: owlagent_core::RetryPromptSource::Validator,
            content: vec![Content::Text("correction".into())],
            annotations: Annotations::new(),
        },
        RequestPart::ToolReturn(ToolReturnPart {
            call: output.key.clone(),
            disposition: CallDisposition::Output(OutputSettlement::Suppressed),
            content: vec![],
            annotations: Annotations::new(),
        }),
        user(2, vec![Content::Text("continue".into())]),
    ]));
    plan.settings.anthropic_cache = Some(PromptCacheConfig {
        messages: Some(CacheTtl::FiveMinutes),
        ..PromptCacheConfig::OFF
    });
    run(&model, &h, plan.clone()).await.unwrap();
    let body = http(&wire, 1).json();
    let assistant = &body["messages"][1]["content"];
    assert_eq!(
        assistant[0],
        json!({"type":"thinking","thinking":"hidden reasoning","signature":"sig-one"})
    );
    assert_eq!(
        assistant[1],
        json!({"type":"redacted_thinking","data":"opaque-ciphertext"})
    );
    assert_eq!(
        assistant[2],
        json!({"type":"thinking","thinking":"","signature":"sig-two"})
    );
    let user = &body["messages"][2]["content"];
    assert_eq!(user[0]["tool_use_id"], "tool-1");
    assert_eq!(user[0]["is_error"], true);
    assert_eq!(user[1]["tool_use_id"], "tool-2");
    assert_eq!(user[2]["text"], "continue");
    assert_eq!(user[2]["cache_control"], json!({"type":"ephemeral"}));
    let mut edited = h.clone();
    let ResponsePart::PrivateReasoning(reasoning) = &mut response_mut(&mut edited).parts[0] else {
        panic!()
    };
    reasoning.payload = BytesValue::Inline("edited".into());
    run(&model, &edited, plan.clone()).await.unwrap();
    assert_eq!(
        http(&wire, 2).json()["messages"][1]["content"][0]["text"],
        "public answer"
    );
    plan.replay
        .required_parts
        .insert(candidate.id.clone(), BTreeSet::from([1]));
    assert_eq!(
        run(&model, &edited, plan.clone())
            .await
            .unwrap_err()
            .failure
            .code,
        "required_replay_unavailable"
    );
    let other_wire = Wire::new([anth_ok()]).await;
    let other = anthropic(&other_wire, MessagesOptions::default());
    assert!(prepare(&h, other.profile(), plan.clone()).is_err());
    plan.replay.required_parts.clear();
    run(&other, &h, plan).await.unwrap();
    assert_eq!(
        http(&other_wire, 0).json()["messages"][1]["content"][0]["text"],
        "public answer"
    );
}

#[tokio::test]
async fn only_explicitly_designated_anthropic_ciphertext_becomes_public() {
    let wire = Wire::new([anth_private()]).await;
    let model = anthropic(
        &wire,
        MessagesOptions {
            public_encrypted_reasoning: Some(PublicEncryptedBlock {
                value: "opaque-ciphertext".into(),
                designation: "fixture-audience".into(),
            }),
            ..MessagesOptions::default()
        },
    );
    let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
    assert!(
        matches!(&candidate.parts[2], ResponsePart::PublicEncryptedReasoning(part) if part.encrypted_value == "opaque-ciphertext" && part.disclosure_designation == "fixture-audience")
    );
    assert!(matches!(
        &candidate.parts[0],
        ResponsePart::PrivateReasoning(_)
    ));
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "compare all three wire schema selections and two deployment routes in one fixture"
)]
async fn google_dialects_paths_keys_media_schema_and_served_usage() {
    let first = g_frame(
        json!([{"text":"{\"answer\":", "videoMetadata":{"startOffset":"0s"}}]),
        Value::Null,
        json!({"promptTokenCount":100,"cachedContentTokenCount":40,"candidatesTokenCount":9,"promptTokensDetails":[{"modality":"IMAGE","tokenCount":5}]}),
    );
    let terminal = json!({"responseId":"google-response","usageMetadata":{"toolUsePromptTokenCount":4,"thoughtsTokenCount":6,"totalTokenCount":119,"traffic_type":"ON_DEMAND_PRIORITY","toolUsePromptTokensDetails":[{"modality":"IMAGE","tokenCount":2}]}});
    let wire = Wire::new([
        Action::sse(vec![
            sse(&first),
            sse(&g_frame(
                json!([{"text":"42}", "mediaResolution":{"level":"MEDIA_RESOLUTION_HIGH"}}]),
                json!("STOP"),
                Value::Null,
            )),
            sse(&terminal),
            ": keepalive".into(),
        ]),
        g_ok(),
        g_ok(),
    ])
    .await;
    let vertex_model = google(
        &wire,
        vertex("global"),
        GenerateContentOptions {
            schema: GoogleSchema::ResponseJsonSchema,
            vertex_headers: BTreeMap::from([(
                "X-Vertex-AI-LLM-Shared-Request-Type".into(),
                "flex".into(),
            )]),
            ..GenerateContentOptions::default()
        },
    );
    let mut h = history();
    h.messages.push(message(vec![user(
        1,
        vec![
            Content::Image {
                media_type: "image/png".into(),
                source: MediaSource::Bytes(BytesValue::Inline(vec![1, 2, 3].into())),
                detail: None,
            },
            Content::ProviderFile {
                origin: vertex_model.profile().route.origin.clone(),
                file_id: "gs://bucket/report.pdf".into(),
                media_type: Some("application/pdf".into()),
                display_name: None,
            },
        ],
    )]));
    let mut plan = options();
    let route = vertex_model.profile().route.clone();
    plan.provider_file_authorizer = Some(Arc::new(move |candidate, id, mime| {
        *candidate == route && id == "gs://bucket/report.pdf" && mime == "application/pdf"
    }));
    plan.instructions
        .push(TransientInstruction::text("instructions").with_role("system"));
    let schema = json!({"type":"object"});
    plan.output = OutputRequirement::Native {
        schema: Some(schema.clone()),
    };
    let candidate = completed(run(&vertex_model, &h, plan.clone()).await.unwrap());
    assert_eq!(
        candidate.parts,
        [ResponsePart::Content(Content::Structured {
            role: "output".into(),
            value: json!({"answer":42})
        })]
    );
    assert_eq!(candidate.usage.counts.input_tokens, Some(104));
    assert_eq!(candidate.usage.counts.output_tokens, Some(15));
    assert_eq!(candidate.usage.counts.total_tokens(), Some(119));
    assert_eq!(candidate.usage.counts.cache_read_tokens, Some(40));
    assert_eq!(
        candidate.usage.counts.input_modalities.other_tokens,
        Some(7)
    );
    assert_eq!(candidate.metadata.service_tier().unwrap(), "priority");
    let request = http(&wire, 0);
    assert_eq!(
        request.line,
        "POST /v1/projects/example-project/locations/global/publishers/google/models/model-a:streamGenerateContent?alt=sse HTTP/1.1"
    );
    assert_eq!(
        request.headers["authorization"],
        ["Bearer vertex-test-secret"]
    );
    assert_eq!(
        request.headers["x-vertex-ai-llm-shared-request-type"],
        ["flex"]
    );
    assert_eq!(
        request.json(),
        json!({"systemInstruction":{"parts":[{"text":"instructions"}]},
            "generationConfig":{"maxOutputTokens":2048,"responseMimeType":"application/json","responseJsonSchema":schema},
            "contents":[{"role":"user","parts":[{"inlineData":{"mimeType":"image/png","data":"AQID"}},
                {"fileData":{"mimeType":"application/pdf","fileUri":"gs://bucket/report.pdf"}}]}]
        })
    );
    let gla = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions {
            schema: GoogleSchema::ResponseFormat,
            ..GenerateContentOptions::default()
        },
    );
    assert!(
        !gla.profile()
            .route
            .origin
            .is_compatible_with(&vertex_model.profile().route.origin)
    );
    assert_eq!(
        prepare(&h, gla.profile(), plan.clone()).unwrap_err().code,
        "unsupported_provider_file"
    );
    assert_eq!(wire.accepts(), 1);
    run(&gla, &dialog(), plan.clone()).await.unwrap();
    let request = http(&wire, 1);
    assert_eq!(
        request.line,
        "POST /v1beta/models/model-a:streamGenerateContent?alt=sse HTTP/1.1"
    );
    assert_eq!(request.headers["x-goog-api-key"], ["google-test-secret"]);
    assert!(!request.headers.contains_key("authorization"));
    assert_eq!(
        request.json()["generationConfig"],
        json!({"maxOutputTokens":2048,"responseFormat":{"text":{"mimeType":"APPLICATION_JSON","schema":schema}}})
    );
    let classic = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    run(&classic, &dialog(), plan).await.unwrap();
    assert_eq!(
        http(&wire, 2).json()["generationConfig"],
        json!({"maxOutputTokens":2048,"responseMimeType":"application/json","responseSchema":schema})
    );
}

#[tokio::test]
async fn google_provider_file_authority_is_route_specific_and_does_not_upgrade_urls() {
    let wire = Wire::new([g_ok(), g_ok()]).await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let document = |source| Content::Document {
        media_type: "application/pdf".into(),
        source,
        display_name: None,
    };
    let with = |content| {
        let mut h = history();
        h.messages.push(message(vec![user(1, vec![content])]));
        h
    };
    let id = "https://generativelanguage.googleapis.com/v1beta/files/report";
    let route = model.profile().route.clone();
    let file = Content::ProviderFile {
        origin: route.origin.clone(),
        file_id: id.into(),
        media_type: Some("application/pdf".into()),
        display_name: None,
    };
    let h = with(file.clone());
    assert_eq!(
        prepare(&h, model.profile(), options()).unwrap_err().code,
        "provider_file_not_authorized"
    );
    let mut plan = options();
    plan.provider_file_authorizer = Some(Arc::new(move |candidate, locator, mime| {
        *candidate == route && locator == id && mime == "application/pdf"
    }));
    let mut foreign = model.profile().route.origin.clone();
    foreign.account = Some("foreign".into());
    let mut forged = file;
    let Content::ProviderFile { origin, .. } = &mut forged else {
        unreachable!()
    };
    *origin = foreign;
    assert_eq!(
        prepare(&with(forged), model.profile(), plan.clone())
            .unwrap_err()
            .code,
        "unsupported_provider_file"
    );
    for url in [
        id,
        "gs://bucket/report.pdf",
        "s3://bucket/report.pdf",
        "https://BUCKET.STORAGE.GOOGLEAPIS.COM.:443/report",
        "https://@example.com/report",
        "https://example.com/report#fragment",
        "https://example.com\\report",
        "https://exa\nmple.com/report",
    ] {
        assert_eq!(
            prepare(
                &with(document(MediaSource::Url(url.into()))),
                model.profile(),
                plan.clone()
            )
            .unwrap_err()
            .code,
            "invalid_media_url"
        );
    }
    assert_eq!(wire.accepts(), 0);
    run(&model, &h, plan.clone()).await.unwrap();
    let public = "https://storage.googleapis.com.example.com/report";
    run(
        &model,
        &with(document(MediaSource::Url(public.into()))),
        plan,
    )
    .await
    .unwrap();
    assert_eq!(
        http(&wire, 0).json()["contents"][0]["parts"][0]["fileData"]["fileUri"],
        id
    );
    assert_eq!(
        http(&wire, 1).json()["contents"][0]["parts"][0]["fileData"]["fileUri"],
        public
    );
    assert_eq!(
        prepare(&h, model.profile(), options()).unwrap_err().code,
        "provider_file_not_authorized"
    );
}

#[tokio::test]
async fn google_default_region_and_global_authorized_targets() {
    for (deployment, address) in [
        (
            GoogleDeployment::GenerativeLanguage,
            "https://generativelanguage.googleapis.com/v1beta/models/model-a:streamGenerateContent?alt=sse",
        ),
        (
            vertex("global"),
            "https://aiplatform.googleapis.com/v1/projects/example-project/locations/global/publishers/google/models/model-a:streamGenerateContent?alt=sse",
        ),
        (
            vertex("us-central1"),
            "https://us-central1-aiplatform.googleapis.com/v1/projects/example-project/locations/us-central1/publishers/google/models/model-a:streamGenerateContent?alt=sse",
        ),
    ] {
        let observed = Arc::new(Mutex::new(String::new()));
        let write = observed.clone();
        let auth = Arc::new(CallbackAuth::new(move |target, _| {
            *write.lock().unwrap() = target.url().to_string();
            Box::pin(async { Err(failure("no_live_provider")) })
        }));
        let model = GoogleGenerateContent::bind(
            profile(),
            deployment,
            None,
            GenerateContentOptions::default(),
            &EndpointPolicy::default(),
            TransportLimits::default(),
            auth,
        )
        .unwrap();
        assert!(run(&model, &dialog(), options()).await.is_err());
        assert_eq!(*observed.lock().unwrap(), address);
    }
}

fn g_parallel(ids: bool) -> Action {
    let mut one = json!({"name":"lookup","args":{"sequence":1}});
    let mut two = json!({"name":"lookup","args":{"sequence":2}});
    if ids {
        one["id"] = json!("original-first");
        two["id"] = json!("original-second");
    }
    Action::sse(vec![sse(&g_frame(
        json!([
            {"thought":true,"text":"hidden thought","thoughtSignature":"private-sig"},
            {"text":"public text","thoughtSignature":"text-sig"},
            {"functionCall":one,"thoughtSignature":"first-only"},
            {"functionCall":two},
            {"text":"","thoughtSignature":"empty-tail"}
        ]),
        json!("STOP"),
        Value::Null,
    ))])
}

#[tokio::test]
async fn google_parallel_calls_keep_signature_on_original_part_and_pair_by_key() {
    for ids in [false, true] {
        let wire = Wire::new([g_parallel(ids), g_ok(), g_ok()]).await;
        let model = google(
            &wire,
            GoogleDeployment::GenerativeLanguage,
            GenerateContentOptions::default(),
        );
        let mut plan = options();
        plan.tools.push(tool("lookup"));
        let mut h = dialog();
        let candidate = completed(run(&model, &h, plan.clone()).await.unwrap());
        assert_eq!(candidate.finish_reason, FinishReason::ToolRequest);
        assert!(matches!(
            &candidate.parts[0],
            ResponsePart::PrivateReasoning(_)
        ));
        assert!(
            matches!(&candidate.parts[2], ResponsePart::Content(Content::Text(text)) if text == "public text")
        );
        let ResponsePart::ToolCall(call) = &candidate.parts[4] else {
            panic!("{candidate:?}");
        };
        assert_eq!(call.provider_call_id.is_some(), ids);
        assert!(!format!("{candidate:?}").contains("hidden thought"));
        plan.replay = retain(&mut h, &candidate);
        // The second call follows the first call's attached signature in canonical history.
        h.messages.push(message(g_replies_for_parallel(&candidate)));
        run(&model, &h, plan.clone()).await.unwrap();
        let body = http(&wire, 1).json();
        let parts = &body["contents"][1]["parts"];
        assert_eq!(
            parts[0],
            json!({"thought":true,"text":"hidden thought","thoughtSignature":"private-sig"})
        );
        assert_eq!(parts[1]["thoughtSignature"], "text-sig");
        assert_eq!(parts[2]["thoughtSignature"], "first-only");
        assert!(parts[3].get("thoughtSignature").is_none());
        assert_eq!(parts[4], json!({"text":"","thoughtSignature":"empty-tail"}));
        for (n, id) in [(0, "original-first"), (1, "original-second")] {
            let call = &parts[n + 2]["functionCall"];
            let reply = &body["contents"][2]["parts"][n]["functionResponse"];
            assert_eq!(call["args"]["sequence"], n + 1);
            assert_eq!(reply["response"]["result"], n + 1);
            assert_eq!(call["name"], reply["name"]);
            if ids {
                assert_eq!(call["id"], id);
                assert_eq!(reply["id"], id);
            } else {
                assert!(call.get("id").is_none());
                assert!(reply.get("id").is_none());
            }
        }
        let mut edited = h.clone();
        response_mut(&mut edited).parts[2] = ResponsePart::Content(Content::Text("edited".into()));
        run(&model, &edited, plan.clone()).await.unwrap();
        let body = http(&wire, 2).json();
        assert_eq!(body["contents"][1]["parts"][1], json!({"text":"edited"}));
        assert_eq!(
            body["contents"][1]["parts"][2]["thoughtSignature"],
            "first-only"
        );
        plan.replay
            .required_parts
            .insert(candidate.id.clone(), BTreeSet::from([3]));
        assert_eq!(
            run(&model, &edited, plan.clone())
                .await
                .unwrap_err()
                .failure
                .code,
            "required_replay_unavailable"
        );
        let cross_wire = Wire::new([g_ok()]).await;
        let cross = google(
            &cross_wire,
            vertex("us-central1"),
            GenerateContentOptions::default(),
        );
        assert!(prepare(&h, cross.profile(), plan.clone()).is_err());
        plan.replay.required_parts.clear();
        run(&cross, &h, plan).await.unwrap();
        let body = http(&cross_wire, 0).json();
        assert_eq!(
            body["contents"][1]["parts"][0],
            json!({"text":"public text"})
        );
        assert!(!body.to_string().contains("thoughtSignature"));
        assert!(!body.to_string().contains("hidden thought"));
    }
}

#[tokio::test]
async fn google_keeps_tool_replies_separate_from_ordinary_user_parts() {
    for deployment in [GoogleDeployment::GenerativeLanguage, vertex("us-central1")] {
        let wire = Wire::new([g_parallel(true), g_ok(), g_ok(), g_ok()]).await;
        let model = google(&wire, deployment, GenerateContentOptions::default());
        let mut plan = options();
        plan.tools.push(tool("lookup"));
        let mut h = dialog();
        let candidate = completed(run(&model, &h, plan.clone()).await.unwrap());
        plan.replay = retain(&mut h, &candidate);
        let mut replies = g_replies_for_parallel(&candidate);
        replies.pop().unwrap();
        let user = user(2, vec![Content::Text("tail user".into())]);
        let retry = message(vec![RequestPart::RetryPrompt {
            call: None,
            source: owlagent_core::RetryPromptSource::Validator,
            content: vec![Content::Text("next retry".into())],
            annotations: Annotations::new(),
        }]);
        for (index, (tail, next)) in [(true, false), (false, true), (true, true)]
            .into_iter()
            .enumerate()
        {
            let mut h = h.clone();
            let mut replies = replies.clone();
            if tail {
                replies.push(user.clone());
            }
            h.messages.push(message(replies));
            if next {
                h.messages.push(retry.clone());
            }
            run(&model, &h, plan.clone()).await.unwrap();
            let body = http(&wire, index + 1).json();
            let contents = body["contents"].as_array().unwrap();
            assert_eq!(contents.len(), 4);
            let calls = contents[1]["parts"].as_array().unwrap();
            let replies = contents[2]["parts"].as_array().unwrap();
            assert_eq!(contents[2]["role"], "user");
            assert_eq!(replies.len(), 2);
            for (call, reply) in calls
                .iter()
                .filter_map(|part| part.get("functionCall"))
                .zip(replies)
            {
                assert_eq!(reply["functionResponse"]["id"], call["id"]);
                assert_eq!(reply["functionResponse"]["name"], call["name"]);
            }
            let parts: Vec<_> = [(tail, "tail user"), (next, "next retry")]
                .into_iter()
                .filter(|(include, _)| *include)
                .map(|(_, text)| json!({"text":text}))
                .collect();
            assert_eq!(contents[3], json!({"role":"user","parts":parts}));
            assert!(
                contents
                    .iter()
                    .all(|turn| !turn["parts"].as_array().unwrap().is_empty())
            );
        }
    }
}

#[tokio::test]
async fn google_signed_call_round_trips_omitted_arguments_and_preserves_tool_return_order() {
    let signed_call = json!({"functionCall":{"name":"clock"},"thoughtSignature":"clock-signature"});
    let actions = [
        Action::sse(vec![sse(&g_frame(
            json!([signed_call]),
            json!("STOP"),
            Value::Null,
        ))]),
        g_ok(),
    ];
    let bad_calls = [Value::Null, json!([1]), json!("partial")].map(|args| {
        Action::sse(vec![sse(&g_frame(
            json!([{"functionCall":{"name":"clock","args":args}}]),
            json!("STOP"),
            Value::Null,
        ))])
    });
    let wire = Wire::new(actions.into_iter().chain(bad_calls)).await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let mut h = dialog();
    let mut plan = options();
    plan.tools.push(tool("clock"));
    let candidate = completed(run(&model, &h, plan.clone()).await.unwrap());
    assert_eq!(candidate.finish_reason, FinishReason::ToolRequest);
    let ResponsePart::ToolCall(call) = &candidate.parts[0] else {
        panic!("{candidate:?}");
    };
    assert!(call.arguments.is_none());
    plan.replay = retain(&mut h, &candidate);
    plan.replay
        .required_parts
        .insert(candidate.id.clone(), BTreeSet::from([1]));
    let image = Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Bytes(BytesValue::Inline(vec![1, 2, 3].into())),
        detail: None,
    };
    let a = Content::Text("A".into());
    let b = Content::Text("B".into());
    let reply = |content| {
        message(vec![RequestPart::ToolReturn(ToolReturnPart {
            call: call.key.clone(),
            disposition: CallDisposition::Returned,
            content,
            annotations: Annotations::new(),
        })])
    };
    let mut interleaved = h.clone();
    interleaved
        .messages
        .push(reply(vec![a.clone(), image.clone(), b.clone()]));
    assert_eq!(
        run(&model, &interleaved, plan.clone())
            .await
            .unwrap_err()
            .failure
            .code,
        "google_interleaved_tool_return"
    );
    assert_eq!(wire.accepts(), 1);
    h.messages.push(reply(vec![a, b, image]));
    run(&model, &h, plan).await.unwrap();
    let body = http(&wire, 1).json();
    assert_eq!(body["contents"][1]["parts"], json!([signed_call]));
    assert_eq!(
        body["contents"][2]["parts"],
        json!([{"functionResponse":{
            "name":"clock","response":{"status":"returned","output":["A","B"]},
            "parts":[{"inlineData":{"mimeType":"image/png","data":"AQID"}}]
        }}])
    );
    for _ in 0..3 {
        let error = run(&model, &dialog(), options()).await.unwrap_err();
        assert_eq!(error.failure.code, "google_invalid_function_call");
    }
}

#[tokio::test]
async fn google_corrupt_private_thought_respects_required_group_and_keeps_later_signatures() {
    let text = json!({"text":"kept","thoughtSignature":"kept-signature"});
    let wire = Wire::new([Action::sse(vec![sse(&g_frame(
        json!([{"thought":true,"text":"private thought","thoughtSignature":"omitted-signature"}, text]),
        json!("STOP"),
        Value::Null,
    ))]), g_ok()]).await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let mut h = dialog();
    let candidate = completed(run(&model, &h, options()).await.unwrap());
    let mut plan = options();
    plan.replay = retain(&mut h, &candidate);
    let ResponsePart::PrivateReasoning(thought) = &mut response_mut(&mut h).parts[0] else {
        panic!("{candidate:?}");
    };
    thought.payload = BytesValue::Inline(vec![0xff].into());
    h.messages.push(message(vec![user(
        2,
        vec![Content::Text("continue".into())],
    )]));
    for required in [0, 1] {
        plan.replay
            .required_parts
            .insert(candidate.id.clone(), BTreeSet::from([required]));
        assert_eq!(
            run(&model, &h, plan.clone())
                .await
                .unwrap_err()
                .failure
                .code,
            "required_replay_unavailable"
        );
        assert_eq!(wire.accepts(), 1);
    }
    plan.replay
        .required_parts
        .insert(candidate.id.clone(), BTreeSet::from([3]));
    run(&model, &h, plan).await.unwrap();
    assert_eq!(http(&wire, 1).json()["contents"][1]["parts"], json!([text]));
}

fn g_replies_for_parallel(candidate: &ResponseCandidate) -> Vec<RequestPart> {
    [4, 6]
        .into_iter()
        .map(|index| {
            let ResponsePart::ToolCall(call) = &candidate.parts[index] else {
                panic!("{candidate:?}");
            };
            RequestPart::ToolReturn(ToolReturnPart {
                call: call.key.clone(),
                disposition: CallDisposition::Returned,
                content: vec![Content::Structured {
                    role: "tool".into(),
                    value: json!({"result":call.key.ordinal + 1}),
                }],
                annotations: Annotations::new(),
            })
        })
        .chain([user(2, vec![Content::Text("continue".into())])])
        .collect()
}

#[tokio::test]
async fn vertex_service_tiers_and_google_filtered_or_malformed_streams() {
    let cases = [
        (Some("ON_DEMAND"), Some("on_demand")),
        (Some("ON_DEMAND_PRIORITY"), Some("priority")),
        (Some("ON_DEMAND_FLEX"), Some("flex")),
        (
            Some("PROVISIONED_THROUGHPUT"),
            Some("provisioned_throughput"),
        ),
        (Some("UNSPECIFIED"), None),
        (Some("TRAFFIC_TYPE_UNSPECIFIED"), None),
        (None, None),
        (Some("VENDOR_NEW_X"), Some("unknown")),
        (Some("VENDOR_NEW_Y"), Some("unknown")),
    ];
    let actions = cases.iter().map(|(raw, _)| {
        Action::sse(vec![sse(&g_frame(
            json!([]),
            json!("STOP"),
            json!({"trafficType":raw,"promptTokenCount":5,"candidatesTokenCount":2}),
        ))])
    });
    let wire = Wire::new(actions.chain([
        Action::sse(vec![sse(&json!({"promptFeedback":{"blockReason":"SAFETY"},"usageMetadata":{"promptTokenCount":2}}))]),
        Action::sse(vec![sse(&json!({"usageMetadata":{"promptTokenCount":2}})), sse(&g_frame(json!([{"functionCall":{"name":"lookup","args":{"a":1}}}]),json!("MALFORMED_FUNCTION_CALL"),Value::Null)), sse(&json!({"usageMetadata":{"candidatesTokenCount":6}}))]),
        Action::sse(vec![sse(&g_frame(json!([{"text":"truncated"}]),Value::Null,Value::Null))]),
        Action::sse(vec![sse(&json!({"candidates":[{"index":0},{"index":1}]}))]),
        Action::sse(vec![sse(&g_frame(json!([]), json!("STOP"), Value::Null)), "data: {not-json}\n\n".into()]),
    ])).await;
    let model = google(&wire, vertex("global"), GenerateContentOptions::default());
    let mut unknown = BTreeSet::new();
    for (_, expected) in cases {
        let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
        let tier = candidate.metadata.service_tier();
        if expected == Some("unknown") {
            let label = tier.unwrap();
            assert!(label.starts_with("vertex_unknown_") && unknown.insert(label.to_owned()));
        } else {
            assert_eq!(tier, expected);
        }
        assert_eq!(candidate.usage.counts.input_tokens, Some(5));
        assert_eq!(candidate.usage.counts.output_tokens, Some(2));
        assert_eq!(candidate.usage.counts.reasoning_tokens, None);
        assert_eq!(candidate.usage.issues, []);
    }
    assert_eq!(
        completed(run(&model, &dialog(), options()).await.unwrap()).finish_reason,
        FinishReason::Filtered
    );
    for code in [
        "google_invalid_function_call",
        "google_missing_finish_reason",
    ] {
        let outcome = run(&model, &dialog(), options()).await.unwrap();
        let StreamDisposition::Interrupted {
            failure, prefix, ..
        } = outcome.disposition
        else {
            panic!("{outcome:?}");
        };
        assert_eq!(failure.code, code);
        if code == "google_invalid_function_call" {
            assert_eq!(outcome.evidence.usage.usage.counts.output_tokens, Some(6));
        } else {
            assert_eq!(
                outcome.cause,
                Some(PrimaryFailureCause::new(
                    FailureKind::EmptyOrMissingTerminalFrame
                ))
            );
        }
        assert!(
            !prefix
                .iter()
                .any(|part| matches!(part, ResponsePart::ToolCall(_)))
        );
    }
    assert_eq!(
        run(&model, &dialog(), options())
            .await
            .unwrap_err()
            .failure
            .code,
        "google_multiple_candidates_unsupported"
    );
    let outcome = run(&model, &dialog(), options()).await.unwrap();
    assert!(
        matches!(outcome.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "provider_invalid_json")
    );
}

#[tokio::test]
async fn provider_evidence_survives_first_error_late_error_and_early_drop() {
    let mut first = anth_start(json!({"input_tokens":10,"service_tier":"priority"}));
    first["message"]["content"] = json!([{"type":"server_tool_use","id":"server-one","name":"web_search","input":{"query":"test"}}]);
    let late_error = json!({"type":"error","usage":{"output_tokens":7},"error":{"message":"sensitive raw error body","type":"authentication_error"}});
    let first_error = json!({"type":"error","message":first["message"],"error":{"message":"sensitive raw error body","type":"overloaded_error"}});
    let wire = Wire::new([
        Action::sse(vec![sse(&first_error)]),
        Action::json_error(502, &first_error),
        Action::sse(vec![sse(&first), sse(&late_error)]),
        Action::sse(vec![sse(&first)]),
        Action::sse(vec![
            sse(&anth_start(json!({"input_tokens":3}))),
            sse(&late_error),
        ]),
        Action::sse(vec![sse(&anth_start(json!({}))), anth_stop(9)]),
        Action::sse(vec![sse(&anth_start(json!({})))]),
        Action::sse(
            std::iter::once(sse(&anth_start(json!({}))))
                .chain(anth_end("pause_turn", json!({})))
                .collect(),
        ),
    ])
    .await;
    let model = anthropic(&wire, MessagesOptions::default());
    for expected in ["anthropic_stream_error", "provider_gateway_uncertain"] {
        let error = run(&model, &dialog(), options()).await.unwrap_err();
        assert_eq!(error.failure.code, expected);
        assert_eq!(
            error.cause,
            Some(if expected == "anthropic_stream_error" {
                PrimaryFailureCause::new(FailureKind::Availability)
            } else {
                PrimaryFailureCause::http(502, FailureKind::Unknown)
            })
        );
        assert!(!format!("{error:?}").contains("sensitive raw error body"));
        let evidence = error.evidence.unwrap();
        assert_eq!(evidence.usage.usage.counts.input_tokens, Some(10));
        assert_eq!(evidence.native_effects[0].provider_call_id, "server-one");
    }
    let outcome = run(&model, &dialog(), options()).await.unwrap();
    assert_eq!(outcome.evidence.usage.usage.counts.output_tokens, Some(7));
    assert_eq!(
        outcome.cause,
        Some(PrimaryFailureCause::new(FailureKind::Auth))
    );
    assert!(
        matches!(outcome.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "anthropic_stream_error")
    );
    let admission = Admission::default();
    let stream = model
        .stream(
            request_with(model.profile(), 1, &dialog(), options()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    drop(stream);
    let [BudgetLog::Abandoned(pending)] = &admission.log()[..] else {
        panic!();
    };
    assert!(matches!(
        pending.disposition,
        BudgetDisposition::Reconcile(_)
    ));
    assert_eq!(pending.evidence.usage.usage.counts.input_tokens, Some(10));
    assert_eq!(pending.evidence.service_tier(), Some("priority"));
    assert_eq!(
        pending.evidence.native_effects[0].provider_call_id,
        "server-one"
    );
    for (code, cause) in [
        ("anthropic_stream_error", Some(FailureKind::Auth)),
        ("anthropic_block_out_of_order", None),
        (
            "anthropic_missing_message_stop",
            Some(FailureKind::EmptyOrMissingTerminalFrame),
        ),
        ("anthropic_invalid_pause_state", None),
    ] {
        let outcome = run(&model, &dialog(), options()).await.unwrap();
        assert_eq!(outcome.cause, cause.map(PrimaryFailureCause::new));
        assert!(
            matches!(outcome.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == code)
        );
    }
}

#[tokio::test]
async fn google_stream_and_array_http_errors_retain_typed_causes() {
    let stream = [
        (503, "UNAVAILABLE", FailureKind::Availability),
        (429, "RESOURCE_EXHAUSTED", FailureKind::Availability),
        (504, "DEADLINE_EXCEEDED", FailureKind::Timeout),
        (403, "PERMISSION_DENIED", FailureKind::Auth),
    ];
    let billing = json!([{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","details":[{"reason":"BILLING_DISABLED"}]}}]);
    let wire = Wire::new(
        stream
            .map(|(code, status, _)| {
                Action::sse(vec![
                    sse(&g_frame(
                        json!([{"text":"prefix"}]),
                        Value::Null,
                        Value::Null,
                    )),
                    sse(&json!({"error":{"code":code,"status":status}})),
                ])
            })
            .into_iter()
            .chain([Action::json_error(429, &billing)]),
    )
    .await;
    let model = google(&wire, vertex("global"), GenerateContentOptions::default());
    for (_, _, kind) in stream {
        let result = run(&model, &dialog(), options()).await.unwrap();
        assert!(matches!(
            result.disposition,
            StreamDisposition::Interrupted { .. }
        ));
        assert_eq!(result.cause, Some(PrimaryFailureCause::new(kind)));
    }
    let error = run(&model, &dialog(), options()).await.unwrap_err();
    assert_eq!(
        error.cause,
        Some(PrimaryFailureCause::http(429, FailureKind::Billing))
    );
    assert_eq!(wire.accepts(), stream.len() + 1);
}

#[tokio::test]
async fn anthropic_unprojected_web_search_result_keeps_evidence_without_ciphertext() {
    let sentinel = "web-search-ciphertext-sentinel";
    let native_call = json!({"type":"server_tool_use","id":"search-one","name":"web_search","input":{"query":"example"}});
    let native_result = json!({"type":"web_search_tool_result","tool_use_id":"search-one","content":[
        {"type":"web_search_result","url":"https://example.com/","title":"Example","encrypted_content":sentinel}
    ]});
    let wire = Wire::new([Action::sse(vec![
        sse(&anth_start(json!({"input_tokens":3}))),
        anth_block(0, native_call.clone()),
        anth_stop(0),
        anth_block(1, native_result.clone()),
        anth_stop(1),
    ])])
    .await;
    let model = anthropic(&wire, MessagesOptions::default());
    let mut h = dialog();
    let admission = Admission::default();
    let mut stream = model
        .stream(
            request_with(model.profile(), 1, &h, options()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    while let Some(event) = stream.next().await {
        assert!(!format!("{event:?}").contains(sentinel));
        assert!(!serde_json::to_string(&event).unwrap().contains(sentinel));
    }
    let outcome = stream.collect().await;
    assert!(!format!("{outcome:?}").contains(sentinel));
    let StreamDisposition::Interrupted {
        failure, prefix, ..
    } = &outcome.disposition
    else {
        panic!("{outcome:?}");
    };
    assert_eq!(failure.code, "anthropic_web_search_result_unsupported");
    assert_eq!(prefix.as_slice(), []);
    let [effect] = outcome.evidence.native_effects.as_slice() else {
        panic!("{outcome:?}");
    };
    assert_eq!(effect.provider_call_id, "search-one");
    assert!(effect.result_observed);
    assert!(
        matches!(&admission.log()[..], [BudgetLog::Finished(_, disposition)] if matches!(**disposition, BudgetDisposition::Reconcile(_)))
    );

    // Imported same-origin history must not replay a result that this adapter cannot project.
    let id = effect.key.response_id.clone();
    let origin = outcome.metadata.origin;
    h.messages.push(Message::Response(ModelResponse {
        id: id.clone(),
        provider_response_id: outcome.metadata.provider_response_id,
        parts: vec![
            ResponsePart::NativeToolCall(NativeToolCallPart {
                key: effect.key.clone(),
                origin: origin.clone(),
                provider_call_id: effect.provider_call_id.clone(),
                kind: effect.kind.clone(),
                payload: native_call,
                annotations: Annotations::new(),
            }),
            ResponsePart::NativeToolResult(NativeToolResultPart {
                call_key: effect.key.clone(),
                origin: origin.clone(),
                provider_call_id: effect.provider_call_id.clone(),
                payload: native_result,
                annotations: Annotations::new(),
            }),
        ],
        status: ResponseStatus::Accepted,
        annotations: Annotations::new(),
    }));
    h.messages.push(message(vec![user(
        2,
        vec![Content::Text("continue".into())],
    )]));
    let mut plan = options();
    plan.replay.response_origins.insert(id, origin);
    assert_eq!(
        run(&model, &h, plan).await.unwrap_err().failure.code,
        "unsupported_provider_projection"
    );
    assert_eq!(wire.accepts(), 1);
}

#[tokio::test]
async fn anthropic_served_tier_comes_from_either_usage_frame() {
    let cases = [
        (
            json!({"input_tokens":3,"service_tier":"priority"}),
            json!({"output_tokens":2}),
            "priority",
        ),
        (
            json!({"input_tokens":3}),
            json!({"output_tokens":2,"service_tier":"standard","speed":"fast"}),
            "standard",
        ),
    ];
    let wire = Wire::new(cases.iter().map(|(first, last, _)| {
        Action::sse(
            std::iter::once(sse(&anth_start(first.clone())))
                .chain(anth_end("end_turn", last.clone()))
                .collect(),
        )
    }))
    .await;
    let model = anthropic(&wire, MessagesOptions::default());
    for (_, _, expected) in cases {
        let outcome = run(&model, &dialog(), options()).await.unwrap();
        let tier = Some(expected);
        assert_eq!(outcome.evidence.service_tier(), tier);
        let speed = (expected == "standard").then_some("fast");
        assert_eq!(outcome.evidence.price_context.get("speed"), speed);
        let metadata = completed(outcome).metadata;
        assert_eq!(metadata.service_tier(), tier);
        assert_eq!(metadata.price_context.get("speed"), speed);
    }
}

#[tokio::test]
async fn google_rejected_candidates_reconcile_native_evidence_without_cross_pairing() {
    let code = json!({"executableCode":{"language":"PYTHON","code":"print(1)"}});
    let result = json!({"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"1"}});
    let action = |same_candidate| {
        let mut candidates = json!([
            {"index":0,"content":{"parts":[code]}},
            {"index":1}
        ]);
        if same_candidate {
            candidates[0]["content"]["parts"] = json!([code, result]);
        } else {
            candidates[1]["content"]["parts"] = json!([result]);
        }
        Action::sse(vec![sse(
            &json!({"candidates":candidates,"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":6}}),
        )])
    };
    let wire = Wire::new([action(true), action(false)]).await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    for same_candidate in [true, false] {
        let admission = Admission::default();
        let Err(error) = model
            .stream(
                request_with(model.profile(), 1, &dialog(), options()),
                &admission,
                CancellationToken::new(),
            )
            .await
        else {
            panic!("multiple candidates must be rejected");
        };
        assert_eq!(error.failure.code, "google_multiple_candidates_unsupported");
        let evidence = error.evidence.unwrap();
        assert_eq!(evidence.usage.usage.counts.input_tokens, Some(3));
        assert_eq!(evidence.usage.usage.counts.output_tokens, Some(6));
        let [effect] = evidence.native_effects.as_slice() else {
            panic!("{evidence:?}");
        };
        assert_eq!(effect.kind, "code_execution");
        assert_eq!(effect.result_observed, same_candidate);
        assert!(
            matches!(&admission.log()[..], [BudgetLog::Finished(_, disposition)] if **disposition == BudgetDisposition::Reconcile(*evidence))
        );
    }
}

#[tokio::test]
async fn google_search_and_url_context_project_and_pair_their_metadata() {
    let grounding = json!({"webSearchQueries":["fixture query"]});
    let urls = json!({"urlMetadata":[{"retrievedUrl":"https://example.com/fixture","urlRetrievalStatus":"URL_RETRIEVAL_STATUS_SUCCESS"}]});
    let mut frame = g_frame(json!([{"text":"answer"}]), json!("STOP"), Value::Null);
    frame["candidates"][0]["groundingMetadata"] = grounding.clone();
    frame["candidates"][0]["urlContextMetadata"] = urls.clone();
    let wire = Wire::new([Action::sse(vec![sse(&frame)])]).await;
    let mut route = profile();
    route.capabilities.native_tool_kinds = Some(BTreeSet::from([
        "google_search".into(),
        "url_context".into(),
    ]));
    let model = GoogleGenerateContent::bind(
        route,
        GoogleDeployment::GenerativeLanguage,
        Some(&wire.http("")),
        GenerateContentOptions::default(),
        &policy(&wire),
        TransportLimits::default(),
        auth("x-goog-api-key", "google-test-secret"),
    )
    .unwrap();
    let mut plan = options();
    plan.tools = ["google_search", "url_context"]
        .map(|kind| ToolDefinition::Native {
            name: kind.into(),
            kind: kind.into(),
            options: json!({}),
        })
        .to_vec();
    let output = run(&model, &dialog(), plan).await.unwrap();
    assert_eq!(
        http(&wire, 0).json()["tools"],
        json!([{"googleSearch":{}}, {"urlContext":{}}])
    );
    assert_eq!(output.evidence.native_effects.len(), 2);
    let answer = completed(output);
    for (kind, metadata) in [("google_search", grounding), ("url_context", urls)] {
        let call = answer
            .parts
            .iter()
            .find_map(|part| match part {
                ResponsePart::NativeToolCall(call) if call.kind == kind => Some(call),
                _ => None,
            })
            .expect("native call");
        assert!(answer.parts.iter().any(|part| matches!(
            part, ResponsePart::NativeToolResult(result)
            if result.call_key == call.key && result.payload == metadata
        )));
    }
}

#[tokio::test]
async fn google_native_results_follow_candidate_identity_across_frames() {
    let first = g_frame(
        json!([{"executableCode":{"language":"PYTHON","code":"print(1)"}}]),
        Value::Null,
        json!({"promptTokenCount":3}),
    );
    let action = |same_candidate| {
        let mut last = g_frame(
            json!([{"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"1"}}]),
            json!("STOP"),
            json!({"candidatesTokenCount":6}),
        );
        if same_candidate {
            last["candidates"]
                .as_array_mut()
                .unwrap()
                .push(json!({"index":1}));
        } else {
            last["candidates"][0]["index"] = json!(1);
        }
        Action::sse(vec![sse(&first), sse(&last)])
    };
    let wire = Wire::new([action(true), action(false)]).await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    for same_candidate in [true, false] {
        let admission = Admission::default();
        let stream = model
            .stream(
                request_with(model.profile(), 1, &dialog(), options()),
                &admission,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let outcome = stream.collect().await;
        assert!(
            matches!(outcome.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "google_multiple_candidates_unsupported")
        );
        assert_eq!(outcome.evidence.usage.usage.counts.output_tokens, Some(6));
        let [effect] = outcome.evidence.native_effects.as_slice() else {
            panic!("{:?}", outcome.evidence);
        };
        assert_eq!(effect.result_observed, same_candidate);
        assert!(
            matches!(&admission.log()[..], [BudgetLog::Finished(_, disposition)] if **disposition == BudgetDisposition::Reconcile(outcome.evidence))
        );
    }
}

#[tokio::test]
async fn google_same_frame_native_evidence_is_recorded_before_content_cancel() {
    let first = json!({"responseId":"google-response","usageMetadata":{"promptTokenCount":3}});
    let second = g_frame(
        json!([
            {"text":"first visible content"},
            {"executableCode":{"language":"PYTHON","code":"print(1)"}},
            {"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"1"}},
        ]),
        json!("STOP"),
        json!({"candidatesTokenCount":6,"totalTokenCount":9}),
    );
    let wire = Wire::new([Action::sse(vec![sse(&first), sse(&second)])]).await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let admission = Admission::default();
    let cancel = CancellationToken::new();
    let mut stream = model
        .stream(
            request_with(model.profile(), 1, &dialog(), options()),
            &admission,
            cancel.clone(),
        )
        .await
        .unwrap();
    loop {
        match stream.next().await {
            Some(ModelStreamEvent::Metadata { .. }) => (),
            Some(ModelStreamEvent::PartStart { .. }) => {
                cancel.cancel();
                break;
            }
            other => panic!("{other:?}"),
        }
    }
    let outcome = stream.collect().await;
    assert_eq!(outcome.evidence.usage.usage.counts.output_tokens, Some(6));
    assert_eq!(outcome.evidence.native_effects.len(), 1);
    assert!(outcome.evidence.native_effects[0].result_observed);
    assert!(
        matches!(&admission.log()[..], [BudgetLog::Finished(_, disposition)] if matches!(**disposition, BudgetDisposition::Reconcile(_)))
    );
}

#[tokio::test]
async fn dispatch_refuses_admission_redirects_unbound_ports_and_protected_headers() {
    let destination = Wire::new([g_ok()]).await;
    let source = Wire::new([Action::Http {
        status: 307,
        headers: vec![("location".into(), destination.http("/receive"))],
        chunks: vec![],
    }])
    .await;
    let model = google(
        &source,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let refusing = Admission {
        refusal: Some(failure("denied")),
        ..Admission::default()
    };
    let result = model
        .stream(
            request_with(model.profile(), 1, &dialog(), options()),
            &refusing,
            CancellationToken::new(),
        )
        .await;
    assert_eq!(result.unwrap_err().failure.code, "model_call_check_failed");
    assert_eq!(source.accepts(), 0);
    let result = GoogleGenerateContent::bind(
        profile(),
        GoogleDeployment::GenerativeLanguage,
        Some(&source.http("")),
        GenerateContentOptions::default(),
        &policy(&destination),
        TransportLimits::default(),
        auth("x-goog-api-key", "dummy"),
    );
    assert!(matches!(result, Err(failure) if failure.code == "provider_endpoint_denied"));
    assert_eq!(
        run(&model, &dialog(), options())
            .await
            .unwrap_err()
            .failure
            .code,
        "provider_redirect_denied"
    );
    assert_eq!(source.accepts(), 1);
    assert_eq!(destination.accepts(), 0);
}

#[tokio::test]
async fn anthropic_short_history_leaves_old_tails_and_redacted_thinking_unmarked() {
    let mut chunks = vec![
        sse(&anth_start(json!({}))),
        anth_block(0, json!({"type":"text","text":"answer"})),
        anth_stop(0),
        anth_block(1, json!({"type":"redacted_thinking","data":"standalone"})),
        anth_stop(1),
    ];
    chunks.extend(anth_end("end_turn", json!({})));
    let wire = Wire::new([Action::sse(chunks), anth_ok()]).await;
    let model = anthropic(&wire, MessagesOptions::default());
    let mut h = dialog();
    let candidate = completed(run(&model, &h, options()).await.unwrap());
    assert!(matches!(
        &candidate.parts[1],
        ResponsePart::PrivateReasoning(_)
    ));
    let mut plan = options();
    plan.replay = retain(&mut h, &candidate);
    h.messages.push(message(vec![user(
        2,
        vec![Content::Text("continue".into())],
    )]));
    plan.tools.push(tool("lookup"));
    plan.instructions
        .push(TransientInstruction::text("instructions").with_role("system"));
    plan.settings.anthropic_cache = Some(PromptCacheConfig::all(CacheTtl::FiveMinutes));
    run(&model, &h, plan).await.unwrap();
    let body = http(&wire, 1).json();
    let marker = json!({"type":"ephemeral"});
    assert_eq!(body["system"][0]["cache_control"], marker);
    for index in 0..2 {
        assert!(
            body["messages"][index]["content"][0]
                .get("cache_control")
                .is_none()
        );
    }
    assert_eq!(body["messages"][2]["content"][0]["cache_control"], marker);
    assert_eq!(
        body["messages"][1]["content"][1],
        json!({"type":"redacted_thinking","data":"standalone"})
    );
    assert_eq!(body["tools"][0]["cache_control"], marker);
}

#[tokio::test]
async fn google_output_tool_choice_and_required_wire_ids_apply_only_to_unsigned_calls() {
    let frames = |signed| {
        let mut call = json!({"functionCall":{"name":"answer","args":{}}});
        if signed {
            call["thoughtSignature"] = json!("shape-is-signed");
        } else {
            call["functionCall"]["vendorHint"] = json!("ignored");
        }
        Action::sse(vec![sse(&g_frame(
            json!([call]),
            json!("STOP"),
            Value::Null,
        ))])
    };
    let wire = Wire::new([frames(false), g_ok(), frames(true)]).await;
    let model = google(
        &wire,
        vertex("global"),
        GenerateContentOptions {
            require_function_ids: true,
            ..GenerateContentOptions::default()
        },
    );
    let mut plan = options();
    plan.tools.push(tool("lookup"));
    plan.output = OutputRequirement::OutputTool {
        declarations: vec![tool("answer")],
        forced_choice: Some("answer".into()),
    };
    for signed in [false, true] {
        let mut h = dialog();
        let candidate = completed(run(&model, &h, plan.clone()).await.unwrap());
        let ResponsePart::OutputCall(call) = &candidate.parts[0] else {
            panic!()
        };
        assert!(call.provider_call_id.is_none());
        let mut followup = plan.clone();
        followup.replay = retain(&mut h, &candidate);
        h.messages
            .push(message(vec![RequestPart::ToolReturn(ToolReturnPart {
                call: call.key.clone(),
                disposition: CallDisposition::Output(OutputSettlement::Selected),
                content: vec![],
                annotations: Annotations::new(),
            })]));
        if signed {
            assert_eq!(
                run(&model, &h, followup).await.unwrap_err().failure.code,
                "google_signed_call_without_required_id"
            );
        } else {
            let body = http(&wire, 0).json();
            assert_eq!(
                body["toolConfig"]["functionCallingConfig"],
                json!({"mode":"ANY","allowedFunctionNames":["answer"]})
            );
            assert_eq!(
                body["tools"][0]["functionDeclarations"][0]["name"],
                "lookup"
            );
            run(&model, &h, followup).await.unwrap();
            let body = http(&wire, 1).json();
            let id = &body["contents"][1]["parts"][0]["functionCall"]["id"];
            assert!(id.as_str().is_some_and(|id| id.starts_with("call_")));
            assert_eq!(
                *id,
                body["contents"][2]["parts"][0]["functionResponse"]["id"]
            );
        }
    }
    assert_eq!(wire.accepts(), 3);
}

#[tokio::test]
async fn usage_keeps_known_missing_subsets_unavailable_without_inventing_zero() {
    let anth = anth_start(
        json!({"input_tokens":3,"cache_creation":{"ephemeral_5m_input_tokens":12},"output_tokens":1}),
    );
    let wire = Wire::new([
        Action::sse(
            std::iter::once(sse(&anth))
                .chain(anth_end("max_tokens", json!({"output_tokens":2})))
                .collect(),
        ),
        Action::sse(vec![sse(&g_frame(
            json!([{"thought":true,"text":"hidden"}]),
            json!("MAX_TOKENS"),
            json!({"promptTokenCount":100,"candidatesTokenCount":9,"totalTokenCount":115}),
        ))]),
        Action::sse(vec![
            sse(&g_frame(
                json!([{"text":"ok"}]),
                Value::Null,
                json!({"promptTokenCount":100,"totalTokenCount":100}),
            )),
            sse(&g_frame(
                json!([]),
                json!("STOP"),
                json!({"candidatesTokenCount":9}),
            )),
        ]),
        Action::sse(vec![
            sse(&g_frame(
                json!([{"text":"ok"}]),
                Value::Null,
                json!({"promptTokenCount":100,"candidatesTokenCount":1,"totalTokenCount":101}),
            )),
            sse(&g_frame(
                json!([]),
                json!("STOP"),
                json!({"candidatesTokenCount":9}),
            )),
        ]),
        Action::sse(vec![sse(&g_frame(
            json!([{"text":"kept despite conflicting usage"}]),
            json!("STOP"),
            json!({"promptTokenCount":100,"candidatesTokenCount":9,"totalTokenCount":100}),
        ))]),
    ])
    .await;
    let candidate = completed(
        run(
            &anthropic(&wire, MessagesOptions::default()),
            &dialog(),
            options(),
        )
        .await
        .unwrap(),
    );
    assert_eq!(candidate.finish_reason, FinishReason::OutputLimit);
    assert_eq!(candidate.usage.counts.input_tokens, None);
    assert_eq!(candidate.usage.counts.cache_write_tokens, None);
    assert_eq!(candidate.usage.counts.cache_write_5m_tokens, Some(12));
    assert_eq!(candidate.usage.counts.cache_write_1h_tokens, None);
    assert_eq!(candidate.usage.counts.output_tokens, Some(2));
    assert!(
        matches!(candidate.usage.issues.as_slice(), [issue] if issue.kind == owlagent_core::UsageIssueKind::MissingExcludedCount)
    );
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
    assert_eq!(candidate.usage.counts.output_tokens, None);
    assert_eq!(candidate.usage.counts.reasoning_tokens, None);
    assert_eq!(candidate.usage.issues, []);
    for _ in 0..2 {
        let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
        assert_eq!(candidate.usage.counts.input_tokens, Some(100));
        assert_eq!(candidate.usage.counts.output_tokens, Some(9));
        assert_eq!(candidate.usage.issues, []);
    }
    let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
    assert_eq!(
        candidate.parts,
        [ResponsePart::Content(Content::Text(
            "kept despite conflicting usage".into()
        ))]
    );
    assert_eq!(candidate.usage.counts.input_tokens, None);
    assert_eq!(candidate.usage.counts.output_tokens, None);
    assert_eq!(candidate.usage.issues.len(), 2);
    assert!(
        candidate
            .usage
            .issues
            .iter()
            .all(|issue| issue.kind == owlagent_core::UsageIssueKind::ConflictingCounts)
    );
}

#[tokio::test]
async fn credential_source_cannot_override_a_binding_header() {
    let wire = Wire::new([g_ok()]).await;
    let callback = Arc::new(CallbackAuth::new(|target, _| {
        Box::pin(async move {
            ScopedHeaders::for_target(
                target,
                [
                    ("x-goog-api-key", "request-key"),
                    ("x-vertex-ai-llm-request-type", "dedicated"),
                ],
                "test-account".into(),
                "1".into(),
            )
        })
    }));
    let model = GoogleGenerateContent::bind(
        profile(),
        GoogleDeployment::GenerativeLanguage,
        Some(&wire.http("")),
        GenerateContentOptions::default(),
        &policy(&wire),
        TransportLimits::default(),
        callback,
    )
    .unwrap();
    let admission = Admission::default();
    let error = model
        .stream(
            request_with(model.profile(), 1, &dialog(), options()),
            &admission,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.failure.code, "protected_model_header");
    assert!(
        matches!(&admission.log()[..], [BudgetLog::Finished(_, disposition)] if matches!(**disposition, BudgetDisposition::ReleaseUnused))
    );
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn anthropic_cache_tail_skips_a_thinking_only_assistant_message() {
    let mut chunks = vec![
        sse(&anth_start(json!({}))),
        anth_block(0, json!({"type":"thinking","thinking":""})),
        anth_delta(0, json!({"type":"thinking_delta","thinking":"hidden"})),
        anth_delta(
            0,
            json!({"type":"signature_delta","signature":"fixture-signature"}),
        ),
        anth_stop(0),
    ];
    chunks.extend(anth_end("end_turn", json!({})));
    let wire = Wire::new([Action::sse(chunks), anth_ok()]).await;
    let model = anthropic(&wire, MessagesOptions::default());
    let mut history = dialog();
    let candidate = completed(run(&model, &history, options()).await.unwrap());
    let mut plan = options();
    plan.replay = retain(&mut history, &candidate);
    plan.settings.anthropic_cache = Some(PromptCacheConfig {
        messages: Some(CacheTtl::FiveMinutes),
        ..PromptCacheConfig::OFF
    });
    run(&model, &history, plan).await.unwrap();
    let body = http(&wire, 1).json();
    assert_eq!(
        body["messages"][0]["content"][0]["cache_control"],
        json!({"type":"ephemeral"})
    );
    assert_eq!(
        body["messages"][1]["content"],
        json!([
            {"type":"thinking","thinking":"hidden","signature":"fixture-signature"}
        ])
    );
}

#[tokio::test]
async fn google_prompted_and_native_documents_replay_exact_signed_fragments() {
    let thought = json!({"thought":true,"text":"private","thoughtSignature":"thought-sig"});
    for (output, first_signature, last_signature_only) in [
        (
            OutputRequirement::Prompted {
                schema: json!({"type":"object"}),
            },
            false,
            false,
        ),
        (
            OutputRequirement::Native {
                schema: Some(json!({"type":"object"})),
            },
            true,
            true,
        ),
    ] {
        let mut first = json!({"text":"{ \"answer\": ","thought":false});
        if first_signature {
            first["thoughtSignature"] = json!("first-answer-signature");
        }
        let last = json!({"text":"42 }","thoughtSignature":"last-answer-signature"});
        let mut frames = vec![
            sse(&g_frame(json!([thought]), Value::Null, Value::Null)),
            sse(&g_frame(json!([first]), Value::Null, Value::Null)),
        ];
        let mut tail = vec![last];
        if last_signature_only {
            tail.push(json!({"thoughtSignature":"standalone-answer-signature"}));
        }
        frames.extend(
            tail.iter()
                .map(|part| sse(&g_frame(json!([part]), Value::Null, Value::Null))),
        );
        frames.push(sse(&g_frame(json!([]), json!("STOP"), Value::Null)));
        let wire = Wire::new([Action::sse(frames), g_ok(), g_ok()]).await;
        let model = google(
            &wire,
            GoogleDeployment::GenerativeLanguage,
            GenerateContentOptions::default(),
        );
        let mut plan = options();
        plan.output = output.clone();
        let mut h = dialog();
        let candidate = completed(run(&model, &h, plan).await.unwrap());
        let [
            ResponsePart::PrivateReasoning(_),
            ResponsePart::ThoughtSignature(_),
            ResponsePart::Content(content),
            ResponsePart::ThoughtSignature(sig),
        ] = &candidate.parts[..]
        else {
            panic!("{candidate:?}");
        };
        assert_eq!(
            sig.associated_parts,
            owlagent_core::PartRange { start: 2, end: 3 }
        );
        let editing = edit_grouped_google_answer(content);
        let binding = &sig.annotations["owlagent.provider_replay_binding"];
        assert_eq!(binding.as_object().unwrap().len(), 3);
        assert_eq!(binding["wire_start"], 1);
        assert_eq!(binding["part_count"], 1 + tail.len());
        assert_eq!(binding["digest"].as_array().unwrap().len(), 32);

        let mut plan = options();
        plan.replay = retain(&mut h, &candidate);
        h.messages.push(message(vec![user(
            2,
            vec![Content::Text("continue".into())],
        )]));
        run(&model, &h, plan.clone()).await.unwrap();
        let replayed = http(&wire, 1).json()["contents"][1]["parts"].clone();
        let expected: Vec<_> = [thought.clone(), first].into_iter().chain(tail).collect();
        assert_eq!(replayed, json!(expected));

        response_mut(&mut h).parts[2] = ResponsePart::Content(editing);
        run(&model, &h, plan.clone()).await.unwrap();
        let edited = if matches!(output, OutputRequirement::Prompted { .. }) {
            "edited"
        } else {
            r#"{"answer":43}"#
        };
        assert_eq!(
            http(&wire, 2).json()["contents"][1]["parts"],
            json!([thought, {"text":edited}])
        );
        for required in [2, 3] {
            plan.replay
                .required_parts
                .insert(candidate.id.clone(), BTreeSet::from([required]));
            let error = run(&model, &h, plan.clone()).await.unwrap_err();
            assert_eq!(error.failure.code, "required_replay_unavailable");
        }
        assert_eq!(wire.accepts(), 3);
    }
}

fn edit_grouped_google_answer(content: &Content) -> Content {
    match content {
        Content::Text(text) => {
            assert_eq!(text, r#"{ "answer": 42 }"#);
            Content::Text("edited".into())
        }
        Content::Structured { role, value } => {
            assert_eq!(role, "output");
            assert_eq!(value, &json!({"answer":42}));
            Content::Structured {
                role: role.clone(),
                value: json!({"answer":43}),
            }
        }
        _ => panic!("{content:?}"),
    }
}

#[tokio::test]
async fn native_truncation_preserves_finish_and_final_usage_without_parsing_partial_json() {
    let wire = Wire::new([
        Action::sse(
            vec![
                sse(&anth_start(json!({"input_tokens":4}))),
                anth_block(0, json!({"type":"text","text":"{"})),
                anth_stop(0),
            ]
            .into_iter()
            .chain(anth_end("max_tokens", json!({"output_tokens":7})))
            .collect(),
        ),
        Action::sse(vec![
            sse(&g_frame(
                json!([{"text":"{"}]),
                json!("MAX_TOKENS"),
                Value::Null,
            )),
            sse(&json!({"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":7}})),
        ]),
    ])
    .await;
    let mut plan = options();
    plan.output = OutputRequirement::Native {
        schema: Some(json!({"type":"object"})),
    };
    let a = anthropic(&wire, MessagesOptions::default());
    let g = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    for model in [&a as &dyn Model, &g] {
        let candidate = completed(run(model, &dialog(), plan.clone()).await.unwrap());
        assert_eq!(candidate.finish_reason, FinishReason::OutputLimit);
        assert_eq!(candidate.usage.counts.output_tokens, Some(7));
        assert_eq!(candidate.parts, []);
    }
}

#[tokio::test]
async fn anthropic_unsigned_thinking_requires_truncation_and_bearer_auth_is_supported() {
    let action = |reason| {
        Action::sse(
            vec![
                sse(&anth_start(json!({"input_tokens":4}))),
                anth_block(0, json!({"type":"thinking","thinking":"partial"})),
                anth_stop(0),
            ]
            .into_iter()
            .chain(anth_end(reason, json!({"output_tokens":7})))
            .collect(),
        )
    };
    let wire = Wire::new([action("max_tokens"), action("end_turn")]).await;
    let model = AnthropicMessages::bind(
        profile(),
        Some(&wire.http("")),
        MessagesOptions::default(),
        &policy(&wire),
        TransportLimits::default(),
        auth("authorization", concat!("Bearer", " ", "fixture-token")),
    )
    .unwrap();
    let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
    assert_eq!(candidate.finish_reason, FinishReason::OutputLimit);
    assert_eq!(candidate.usage.counts.output_tokens, Some(7));
    assert_eq!(candidate.parts, []);
    assert_eq!(
        http(&wire, 0).headers["authorization"],
        [concat!("Bearer", " ", "fixture-token")]
    );
    let outcome = run(&model, &dialog(), options()).await.unwrap();
    assert!(
        matches!(outcome.disposition, StreamDisposition::Interrupted { failure, .. } if failure.code == "anthropic_thinking_missing_signature")
    );
}

#[tokio::test]
async fn gla_preserves_actual_service_tier_from_a_trailing_usage_frame() {
    let cases = [
        ("serviceTier", "STANDARD", Some("standard")),
        ("service_tier", "service_tier_flex", Some("flex")),
        ("serviceTier", "Priority", Some("priority")),
        ("service_tier", "SERVICE_TIER_UNSPECIFIED", None),
        ("serviceTier", "VendorFuture", Some("VendorFuture")),
    ];
    let wire = Wire::new(cases.iter().map(|(field, raw, _)| {
        let mut usage = json!({"promptTokenCount":3,"candidatesTokenCount":2});
        usage[*field] = json!(raw);
        Action::sse(vec![
            sse(&g_frame(json!([{"text":"ok"}]), json!("STOP"), Value::Null)),
            sse(&json!({"usageMetadata":usage})),
        ])
    }))
    .await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    for (_, _, expected) in cases {
        let candidate = completed(run(&model, &dialog(), options()).await.unwrap());
        assert_eq!(candidate.metadata.service_tier(), expected);
        assert_eq!(candidate.usage.counts.output_tokens, Some(2));
    }
}

#[tokio::test]
async fn anthropic_and_google_cut_answer_text_on_both_sides_of_tool_calls() {
    let call = json!({"functionCall":{"name":"lookup","id":"lookup-1","args":{}},"thoughtSignature":"signed-lookup"});
    let google_tool = || {
        Action::sse(vec![sse(&g_frame(
            json!([{"text":"A"},{"text":"1"},call,{"text":"B"}]),
            json!("STOP"),
            json!({"promptTokenCount":4,"candidatesTokenCount":7}),
        ))])
    };
    let anthropic_tool = || {
        Action::sse(
            [
                sse(&anth_start(json!({"input_tokens":4}))),
                anth_block(0, json!({"type":"text","text":"A1"})),
                anth_stop(0),
                anth_block(
                    1,
                    json!({"type":"tool_use","name":"lookup","id":"lookup-1","input":{}}),
                ),
                anth_stop(1),
                anth_block(2, json!({"type":"text","text":"B"})),
                anth_stop(2),
            ]
            .into_iter()
            .chain(anth_end("tool_use", json!({"output_tokens":7})))
            .collect(),
        )
    };
    let wire = Wire::new([
        anthropic_tool(),
        google_tool(),
        g_ok(),
        anthropic_tool(),
        google_tool(),
        g_ok(),
    ])
    .await;
    let a = anthropic(&wire, MessagesOptions::default());
    let g = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let schema = json!({"type":"object"});
    for output in [
        OutputRequirement::Native {
            schema: Some(schema.clone()),
        },
        OutputRequirement::Prompted { schema },
    ] {
        let mut plan = options();
        plan.output = output;
        plan.tools = vec![tool("lookup")];
        for (model, google) in [(&a as &dyn Model, false), (&g as &dyn Model, true)] {
            let mut h = dialog();
            let c = completed(run(model, &h, plan.clone()).await.unwrap());
            assert_eq!(c.finish_reason, FinishReason::ToolRequest);
            assert_eq!(c.usage.counts.input_tokens, Some(4));
            assert_eq!(c.usage.counts.output_tokens, Some(7));
            let [
                ResponsePart::Content(Content::Text(before)),
                ResponsePart::ToolCall(tool),
                middle @ ..,
                ResponsePart::Content(Content::Text(after)),
            ] = &c.parts[..]
            else {
                panic!("{c:?}");
            };
            assert_eq!((before.as_str(), after.as_str()), ("A1", "B"));
            if google {
                assert!(
                    matches!(middle, [ResponsePart::ThoughtSignature(sig)] if sig.associated_parts.start == 1 && sig.associated_parts.end == 2)
                );
                let mut next = options();
                next.tools = plan.tools.clone();
                next.replay = retain(&mut h, &c);
                next.replay
                    .required_parts
                    .insert(c.id.clone(), BTreeSet::from([2]));
                h.messages
                    .push(message(vec![RequestPart::ToolReturn(ToolReturnPart {
                        call: tool.key.clone(),
                        disposition: CallDisposition::Returned,
                        content: vec![Content::Text("result".into())],
                        annotations: Annotations::new(),
                    })]));
                run(model, &h, next).await.unwrap();
                let request = http(&wire, wire.accepts() - 1).json();
                assert_eq!(
                    request["contents"][1]["parts"],
                    json!([{"text":"A1"}, call, {"text":"B"}])
                );
            } else {
                assert_eq!(middle, []);
            }
        }
    }
}

#[tokio::test]
async fn google_total_excludes_individually_impossible_counts_without_dropping_answer() {
    use owlagent_core::{UsageCounter, UsageIssueKind};
    for (raw, input, output, conflicts) in [
        (
            json!({"promptTokenCount":100,"cachedContentTokenCount":101,"candidatesTokenCount":9,"totalTokenCount":8}),
            None,
            None,
            vec![UsageCounter::Output],
        ),
        (
            json!({"promptTokenCount":100,"totalTokenCount":8}),
            None,
            None,
            vec![UsageCounter::Input],
        ),
        (
            json!({"candidatesTokenCount":100,"totalTokenCount":8}),
            None,
            None,
            vec![UsageCounter::Output],
        ),
        (
            json!({"promptTokenCount":3,"candidatesTokenCount":100,"totalTokenCount":8}),
            Some(3),
            None,
            vec![UsageCounter::Output],
        ),
        (
            json!({"promptTokenCount":100,"candidatesTokenCount":3,"totalTokenCount":8}),
            None,
            Some(3),
            vec![UsageCounter::Input],
        ),
    ] {
        let wire = Wire::new([Action::sse(vec![sse(&g_frame(
            json!([{"text":"kept"}]),
            json!("STOP"),
            raw,
        ))])])
        .await;
        let model = google(
            &wire,
            GoogleDeployment::GenerativeLanguage,
            GenerateContentOptions::default(),
        );
        let c = completed(run(&model, &dialog(), options()).await.unwrap());
        assert_eq!(
            c.parts,
            [ResponsePart::Content(Content::Text("kept".into()))]
        );
        assert_eq!(
            (c.usage.counts.input_tokens, c.usage.counts.output_tokens),
            (input, output)
        );
        for counter in conflicts {
            assert!(
                c.usage.issues.iter().any(|issue| issue.counter == counter
                    && issue.kind == UsageIssueKind::ConflictingCounts),
                "{:?}",
                c.usage.issues
            );
        }
    }
}

#[tokio::test]
async fn google_rejects_private_signature_group_edits_without_displacing_later_calls() {
    let call = json!({"functionCall":{"name":"lookup","id":"lookup-1","args":{}},"thoughtSignature":"independent-call"});
    let wire = Wire::new([
        Action::sse(vec![
            sse(&g_frame(
                json!([{"text":"A","thoughtSignature":"first"}]),
                Value::Null,
                Value::Null,
            )),
            sse(&g_frame(
                json!([{"text":"B","thoughtSignature":"second"},call]),
                json!("STOP"),
                Value::Null,
            )),
        ]),
        g_ok(),
        g_ok(),
    ])
    .await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let mut plan = options();
    plan.output = OutputRequirement::Prompted {
        schema: json!({"type":"object"}),
    };
    plan.tools = vec![tool("lookup")];
    let mut h = dialog();
    let c = completed(run(&model, &h, plan.clone()).await.unwrap());
    let [
        ResponsePart::Content(Content::Text(text)),
        ResponsePart::ThoughtSignature(group),
        ResponsePart::ToolCall(tool),
        ResponsePart::ThoughtSignature(_),
    ] = &c.parts[..]
    else {
        panic!("{c:?}");
    };
    assert_eq!(text, "AB");
    let BytesValue::Inline(raw) = &group.signature else {
        panic!("missing raw replay bytes")
    };
    let raw: Vec<Value> = serde_json::from_slice(raw).unwrap();
    plan.replay = retain(&mut h, &c);
    h.messages
        .push(message(vec![RequestPart::ToolReturn(ToolReturnPart {
            call: tool.key.clone(),
            disposition: CallDisposition::Returned,
            content: vec![Content::Text("result".into())],
            annotations: Annotations::new(),
        })]));
    for swap in [false, true] {
        let mut altered = raw.clone();
        for (index, fragment) in altered.iter_mut().enumerate() {
            if swap {
                fragment["thoughtSignature"] = raw[1 - index]["thoughtSignature"].clone();
            } else {
                fragment.as_object_mut().unwrap().remove("thoughtSignature");
            }
        }
        let ResponsePart::ThoughtSignature(group) = &mut response_mut(&mut h).parts[1] else {
            unreachable!()
        };
        group.signature = BytesValue::Inline(serde_json::to_vec(&altered).unwrap().into());
        run(&model, &h, plan.clone()).await.unwrap();
        let attempts = wire.accepts();
        assert_eq!(
            http(&wire, attempts - 1).json()["contents"][1]["parts"],
            json!([{"text":"AB"},call])
        );
        let mut required = plan.clone();
        required
            .replay
            .required_parts
            .insert(c.id.clone(), BTreeSet::from([1]));
        assert_eq!(
            run(&model, &h, required).await.unwrap_err().failure.code,
            "required_replay_unavailable"
        );
        assert_eq!(wire.accepts(), attempts);
    }
}

#[tokio::test]
async fn anthropic_pause_restores_partial_blocks_container_and_original_usage_obligation() {
    let mut begin = anth_start(json!({"input_tokens":4}));
    begin["message"]["container"] = json!({"id":"container_1"});
    let mut continuation = begin.clone();
    continuation["message"]["id"] = "msg_2".into();
    let wire = Wire::new([
        Action::sse(
            [
                sse(&begin),
                anth_block(0, json!({"type":"text","text":"first"})),
                anth_delta(0, json!({"type":"text_delta","text":" half"})),
                anth_stop(0),
            ]
            .into_iter()
            .chain(anth_end("pause_turn", json!({"output_tokens":2})))
            .collect(),
        ),
        Action::sse(
            [
                sse(&continuation),
                anth_block(0, json!({"type":"text","text":"second half"})),
                anth_stop(0),
            ]
            .into_iter()
            .chain(anth_end("end_turn", json!({"output_tokens":3})))
            .collect(),
        ),
    ])
    .await;
    let model = anthropic(&wire, MessagesOptions::default());
    let admission = Admission::default();
    let h = dialog();
    let request = || request_with(model.profile(), 0, &h, options());
    let first = model
        .stream(request(), &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    let StreamDisposition::Suspended(suspension) = first.disposition else {
        panic!("{first:?}");
    };
    assert_eq!(suspension.requirements().predecessor, "msg_1");
    let serialized = serde_json::to_vec(&suspension).unwrap();
    let mut changed = h.clone();
    changed.messages.push(message(vec![user(
        2,
        vec![Content::Text("changed projection".into())],
    )]));
    let rejected = common::resume(
        request_with(model.profile(), 0, &changed, options()),
        serde_json::from_slice(&serialized).unwrap(),
        &admission,
    );
    assert_eq!(
        model
            .stream(rejected, &admission, CancellationToken::new())
            .await
            .unwrap_err()
            .failure
            .code,
        "usage_resume_required"
    );
    assert_eq!(wire.accepts(), 1);
    let rebound = common::resume(
        request(),
        serde_json::from_slice(&serialized).unwrap(),
        &admission,
    );
    let result = model
        .stream(rebound, &admission, CancellationToken::new())
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(first.metadata.call_id, result.metadata.call_id);
    assert_eq!(admission.calls(), 1);
    let candidate = completed(result);
    assert_eq!(
        candidate.parts,
        [
            ResponsePart::Content(Content::Text("first half".into())),
            ResponsePart::Content(Content::Text("second half".into()))
        ]
    );
    assert_eq!(candidate.usage.counts.output_tokens, Some(5));
    let body = http(&wire, 1).json();
    assert_eq!(body["container"], "container_1");
    assert_eq!(
        body["messages"][1],
        json!({"role":"assistant","content":[{"type":"text","text":"first half"}]})
    );
}

#[tokio::test]
async fn anthropic_cache_skips_ephemeral_input_and_falls_back_across_message_boundaries() {
    let wire = Wire::new([anth_ok(), anth_ok()]).await;
    let model = anthropic(&wire, MessagesOptions::default());
    let mut opts = options();
    opts.settings.anthropic_cache = Some(PromptCacheConfig {
        messages: Some(CacheTtl::FiveMinutes),
        ..PromptCacheConfig::OFF
    });
    let mut overlay = user(2, vec![Content::Text("dynamic request context".into())]);
    if let RequestPart::UserInput { annotations, .. } = &mut overlay {
        annotations.insert("owlagent.cache_ephemeral".into(), Value::Bool(true));
    }
    let mut h = history();
    h.messages.push(message(vec![
        user(1, vec![Content::Text("stable".into())]),
        overlay.clone(),
    ]));
    run(&model, &h, opts.clone()).await.unwrap();
    h.messages = dialog().messages;
    h.messages.push(Message::Response(ModelResponse {
        id: ResponseId::new("prior"),
        provider_response_id: None,
        status: ResponseStatus::Accepted,
        parts: vec![ResponsePart::Content(Content::Text("stable answer".into()))],
        annotations: Annotations::new(),
    }));
    h.messages.push(message(vec![overlay]));
    run(&model, &h, opts).await.unwrap();
    let first = http(&wire, 0).json();
    let second = http(&wire, 1).json();
    let marker = json!({"type":"ephemeral"});
    assert_eq!(first["messages"][0]["content"][0]["cache_control"], marker);
    assert!(
        first["messages"][0]["content"][1]
            .get("cache_control")
            .is_none()
    );
    assert_eq!(second["messages"][1]["content"][0]["cache_control"], marker);
    assert!(
        second["messages"][2]["content"][0]
            .get("cache_control")
            .is_none()
    );
}

#[tokio::test]
async fn google_completed_bad_json_is_preserved_but_cuts_remain_interrupted() {
    let wire = Wire::new([
        Action::sse(vec![sse(&g_frame(
            json!([{"text":"{"}]),
            json!("STOP"),
            Value::Null,
        ))]),
        Action::sse(vec![
            sse(&g_frame(json!([{"text":"{"}]), Value::Null, Value::Null)),
            Segment::Disconnect,
        ]),
    ])
    .await;
    let model = google(
        &wire,
        GoogleDeployment::GenerativeLanguage,
        GenerateContentOptions::default(),
    );
    let opts = ProjectionOptions {
        output: OutputRequirement::Native {
            schema: Some(json!({"type":"object"})),
        },
        ..options()
    };
    let result = completed(run(&model, &dialog(), opts.clone()).await.unwrap());
    assert!(result.invalid_structured_output);
    assert_eq!(
        result.parts,
        [ResponsePart::Content(Content::Text("{".into()))]
    );
    let outcome = run(&model, &dialog(), opts).await.unwrap();
    assert!(matches!(
        outcome.disposition,
        StreamDisposition::Interrupted { .. }
    ));
}

#[tokio::test]
async fn anthropic_versioned_execution_maps_to_the_wire_name_and_search_fails_before_send() {
    let mut frames = vec![
        sse(&anth_start(json!({"input_tokens":3}))),
        anth_block(
            0,
            json!({"type":"server_tool_use","id":"exec","name":"code_execution","input":{"code":"print(2)"}}),
        ),
        anth_stop(0),
        anth_block(
            1,
            json!({"type":"code_execution_tool_result","tool_use_id":"exec","content":{"type":"code_execution_result","stdout":"2","stderr":"","return_code":0,"content":[]}}),
        ),
        anth_stop(1),
    ];
    frames.extend(anth_end("end_turn", json!({"output_tokens":2})));
    let wire = Wire::new([Action::sse(frames)]).await;
    let mut profile = profile();
    profile.capabilities.native_tool_kinds =
        Some(["code_execution_20250522".into(), "web_search".into()].into());
    let model = AnthropicMessages::bind(
        profile,
        Some(&wire.http("")),
        MessagesOptions::default(),
        &policy(&wire),
        TransportLimits::default(),
        auth("x-api-key", "anthropic-test-secret"),
    )
    .unwrap();
    let mut plan = options();
    plan.tools.push(ToolDefinition::Native {
        name: "web_search".into(),
        kind: "web_search".into(),
        options: json!({}),
    });
    assert!(run(&model, &dialog(), plan).await.is_err());
    assert_eq!(wire.traffic().len(), 0);
    let mut plan = options();
    plan.tools.push(ToolDefinition::Native {
        name: "code_execution".into(),
        kind: "code_execution_20250522".into(),
        options: json!({}),
    });
    let result = completed(run(&model, &dialog(), plan).await.unwrap());
    let ResponsePart::NativeToolCall(call) = &result.parts[0] else {
        panic!("missing execution")
    };
    assert!(
        model
            .profile()
            .matches_native_kind("code_execution_20250522", &call.kind)
    );
    assert_eq!(
        http(&wire, 0).json()["tools"][0]["type"],
        "code_execution_20250522"
    );
}
