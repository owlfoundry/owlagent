mod common;

use std::{collections::BTreeSet, sync::Arc};

use common::{
    Admission, history, options, request_with,
    wire::{Action, Observed, Segment, Wire},
};
use owlagent_core::{
    Annotations, CallArguments, CallDisposition, CallKey, CanonicalHistory, Content, InputId,
    InputKey, InputSource, InstructionSource, MediaSource, Message, ModelRequest, ModelResponse,
    ProviderOrigin, RequestPart, ResponseId, ResponsePart, ResponseStatus, ToolCallPart,
    ToolReturnPart,
};
use owlagent_model::{
    CacheTtl, CancellationToken, EstablishError, FinishReason, InstructionOverlay,
    InstructionStability, Model, ModelCapabilities, ModelProfile, ModelRoute, OutputRequirement,
    ProjectionOptions, PromptCacheConfig, PromptCacheRetention, ResponseCandidate,
    StreamDisposition, Support, ToolDefinition, TransientInstruction, Transport,
    adapters::{
        CallbackAuth, EndpointPolicy, ScopedHeaders, StaticApiKey, TransportLimits,
        anthropic::{AnthropicMessages, MessagesOptions},
        google::{GenerateContentOptions, GoogleDeployment, GoogleGenerateContent},
        openai::{
            ChatCompletionsOptions, OpenAiChatCompletions, OpenAiResponses, ResponsesOptions,
            ResponsesTransport,
        },
    },
    prepare,
};
use serde_json::{Value, json};

const RESPONSE_SSE: &[u8] = include_bytes!("fixtures/wire/responses/completed.sse");
const RESPONSE_WS: &[u8] = include_bytes!("fixtures/wire/responses/completed.jsonl");
const CHAT: &[u8] = include_bytes!("fixtures/wire/chat/completed.sse");
const ANTHROPIC: &[u8] = include_bytes!("fixtures/wire/anthropic/completed.sse");
const GLA: &[u8] = include_bytes!("fixtures/wire/gla/completed.sse");
const VERTEX: &[u8] = include_bytes!("fixtures/wire/vertex/completed.sse");

fn chunks(bytes: &[u8]) -> Vec<Segment> {
    bytes
        .chunks(5)
        .map(|chunk| Segment::Data(chunk.to_vec()))
        .collect()
}

fn ws_frames(first: bool) -> Vec<Segment> {
    RESPONSE_WS
        .split(|&byte| byte == b'\n')
        .filter(|frame| !frame.is_empty())
        .map(|frame| {
            if first {
                Segment::Data(frame.to_vec())
            } else {
                Segment::Data(
                    std::str::from_utf8(frame)
                        .unwrap()
                        .replace("resp_fixture", "resp_fixture_second")
                        .into_bytes(),
                )
            }
        })
        .collect()
}

fn profile(adapter: &str, family: &str, model_id: &str) -> ModelProfile {
    let role = if adapter == "openai" {
        "developer"
    } else {
        "system"
    };
    ModelProfile {
        route: ModelRoute {
            scope: "fixture".into(),
            dialect: family.into(),
            model_id: model_id.into(),
            origin: ProviderOrigin {
                adapter: adapter.into(),
                api_family: family.into(),
                endpoint_or_deployment: "fixture".into(),
                account: Some("fixture-account".into()),
                model: None,
                session: None,
            },
        },
        capabilities: ModelCapabilities {
            instruction_roles: Some(BTreeSet::from([role.into()])),
            http: Support::Yes,
            websocket: Support::Yes,
            request_local_instructions: Support::Yes,
            predecessor: Support::Yes,
            conversation: Support::Yes,
            cache_breakpoints: Support::Yes,
            function_tools: Support::Yes,
            prompt_cache_key: if adapter == "openai" {
                Support::Yes
            } else {
                Support::No
            },
            native_tools: Support::Yes,
            output_tool: Support::Yes,
            native_tool_kinds: Some(BTreeSet::from(["code_execution_20250522".into()])),
            output_limit: Some(2048),
            ..ModelCapabilities::default()
        },
    }
}

fn policy() -> EndpointPolicy {
    EndpointPolicy {
        allow_loopback_cleartext: true,
        private_network_access: owlagent_core::PrivateNetworkAccess::AllowLocal,
        ..EndpointPolicy::default()
    }
}

fn scoped_auth(header: &'static str, value: &'static str) -> Arc<CallbackAuth> {
    Arc::new(CallbackAuth::new(move |target, _| {
        Box::pin(async move {
            ScopedHeaders::for_target(
                target,
                [(header, value)],
                "fixture-account".into(),
                "initial".into(),
            )
        })
    }))
}

fn response_options(wire: &Wire, ws: bool) -> ResponsesOptions {
    if ws {
        ResponsesOptions {
            websocket_url: Some(wire.ws("/responses")),
            transport: ResponsesTransport::PreferWsAllowHttp,
            ..ResponsesOptions::default()
        }
    } else {
        ResponsesOptions::default()
    }
}

fn responses(wire: &Wire, profile: ModelProfile, settings: ResponsesOptions) -> OpenAiResponses {
    OpenAiResponses::bind(
        profile,
        &wire.http("/responses"),
        settings,
        &policy(),
        TransportLimits::default(),
        Arc::new(StaticApiKey::new("fixture-key").unwrap()),
    )
    .unwrap()
}

fn chat(wire: &Wire, profile: ModelProfile) -> OpenAiChatCompletions {
    OpenAiChatCompletions::bind(
        profile,
        &wire.http("/chat/completions"),
        ChatCompletionsOptions::default(),
        &policy(),
        TransportLimits::default(),
        Arc::new(StaticApiKey::new("fixture-key").unwrap()),
    )
    .unwrap()
}

fn anthropic(wire: &Wire, profile: ModelProfile, cache: PromptCacheConfig) -> AnthropicMessages {
    AnthropicMessages::bind(
        profile,
        Some(&wire.http("")),
        MessagesOptions {
            prompt_cache: cache,
            ..MessagesOptions::default()
        },
        &policy(),
        TransportLimits::default(),
        scoped_auth("x-api-key", "fixture-key"),
    )
    .unwrap()
}

fn google(wire: &Wire, vertex: bool) -> GoogleGenerateContent {
    let (deployment, auth) = if vertex {
        (
            GoogleDeployment::Vertex {
                project: "fixture-project".into(),
                location: "us-central1".into(),
            },
            scoped_auth("authorization", "Bearer fixture-key"),
        )
    } else {
        (
            GoogleDeployment::GenerativeLanguage,
            scoped_auth("x-goog-api-key", "fixture-key"),
        )
    };
    GoogleGenerateContent::bind(
        profile("google", "generate-content", "gemini-2.5-flash"),
        deployment,
        Some(&wire.http("")),
        GenerateContentOptions::default(),
        &policy(),
        TransportLimits::default(),
        auth,
    )
    .unwrap()
}

fn request(parts: Vec<RequestPart>) -> Message {
    Message::Request(ModelRequest {
        parts,
        annotations: Annotations::new(),
    })
}

fn user(id: &str, content: Vec<Content>) -> RequestPart {
    RequestPart::UserInput {
        input: InputKey {
            source: InputSource::new("user"),
            input_id: InputId::new(id),
        },
        content,
        annotations: Annotations::new(),
    }
}

fn text(text: &str) -> Content {
    Content::Text(text.into())
}

fn historical_instruction() -> RequestPart {
    RequestPart::Instructions {
        source: InstructionSource::Definition,
        scope: "agent".into(),
        content: vec![text("historical")],
        annotations: Annotations::new(),
    }
}

fn assistant(id: &str, parts: Vec<ResponsePart>) -> Message {
    Message::Response(ModelResponse {
        id: ResponseId::new(id),
        provider_response_id: Some("resp_fixture".into()),
        status: ResponseStatus::Accepted,
        parts,
        annotations: Annotations::new(),
    })
}

fn dialog() -> CanonicalHistory {
    let mut history = history();
    history.messages = vec![
        request(vec![user("one", vec![text("U1")])]),
        assistant("accepted", vec![ResponsePart::Content(text("M1"))]),
        request(vec![user("two", vec![text("U2")])]),
    ];
    history
}

fn baseline(value: &str) -> TransientInstruction {
    TransientInstruction::text(value).with_stability(InstructionStability::AppendOnChange)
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

const GUIDANCE: &str = "Return JSON matching this schema: {\"type\":\"object\"}";

fn plan(dynamic: &str) -> ProjectionOptions {
    ProjectionOptions {
        instructions: vec![
            TransientInstruction {
                content: vec![text(dynamic), text("D1b")],
                ..TransientInstruction::dynamic(dynamic)
            },
            TransientInstruction {
                content: vec![text("S1"), text("S1b")],
                ..TransientInstruction::text("S1")
            },
            baseline("A"),
            TransientInstruction::text("S2"),
            TransientInstruction::dynamic("D2"),
        ],
        tools: vec![tool("first"), tool("second")],
        output: OutputRequirement::Prompted {
            schema: json!({"type":"object"}),
        },
        ..options()
    }
}

async fn send(
    model: &dyn Model,
    number: u32,
    history: &CanonicalHistory,
    plan: ProjectionOptions,
) -> Result<Box<ResponseCandidate>, EstablishError> {
    let outcome = model
        .stream(
            request_with(model.profile(), number, history, plan),
            &Admission::default(),
            CancellationToken::new(),
        )
        .await?
        .collect()
        .await;
    let StreamDisposition::Completed(candidate) = outcome.disposition else {
        panic!("{outcome:?}")
    };
    assert_eq!(candidate.finish_reason, FinishReason::Stop);
    Ok(candidate)
}

fn bodies(wire: &Wire) -> Vec<Value> {
    wire.traffic()
        .into_iter()
        .filter_map(|entry| match entry {
            Observed::Http(request) if request.line.starts_with("POST ") => Some(request.json()),
            Observed::Create(body) => Some(body),
            Observed::Http(_) => None,
        })
        .collect()
}

fn item(role: &str, kind: &str, parts: &[&str]) -> Value {
    json!({"role":role,"content":parts.iter().map(|text| json!({"type":kind,"text":text})).collect::<Vec<_>>()})
}

fn full_responses(history_len: usize) -> Vec<Value> {
    let mut input = vec![
        item("developer", "input_text", &["S1", "S1b"]),
        item("developer", "input_text", &["S2"]),
        item("developer", "input_text", &[GUIDANCE]),
        item("developer", "input_text", &["A"]),
        item("user", "input_text", &["U1"]),
    ];
    if history_len > 1 {
        input.extend([
            json!({"role":"assistant", "content":[{"type":"output_text", "text":"M1", "annotations":[]}]}),
            item("user", "input_text", &["U2"]),
        ]);
    }
    input
}

#[tokio::test]
async fn two_turn_golden_arrays_for_all_routes() {
    let history = dialog();
    let mut first = history.clone();
    first.messages.truncate(1);
    for (provider, fixture, reads, writes, input) in [
        ("http", RESPONSE_SSE, Some(18), Some(7), Some(30)),
        ("ws", RESPONSE_WS, Some(18), Some(7), Some(30)),
        ("chat", CHAT, Some(0), Some(7), Some(30)),
        ("anthropic", ANTHROPIC, Some(20), Some(7), Some(30)),
        ("gla", GLA, None, None, None),
        ("vertex", VERTEX, Some(0), None, Some(30)),
    ] {
        let wire = if provider == "ws" {
            Wire::new([Action::websocket(vec![ws_frames(true), ws_frames(false)])]).await
        } else {
            Wire::new([Action::sse(chunks(fixture)), Action::sse(chunks(fixture))]).await
        };
        let model: Box<dyn Model> = match provider {
            "http" | "ws" => Box::new(responses(
                &wire,
                profile("openai", "responses", "gpt-5.6"),
                response_options(&wire, provider == "ws"),
            )),
            "chat" => Box::new(chat(&wire, profile("openai", "chat", "gpt-5.6"))),
            "anthropic" => Box::new(anthropic(
                &wire,
                profile("anthropic", "messages", "claude-sonnet-4-5"),
                PromptCacheConfig::OFF,
            )),
            _ => Box::new(google(&wire, provider == "vertex")),
        };
        for (index, (turn, dynamic)) in [(&first, "D1"), (&history, "D1 changed")]
            .into_iter()
            .enumerate()
        {
            let mut opts = plan(dynamic);
            opts.settings.input_tokens = Some(if index == 0 { 12 } else { 42 });
            let candidate = send(model.as_ref(), u32::try_from(index).unwrap(), turn, opts)
                .await
                .unwrap();
            let usage = &candidate.usage.counts;
            assert_eq!(usage.cache_write_tokens, writes, "{provider}");
            assert_eq!(usage.cache_read_tokens, reads, "{provider}");
            assert_eq!(usage.input_tokens, input, "{provider}");
            if matches!(provider, "chat" | "gla" | "vertex") {
                assert_eq!(candidate.parts, [ResponsePart::Content(text("café"))]);
            }
            assert_golden_body(
                provider,
                &bodies(&wire)[index],
                turn.messages.len(),
                dynamic,
            );
        }
        assert_eq!(bodies(&wire).len(), 2);
        assert_eq!(wire.accepts(), if provider == "ws" { 1 } else { 2 });
    }
}

fn assert_golden_body(provider: &str, body: &Value, history_len: usize, dynamic: &str) {
    let static_order = ["S1", "S1b", "S2", GUIDANCE, "A", dynamic, "D1b", "D2"];
    let tool_schema = json!({"type":"object","properties":{}});
    match provider {
        "http" | "ws" => {
            assert_eq!(body["input"], json!(full_responses(history_len)));
            assert_eq!(body["instructions"], format!("{dynamic}\n\nD1b\n\nD2"));
            assert_eq!(
                body["tools"],
                json!([
                    {"type":"function","name":"first","parameters":tool_schema,"strict":false},
                    {"type":"function","name":"second","parameters":tool_schema,"strict":false}
                ])
            );
        }
        "chat" => {
            assert!(body.get("instructions").is_none());
            let mut messages = vec![
                item("developer", "text", &["S1", "S1b"]),
                item("developer", "text", &["S2"]),
                item("developer", "text", &[GUIDANCE]),
                item("developer", "text", &["A"]),
                item("developer", "text", &[dynamic, "D1b"]),
                item("developer", "text", &["D2"]),
                item("user", "text", &["U1"]),
            ];
            if history_len > 1 {
                messages.extend([
                    item("assistant", "text", &["M1"]),
                    item("user", "text", &["U2"]),
                ]);
            }
            assert_eq!(body["messages"], json!(messages));
            assert_eq!(
                body["tools"],
                json!([
                    {"type":"function","function":{"name":"first","parameters":tool_schema,"strict":false}},
                    {"type":"function","function":{"name":"second","parameters":tool_schema,"strict":false}}
                ])
            );
        }
        "anthropic" => {
            let block = |text| json!({"type":"text","text":text});
            assert_eq!(body["system"], json!(static_order.map(block)));
            let mut messages = vec![json!({"role":"user","content":[block("U1")]})];
            if history_len > 1 {
                messages.extend([
                    json!({"role":"assistant","content":[block("M1")]}),
                    json!({"role":"user","content":[block("U2")]}),
                ]);
            }
            assert_eq!(body["messages"], json!(messages));
            assert_eq!(
                body["tools"],
                json!([
                    {"name":"first","input_schema":tool_schema},
                    {"name":"second","input_schema":tool_schema}
                ])
            );
        }
        _ => {
            let part = |text| json!({"text":text});
            assert_eq!(
                body["systemInstruction"]["parts"],
                json!(static_order.map(part))
            );
            let mut contents = vec![json!({"role":"user","parts":[part("U1")]})];
            if history_len > 1 {
                contents.extend([
                    json!({"role":"model","parts":[part("M1")]}),
                    json!({"role":"user","parts":[part("U2")]}),
                ]);
            }
            assert_eq!(body["contents"], json!(contents));
            assert_eq!(
                body["tools"],
                json!([{"functionDeclarations":[
                    {"name":"first","parametersJsonSchema":tool_schema},
                    {"name":"second","parametersJsonSchema":tool_schema}
                ]}])
            );
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Locator {
    Automatic,
    Predecessor,
    Conversation,
}

#[tokio::test]
async fn responses_retention_matrix_keeps_only_the_attested_input_prefix() {
    for ws in [false, true] {
        for (locator, through) in [
            (Locator::Automatic, 0),
            (Locator::Automatic, 2),
            (Locator::Predecessor, 0),
            (Locator::Predecessor, 2),
            (Locator::Conversation, 0),
            (Locator::Conversation, 2),
        ] {
            for change in ["local", "static", "baseline", "history"]
                .into_iter()
                .filter(|change| retention_case(ws, locator, through, change))
            {
                let wire = Wire::new([if ws {
                    Action::websocket(vec![ws_frames(true)])
                } else {
                    Action::sse(chunks(RESPONSE_SSE))
                }])
                .await;
                let profile = profile("openai", "responses", "gpt-5.6");
                let base = responses(&wire, profile.clone(), response_options(&wire, ws));
                let mut original = plan("D1");
                original.replay.response_origins.insert(
                    ResponseId::new("accepted"),
                    base.profile().route.origin.clone(),
                );
                let mut history = dialog();
                history.messages[2] = request(vec![
                    historical_instruction(),
                    user("two", vec![text("U2")]),
                ]);
                original.settings.predecessor =
                    (locator == Locator::Predecessor).then(|| "resp_fixture".into());
                original.settings.conversation =
                    (locator == Locator::Conversation).then(|| "conv_fixture".into());
                let prepared = prepare(&history, base.profile(), original.clone()).unwrap();
                let proof = match (locator, through) {
                    (Locator::Automatic, 0) => {
                        assert!(
                            base.confirm_retained_prefix(&prepared, "resp_fixture", 0)
                                .is_err()
                        );
                        None
                    }
                    (Locator::Automatic, _) => Some(
                        base.confirm_retained_prefix(&prepared, "resp_fixture", through)
                            .unwrap(),
                    ),
                    _ => Some(base.confirm_explicit_prefix(&prepared, through).unwrap()),
                };
                let model = responses(
                    &wire,
                    profile,
                    ResponsesOptions {
                        retained_prefix: proof,
                        ..response_options(&wire, ws)
                    },
                );
                let mut next = original;
                next.settings.input_tokens = Some(42);
                next.instructions[0].content[0] = text("D changed");
                match change {
                    "static" => next.instructions[1].content[0] = text("S changed"),
                    "baseline" => next.instructions[2] = baseline("A changed"),
                    "history" => {
                        history.messages[0] = request(vec![user("one", vec![text("U changed")])]);
                    }
                    _ => (),
                }
                let result = send(&model, 1, &history, next.clone()).await;
                if locator != Locator::Automatic && change != "local" {
                    assert_eq!(
                        result.unwrap_err().failure.code,
                        "provider_prefix_unavailable"
                    );
                    assert_eq!(wire.accepts(), 0);
                    continue;
                }
                let candidate = result.unwrap();
                assert_eq!(candidate.metadata.transport == Transport::WebSocket, ws);
                assert_responses_create(&bodies(&wire)[0], locator, through, change);
                if locator == Locator::Conversation {
                    assert_eq!(
                        send(&model, 2, &history, next)
                            .await
                            .unwrap_err()
                            .failure
                            .code,
                        "provider_conversation_proof_consumed"
                    );
                    assert_eq!(bodies(&wire).len(), 1);
                }
            }
        }
    }
}

fn retention_case(ws: bool, locator: Locator, through: usize, change: &str) -> bool {
    if change == "history" && through == 0 {
        return false;
    }
    // HTTP covers every rejected mutation. On WS, one rejection per explicit locator
    // complements the successful and automatic fallback paths.
    !ws || locator == Locator::Automatic
        || change == "local"
        || matches!(
            (locator, through, change),
            (Locator::Predecessor, 2, "history") | (Locator::Conversation, 2, "baseline")
        )
}

fn assert_responses_create(body: &Value, locator: Locator, through: usize, change: &str) {
    let proven = change == "local" && (through > 0 || locator != Locator::Automatic);
    assert_eq!(
        body["previous_response_id"].as_str(),
        (proven && locator != Locator::Conversation).then_some("resp_fixture")
    );
    assert_eq!(
        body["conversation"].as_str(),
        (proven && locator == Locator::Conversation).then_some("conv_fixture")
    );
    assert_eq!(body["instructions"], "D changed\n\nD1b\n\nD2");
    assert_eq!(
        body["input"],
        json!(responses_input_after_change(proven && through > 0, change)),
        "{locator:?}/{through}/{change}"
    );
}

fn responses_input_after_change(suffix_only: bool, change: &str) -> Vec<Value> {
    let mut input = if suffix_only {
        vec![]
    } else {
        full_responses(3)
    };
    if !input.is_empty() {
        input.pop();
        match change {
            "static" => input[0]["content"][0]["text"] = "S changed".into(),
            "baseline" => input[3]["content"][0]["text"] = "A changed".into(),
            "history" => input[4]["content"][0]["text"] = "U changed".into(),
            _ => (),
        }
    }
    input.extend([
        item("developer", "input_text", &["historical"]),
        item("user", "input_text", &["U2"]),
    ]);
    input
}

#[tokio::test]
async fn roles_and_cache_fields_require_positive_route_evidence() {
    let wire = Wire::new([]).await;
    let h = dialog();
    let mut openai = profile("openai", "responses", "gpt-5.2");
    let mut opts = plan("D1");
    opts.instructions[0].role = Some("system".into());
    assert_eq!(
        prepare(&h, &openai, opts).unwrap_err().code,
        "unsupported_instruction_role"
    );
    for roles in [None, Some(BTreeSet::new())] {
        openai.capabilities.instruction_roles = roles;
        assert_eq!(
            prepare(&h, &openai, plan("D1")).unwrap_err().code,
            "unsupported_instruction_role"
        );
    }
    let mut openai = profile("openai", "responses", "gpt-5.2");
    openai.capabilities.request_local_instructions = Support::Unknown;
    let model = responses(&wire, openai.clone(), ResponsesOptions::default());
    assert_eq!(
        send(&model, 1, &h, plan("D1"))
            .await
            .unwrap_err()
            .failure
            .code,
        "unsupported_request_local_instructions"
    );
    openai.capabilities.request_local_instructions = Support::Yes;
    openai
        .capabilities
        .instruction_roles
        .as_mut()
        .unwrap()
        .insert("system".into());
    openai.capabilities.media_url = Support::Yes;
    openai.capabilities.image_mime = Some(BTreeSet::from(["image/png".into()]));
    let model = responses(&wire, openai.clone(), ResponsesOptions::default());
    let mut opts = plan("D1");
    opts.instructions[0].role = Some("system".into());
    assert_eq!(
        send(&model, 1, &h, opts).await.unwrap_err().failure.code,
        "unsupported_request_local_instruction_role"
    );
    let mut opts = plan("D1");
    opts.instructions[0].content = vec![Content::Image {
        media_type: "image/png".into(),
        source: MediaSource::Url("https://example.com/instruction.png".into()),
        detail: None,
    }];
    assert_eq!(
        send(&model, 1, &h, opts).await.unwrap_err().failure.code,
        "unsupported_request_local_instruction_content"
    );
    let mut opts = plan("D1");
    opts.settings.prompt_cache_retention = Some(PromptCacheRetention::Hours24);
    opts.settings.prompt_cache_key = Some("explicit-key".into());
    openai.capabilities.prompt_cache_retentions = Some(BTreeSet::from(["in_memory".into()]));
    assert_eq!(
        prepare(&h, &openai, opts.clone()).unwrap_err().code,
        "unsupported_prompt_cache_retention"
    );
    for vertex in [false, true] {
        let model = google(&wire, vertex);
        let mut opts = opts.clone();
        assert_eq!(
            prepare(&h, model.profile(), opts.clone()).unwrap_err().code,
            "unsupported_prompt_cache_retention"
        );
        opts.settings.prompt_cache_retention = None;
        opts.settings.prompt_cache_key = None;
        opts.settings.anthropic_cache = Some(PromptCacheConfig::all(CacheTtl::FiveMinutes));
        assert_eq!(
            prepare(&h, model.profile(), opts.clone()).unwrap_err().code,
            "unsupported_anthropic_cache"
        );
    }
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn openai_cache_key_and_retention_are_independent_and_precede_affinity() {
    for chat_route in [false, true] {
        let fixture = if chat_route { CHAT } else { RESPONSE_SSE };
        let wire = Wire::new((0..4).map(|_| Action::sse(chunks(fixture)))).await;
        let mut profile = profile(
            "openai",
            if chat_route { "chat" } else { "responses" },
            "gpt-5.2",
        );
        profile.capabilities.prompt_cache_retentions =
            Some(BTreeSet::from(["in_memory".into(), "24h".into()]));
        let model: Box<dyn Model> = if chat_route {
            Box::new(chat(&wire, profile))
        } else {
            Box::new(responses(
                &wire,
                profile,
                ResponsesOptions {
                    prompt_cache_key: owlagent_model::adapters::openai::PromptCacheKeyPolicy::Auto,
                    ..ResponsesOptions::default()
                },
            ))
        };
        let history = dialog();
        let affinity =
            owlagent_model::adapters::openai::ModelAffinity::from_thread(&history.scope.thread_id)
                .to_string();
        for (key, retention) in [
            (None, None),
            (Some("explicit"), None),
            (None, Some(PromptCacheRetention::InMemory)),
            (Some("explicit"), Some(PromptCacheRetention::Hours24)),
        ] {
            let mut opts = plan("D1");
            opts.settings.prompt_cache_key = key.map(str::to_owned);
            opts.settings.prompt_cache_retention = retention;
            send(model.as_ref(), 1, &history, opts).await.unwrap();
            let body = bodies(&wire).pop().unwrap();
            assert_eq!(
                body["prompt_cache_key"].as_str(),
                key.or(Some(affinity.as_str()))
            );
            assert_eq!(
                body["prompt_cache_retention"].as_str(),
                retention.map(|ttl| match ttl {
                    PromptCacheRetention::InMemory => "in_memory",
                    PromptCacheRetention::Hours24 => "24h",
                })
            );
        }
    }
}

#[tokio::test]
async fn anthropic_slots_lookback_and_ttls_follow_wire_block_order() {
    for (gap, limit, loadable) in [
        (17, 4, true),
        (18, 4, true),
        (20, 9, true),
        (18, 3, true),
        (18, 2, true),
        (18, 1, true),
        (18, 0, true),
        (18, 4, false),
    ] {
        let wire = Wire::new([Action::sse(chunks(ANTHROPIC))]).await;
        let mut profile = profile("anthropic", "messages", "claude-sonnet-4-5");
        profile.capabilities.max_cache_breakpoints = Some(limit);
        let model = anthropic(&wire, profile, PromptCacheConfig::OFF);
        let h = anthropic_tool_dialog(gap);
        let mut opts = plan("D1");
        opts.tools = vec![ToolDefinition::Native {
            name: "code_execution".into(),
            options: json!({"defer_loading":true}),
            kind: "code_execution_20250522".into(),
        }];
        if loadable {
            let mut regular = tool("lookup");
            if let ToolDefinition::Function { input_schema, .. } = &mut regular {
                input_schema["defer_loading"] = true.into(); // A schema property does not defer the wire tool.
            }
            opts.tools.insert(0, regular);
        }
        opts.output = OutputRequirement::Text;
        opts.settings.anthropic_cache = Some(PromptCacheConfig {
            tools: Some(CacheTtl::FiveMinutes),
            system: Some(CacheTtl::FiveMinutes),
            messages: Some(CacheTtl::OneHour),
        });
        send(&model, 1, &h, opts).await.unwrap();
        let body = &bodies(&wire)[0];
        let short = json!({"type":"ephemeral"});
        let long = json!({"type":"ephemeral","ttl":"1h"});
        let marked = |need, long_if_marked| {
            if need {
                if long_if_marked {
                    long.clone()
                } else {
                    short.clone()
                }
            } else {
                Value::Null
            }
        };
        let message_slot = limit >= if loadable { 3 } else { 2 };
        assert_eq!(
            body["tools"][0]["cache_control"],
            marked(loadable && limit >= 1, message_slot)
        );
        if loadable {
            assert!(body["tools"][1].get("cache_control").is_none());
        }
        assert_eq!(body["system"][2]["text"], "S2");
        assert_eq!(
            body["system"][2]["cache_control"],
            marked(limit >= if loadable { 2 } else { 1 }, message_slot)
        );
        assert!(
            body["system"]
                .as_array()
                .unwrap()
                .iter()
                .skip(3)
                .all(|block| block.get("cache_control").is_none())
        );
        assert_eq!(
            body["messages"][0]["content"][0]["cache_control"],
            marked(gap >= 18 && limit >= if loadable { 4 } else { 3 }, true)
        );
        let end = &body["messages"][2]["content"];
        let calls = body["messages"][1]["content"].as_array().unwrap();
        let calls = &calls[calls.len() - 2..];
        assert_eq!(end[0]["tool_use_id"], calls[0]["id"]);
        assert_eq!(end[1]["tool_use_id"], calls[1]["id"]);
        assert_ne!(end[0]["tool_use_id"], end[1]["tool_use_id"]);
        assert_eq!(end[1]["cache_control"], marked(message_slot, true));
        assert!(
            end[1]["content"]
                .as_array()
                .unwrap()
                .iter()
                .all(|block| block.get("cache_control").is_none())
        );
        assert!(body.get("cache_control").is_none());
    }
}

fn anthropic_tool_dialog(gap: usize) -> CanonicalHistory {
    let mut h = history();
    let call_key = |ordinal| CallKey {
        response_id: ResponseId::new("accepted"),
        ordinal,
    };
    let calls = (0..2).map(|ordinal| {
        ResponsePart::ToolCall(ToolCallPart {
            key: call_key(ordinal),
            provider_call_id: Some(format!("toolu_fixture_{ordinal}")),
            tool_name: "lookup".into(),
            arguments: Some(CallArguments::Json(json!({}))),
            annotations: Annotations::new(),
        })
    });
    let returns = (0..2).map(|ordinal| {
        RequestPart::ToolReturn(ToolReturnPart {
            call: call_key(ordinal),
            disposition: CallDisposition::Returned,
            content: vec![text("nested 1"), text("nested 2"), text("nested 3")],
            annotations: Annotations::new(),
        })
    });
    h.messages = vec![
        request(vec![user("one", vec![text("old tail")])]),
        assistant(
            "accepted",
            (0..gap - 4)
                .map(|_| ResponsePart::Content(text("assistant block")))
                .chain(calls)
                .collect(),
        ),
        request(returns.collect()),
    ];
    h
}

#[tokio::test]
async fn exact_item_trim_follows_emitted_order_and_never_evicts_local_or_schema() {
    let profile = profile("openai", "responses", "gpt-5.6");
    let mut opts = plan("D1");
    opts.instructions.push(TransientInstruction::text(""));
    for (index, priority) in [(0, -10), (2, 0), (3, 0), (5, -20)] {
        opts.overlays.insert(
            index,
            InstructionOverlay {
                stale: true,
                replaceable: true,
                priority,
            },
        );
    }
    let mut invalid = opts.clone();
    invalid.overlays.insert(6, opts.overlays[&0]);
    assert_eq!(
        prepare(&dialog(), &profile, invalid).unwrap_err().code,
        "invalid_projection_provenance"
    );
    let wire = exercise_item_trim(profile, opts).await;
    let mut expected = full_responses(1);
    assert_eq!(wire[0]["input"], json!(expected));
    expected.remove(3);
    assert_eq!(wire[1]["input"], json!(expected));
    assert_eq!(wire[0]["instructions"], "D1\n\nD1b\n\nD2");
    assert_eq!(wire[0]["instructions"], wire[1]["instructions"]);
}

async fn exercise_item_trim(profile: ModelProfile, opts: ProjectionOptions) -> Vec<Value> {
    let error = include_bytes!("fixtures/wire/responses/input_limit.json");
    let wire = Wire::new([
        Action::Http {
            status: 400,
            headers: vec![("content-type".into(), "application/json".into())],
            chunks: chunks(error),
        },
        Action::sse(chunks(RESPONSE_SSE)),
    ])
    .await;
    let base = Arc::new(responses(&wire, profile, ResponsesOptions::default()));
    let mut history = dialog();
    history.messages.truncate(1);
    let projector: Arc<dyn common::recovery::GenerationProjector> = Arc::new({
        let history = history.clone();
        let opts = opts.clone();
        move |binding: &owlagent_model::GenerationBinding, profile: &ModelProfile, _| {
            Ok(common::recovery::FreshPlan {
                prepared: prepare(&history, profile, opts.clone())?,
                binding: binding.clone(),
                limits: owlagent_model::GenerationLimits::default(),
                authorize_reuse: None,
            })
        }
    });
    let model = common::recovery::RepairScenario::new(base, &projector);
    send(&model, 1, &history, opts).await.unwrap();
    bodies(&wire)
}

#[tokio::test]
async fn anthropic_volatile_only_system_and_output_tool_placement() {
    let wire = Wire::new([Action::sse(chunks(ANTHROPIC))]).await;
    let model = anthropic(
        &wire,
        profile("anthropic", "messages", "claude-sonnet-4-5"),
        PromptCacheConfig::all(CacheTtl::FiveMinutes),
    );
    let mut opts = options();
    opts.instructions = vec![
        TransientInstruction::dynamic("first"),
        TransientInstruction::dynamic("second"),
    ];
    opts.tools.push(tool("ordinary"));
    opts.output = OutputRequirement::OutputTool {
        declarations: vec![tool("output")],
        forced_choice: None,
    };
    send(&model, 1, &dialog(), opts).await.unwrap();
    let body = &bodies(&wire)[0];
    assert_eq!(
        body["system"],
        json!([{"type":"text","text":"first"},{"type":"text","text":"second"}])
    );
    assert!(body["tools"][0].get("cache_control").is_none());
    assert_eq!(body["tools"][1]["name"], "output");
    assert_eq!(
        body["tools"][1]["cache_control"],
        json!({"type":"ephemeral"})
    );
}

#[tokio::test]
async fn different_instruction_authorities_do_not_sort_across_one_another() {
    let wire = Wire::new([Action::sse(chunks(CHAT))]).await;
    let mut profile = profile("openai", "chat", "gpt-5.6");
    profile
        .capabilities
        .instruction_roles
        .as_mut()
        .unwrap()
        .insert("system".into());
    let model = chat(&wire, profile);
    let mut opts = options();
    opts.instructions = vec![
        TransientInstruction::dynamic("D developer"),
        TransientInstruction::dynamic("D system").with_role("system"),
        TransientInstruction::text("S system").with_role("system"),
        TransientInstruction::text("S developer"),
    ];
    send(&model, 1, &dialog(), opts).await.unwrap();
    let body = &bodies(&wire)[0];
    assert_eq!(
        body["messages"],
        json!([
            item("developer", "text", &["D developer"]),
            item("system", "text", &["S system"]),
            item("system", "text", &["D system"]),
            item("developer", "text", &["S developer"]),
            item("user", "text", &["U1"]),
            item("assistant", "text", &["M1"]),
            item("user", "text", &["U2"]),
        ])
    );
}

#[tokio::test]
async fn anthropic_lookback_uses_the_previous_tool_result_tail() {
    let wire = Wire::new([Action::sse(chunks(ANTHROPIC))]).await;
    let model = anthropic(
        &wire,
        profile("anthropic", "messages", "claude-sonnet-4-5"),
        PromptCacheConfig {
            messages: Some(CacheTtl::FiveMinutes),
            ..PromptCacheConfig::OFF
        },
    );
    let mut h = anthropic_tool_dialog(20);
    h.messages.extend([
        assistant(
            "accepted-second",
            vec![ResponsePart::Content(text("answer")); 17],
        ),
        request(vec![user("next", vec![text("new tail")])]),
    ]);
    send(&model, 1, &h, options()).await.unwrap();
    let body = &bodies(&wire)[0];
    let marker = json!({"type":"ephemeral"});
    assert!(
        body["messages"][0]["content"][0]
            .get("cache_control")
            .is_none()
    );
    assert_eq!(body["messages"][2]["content"][1]["type"], "tool_result");
    assert_eq!(body["messages"][2]["content"][1]["cache_control"], marker);
    assert_eq!(body["messages"][4]["content"][0]["cache_control"], marker);
}

fn mixed_responses_profile() -> ModelProfile {
    let mut profile = profile("openai", "responses", "gpt-5.6");
    profile
        .capabilities
        .instruction_roles
        .as_mut()
        .unwrap()
        .insert("system".into());
    profile
}

fn mixed_responses_plan(local: bool) -> ProjectionOptions {
    let mut instructions = vec![
        baseline("A").with_role("system"),
        TransientInstruction::text("S").with_role("system"),
    ];
    if local {
        instructions.insert(1, TransientInstruction::dynamic("D"));
    }
    ProjectionOptions {
        instructions,
        ..options()
    }
}

#[tokio::test]
async fn adding_or_removing_local_instructions_preserves_responses_prefix_and_lane() {
    for ws in [false, true] {
        for (locator, through) in [
            (Locator::Automatic, 0),
            (Locator::Automatic, 2),
            (Locator::Predecessor, 2),
        ] {
            for first_local in [false, true] {
                let wire = if ws {
                    Wire::new([Action::websocket(vec![ws_frames(true), ws_frames(false)])]).await
                } else {
                    Wire::new([
                        Action::sse(chunks(RESPONSE_SSE)),
                        Action::sse(chunks(RESPONSE_SSE)),
                    ])
                    .await
                };
                let profile = mixed_responses_profile();
                let base = responses(&wire, profile.clone(), response_options(&wire, ws));
                let h = dialog();
                let opts = |local| {
                    let mut opts = mixed_responses_plan(local);
                    opts.replay
                        .response_origins
                        .insert(ResponseId::new("accepted"), profile.route.origin.clone());
                    opts.settings.predecessor =
                        (locator == Locator::Predecessor).then(|| "resp_fixture".into());
                    opts
                };
                let original = prepare(&h, base.profile(), opts(first_local)).unwrap();
                let retained_prefix = match (locator, through) {
                    (Locator::Automatic, 0) => None,
                    (Locator::Automatic, _) => Some(
                        base.confirm_retained_prefix(&original, "resp_fixture", through)
                            .unwrap(),
                    ),
                    _ => Some(base.confirm_explicit_prefix(&original, through).unwrap()),
                };
                let model = responses(
                    &wire,
                    profile.clone(),
                    ResponsesOptions {
                        retained_prefix,
                        ..response_options(&wire, ws)
                    },
                );
                for (index, local) in [(1, first_local), (2, !first_local)] {
                    send(&model, index, &h, opts(local)).await.unwrap();
                }
                let wire_bodies = bodies(&wire);
                assert_eq!(wire_bodies.len(), 2);
                for (body, local) in wire_bodies.iter().zip([first_local, !first_local]) {
                    assert_eq!(body["instructions"].as_str(), local.then_some("D"));
                    assert_eq!(
                        body["previous_response_id"].as_str(),
                        (through > 0).then_some("resp_fixture")
                    );
                    let expected = if through == 0 {
                        json!([item("system", "input_text", &["S"]), item("system", "input_text", &["A"]),
                            item("user", "input_text", &["U1"]),
                            {"role":"assistant","content":[{"type":"output_text","text":"M1","annotations":[]}]},
                            item("user", "input_text", &["U2"])])
                    } else {
                        json!([item("user", "input_text", &["U2"])])
                    };
                    assert_eq!(body["input"], expected);
                }
                assert_eq!(wire.accepts(), if ws { 1 } else { 2 });
            }
        }
    }
}

#[tokio::test]
async fn explicit_anthropic_cache_off_is_rejected_on_other_providers() {
    let wire = Wire::new([]).await;
    let http = responses(
        &wire,
        mixed_responses_profile(),
        ResponsesOptions::default(),
    );
    let chat = chat(&wire, profile("openai", "chat", "gpt-5.6"));
    let gla = google(&wire, false);
    let vertex = google(&wire, true);
    let mut opts = options();
    opts.settings.anthropic_cache = Some(PromptCacheConfig::OFF);
    for model in [&http as &dyn Model, &chat, &gla, &vertex] {
        assert_eq!(
            prepare(&dialog(), model.profile(), opts.clone())
                .unwrap_err()
                .code,
            "unsupported_anthropic_cache"
        );
    }
    assert_eq!(wire.accepts(), 0);
}

#[tokio::test]
async fn anthropic_latest_markable_message_can_precede_the_final_wire_message() {
    let wire = Wire::new([
        Action::sse(chunks(ANTHROPIC)),
        Action::sse(chunks(ANTHROPIC)),
    ])
    .await;
    let model = anthropic(
        &wire,
        profile("anthropic", "messages", "claude-sonnet-4-5"),
        PromptCacheConfig {
            messages: Some(CacheTtl::FiveMinutes),
            ..PromptCacheConfig::OFF
        },
    );
    let mut history = anthropic_tool_dialog(18);
    history
        .messages
        .push(assistant("blank", vec![ResponsePart::Content(text(""))]));
    send(&model, 1, &history, options()).await.unwrap();
    history.messages = vec![request(vec![user("blank", vec![text("")])])];
    send(&model, 2, &history, options()).await.unwrap();
    let wire = bodies(&wire);
    let messages = &wire[0]["messages"];
    let marker = json!({"type":"ephemeral"});
    assert_eq!(messages[0]["content"][0]["cache_control"], marker);
    assert_eq!(messages[2]["content"][1]["cache_control"], marker);
    assert_eq!(messages[3]["content"], json!([{"type":"text","text":""}]));
    assert_eq!(
        wire[1]["messages"][0]["content"],
        json!([{"type":"text","text":""}])
    );
}

#[tokio::test]
async fn responses_trim_removes_the_later_wire_peer_and_preserves_survivor_order() {
    for local in [false, true] {
        let mut opts = mixed_responses_plan(true);
        if !local {
            opts.instructions[1] = TransientInstruction::text("fence");
        }
        opts.instructions.push(TransientInstruction::text("keep"));
        if local {
            opts.instructions.push(TransientInstruction::text("keep2"));
        }
        for index in if local { &[0, 2][..] } else { &[1][..] } {
            opts.overlays.insert(
                *index,
                InstructionOverlay {
                    stale: true,
                    replaceable: true,
                    priority: 0,
                },
            );
        }
        let wire = exercise_item_trim(mixed_responses_profile(), opts).await;
        let system = |text| item("system", "input_text", &[text]);
        let developer = |text| item("developer", "input_text", &[text]);
        let user = item("user", "input_text", &["U1"]);
        let mut expected = if local {
            vec![
                system("S"),
                system("A"),
                developer("keep"),
                developer("keep2"),
                user,
            ]
        } else {
            vec![
                system("A"),
                developer("fence"),
                system("S"),
                developer("keep"),
                user,
            ]
        };
        assert_eq!(wire[0]["input"], json!(expected));
        expected.remove(1);
        assert_eq!(wire[1]["input"], json!(expected));
        assert_eq!(wire[1]["instructions"].as_str(), local.then_some("D"));
    }
}
